/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.metadata.TestingClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.server.tablet.TestTabletServerGateway;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests fetch scheduling and timeout handling in the log scanner poll loop. */
class AbstractLogScannerPollTest {

    private static final TableBucket COLD = new TableBucket(DATA1_TABLE_ID, 0);
    private static final TableBucket HOT = new TableBucket(DATA1_TABLE_ID, 1);

    @Test
    void testPrefetchNewRecordsAfterEmptyBucketResponse() throws Exception {
        FetchGateway gateway = new FetchGateway();
        try (TestScanner scanner =
                createScanner(new Configuration(), gateway, new FetchGateway())) {
            fetchFirstBatch(scanner, gateway, 0L);
            // A record arrives after the empty response, before the next prefetch.
            MemoryLogRecords records = genMemoryLogRecordsWithBaseOffset(0L, DATA1.subList(0, 1));
            FetchLogResultForBucket result =
                    FetchLogResultForBucket.records(COLD, records, 1L, -1L, -1L);
            gateway.nextResponse.complete(
                    makeFetchLogResponse(Collections.singletonMap(COLD, result)));

            assertThat(scanner.poll(Duration.ZERO).records(HOT)).hasSize(2);
            ScanRecords next = scanner.poll(Duration.ZERO);
            assertThat(next.records(COLD)).hasSize(1);
            assertThat(next.records(HOT)).hasSize(1);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 10L})
    void testFetchWaitWhilePeerIsPartiallyConsumed(long highWatermark) throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_WAIT_MAX_TIME, Duration.ofMillis(750));
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MIN_BYTES, new MemorySize(64));
        FetchGateway gateway = new FetchGateway();
        FetchGateway otherLeader = new FetchGateway();
        try (TestScanner scanner = createScanner(conf, gateway, otherLeader)) {
            fetchFirstBatch(scanner, gateway, highWatermark);
            assertThat(gateway.request.getMaxWaitMs()).isEqualTo(750);
            TableBucket other = new TableBucket(DATA1_TABLE_ID, 2);
            scanner.logScannerStatus.assignScanBuckets(Collections.singletonMap(other, 0L));

            assertThat(scanner.poll(Duration.ZERO).records(HOT)).hasSize(2);
            assertThat(gateway.requests).isEqualTo(2);
            assertThat(getFetchLogData(gateway.request)).containsOnlyKeys(COLD);
            assertThat(gateway.request.hasMaxWaitMs()).isTrue();
            assertThat(gateway.request.getMaxWaitMs()).isZero();
            assertThat(gateway.request.getMinBytes()).isEqualTo(64);
            assertThat(getFetchLogData(otherLeader.request)).containsOnlyKeys(other);
            assertThat(otherLeader.request.getMaxWaitMs()).isEqualTo(750);

            gateway.response.complete(emptyResponse());
            assertThat(scanner.poll(Duration.ZERO).records(HOT)).hasSize(1);
            assertThat(gateway.requests).isEqualTo(3);
            assertThat(gateway.request.getMaxWaitMs()).isEqualTo(750);
            assertThat(getFetchLogData(gateway.request)).containsOnlyKeys(COLD, HOT);
            assertThat(getFetchLogData(gateway.request).get(HOT).getFetchOffset()).isEqualTo(3L);
            assertThat(getFetchLogData(gateway.request).get(COLD).getFetchOffset()).isZero();
        }
    }

    @Test
    void testQueuedEmptyResponseKeepsLongPolling() throws Exception {
        FetchGateway gateway = new FetchGateway();
        try (TestScanner scanner =
                createScanner(new Configuration(), gateway, new FetchGateway())) {
            scanner.poll(Duration.ZERO);
            int maxWaitMs = gateway.request.getMaxWaitMs();
            gateway.response.complete(emptyResponse());
            scanner.logScannerStatus.assignScanBuckets(Collections.singletonMap(HOT, 0L));
            scanner.logFetcher.sendFetches();
            assertThat(getFetchLogData(gateway.request)).containsOnlyKeys(HOT);
            assertThat(gateway.request.getMaxWaitMs()).isEqualTo(maxWaitMs);
        }
    }

    @Test
    void testEmptyResponseWakesPollAfterBufferedBucketDrains() throws Exception {
        FetchGateway gateway = new FetchGateway();
        try (TestScanner scanner =
                createScanner(new Configuration(), gateway, new FetchGateway())) {
            fetchFirstBatch(scanner, gateway, 0L);
            int maxWaitMs = gateway.request.getMaxWaitMs();
            assertThat(scanner.poll(Duration.ZERO).records(HOT)).hasSize(2);
            assertThat(gateway.request.getMaxWaitMs()).isZero();
            // The zero-wait RPC can still be in flight when the hot bucket drains.
            CompletableFuture<FetchLogResponse> pending = gateway.response;
            assertThat(scanner.poll(Duration.ZERO).records(HOT)).hasSize(1);
            assertThat(gateway.requests).isEqualTo(2);
            FutureTask<ScanRecords> poll =
                    new FutureTask<>(() -> scanner.poll(Duration.ofSeconds(30)));
            Thread thread = new Thread(poll, "waiting-log-scanner");
            thread.start();
            try {
                retry(
                        Duration.ofSeconds(10),
                        () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));
                pending.complete(emptyResponse());
                assertThat(poll.get(10, TimeUnit.SECONDS).isEmpty()).isTrue();
            } finally {
                if (!poll.isDone()) {
                    scanner.wakeup();
                }
                thread.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertThat(gateway.requests).isEqualTo(3);
            assertThat(gateway.request.getMaxWaitMs()).isEqualTo(maxWaitMs);
            assertThat(getFetchLogData(gateway.request)).containsOnlyKeys(COLD, HOT);
        }
    }

    private static FetchLogResponse emptyResponse() {
        FetchLogResultForBucket empty =
                FetchLogResultForBucket.records(COLD, MemoryLogRecords.EMPTY, 0L, -1L, -1L);
        return makeFetchLogResponse(Collections.singletonMap(COLD, empty));
    }

    private static void fetchFirstBatch(
            TestScanner scanner, FetchGateway gateway, long coldHighWatermark) throws Exception {
        scanner.logScannerStatus.assignScanBuckets(Collections.singletonMap(HOT, 0L));
        scanner.poll(Duration.ZERO);
        assertThat(getFetchLogData(gateway.request)).containsOnlyKeys(COLD, HOT);
        // Drain the empty bucket first so only the hot bucket has buffered records.
        Map<TableBucket, FetchLogResultForBucket> results = new LinkedHashMap<>();
        results.put(
                COLD,
                FetchLogResultForBucket.records(
                        COLD, MemoryLogRecords.EMPTY, coldHighWatermark, -1L, -1L));
        MemoryLogRecords records = genMemoryLogRecordsWithBaseOffset(0L, DATA1.subList(0, 3));
        results.put(HOT, FetchLogResultForBucket.records(HOT, records, 20L, -1L, -1L));
        gateway.response.complete(makeFetchLogResponse(results));
    }

    private static TestScanner createScanner(
            Configuration conf, FetchGateway gateway, FetchGateway otherLeader) {
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 2);
        Map<Integer, TestTabletServerGateway> gateways = new HashMap<>();
        gateways.put(NODE1.id(), gateway);
        gateways.put(NODE2.id(), otherLeader);
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Arrays.asList(NODE1, NODE1, NODE2),
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO),
                        gateways,
                        conf);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(COLD, 0L));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetcher fetcher =
                new LogFetcher(
                        "test",
                        status,
                        conf,
                        updater,
                        metrics,
                        new RemoteFileDownloader(1),
                        LogRecordReadContext.SchemaResolution.TARGET);
        fetcher.registerTable(
                new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                new TestingClientSchemaGetter(
                        DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), updater, conf));
        return new TestScanner(status, fetcher, metrics, conf, updater);
    }

    private static class FetchGateway extends TestTabletServerGateway {
        private int requests;
        private FetchLogRequest request;
        private CompletableFuture<FetchLogResponse> response;
        private CompletableFuture<FetchLogResponse> nextResponse = new CompletableFuture<>();

        private FetchGateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            requests++;
            this.request = request;
            response = nextResponse;
            nextResponse = new CompletableFuture<>();
            return response;
        }
    }

    @Test
    void testCommittedOffsetLookupSharesTimeoutWithFetchWait() throws Exception {
        AtomicLong offsetLookupNanos = new AtomicLong();
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "group");
        conf.setBoolean(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED.key(), false);

        TestTabletServerGateway gateway =
                new TestTabletServerGateway(false, Collections.emptySet()) {
                    @Override
                    public CompletableFuture<FindConsumerGroupOwnerResponse> findConsumerGroupOwner(
                            FindConsumerGroupOwnerRequest request) {
                        return CompletableFuture.completedFuture(
                                new FindConsumerGroupOwnerResponse()
                                        .setOwner(
                                                new PbServerNode()
                                                        .setNodeId(NODE1.id())
                                                        .setHost(NODE1.host())
                                                        .setPort(NODE1.port())));
                    }

                    @Override
                    public CompletableFuture<GetConsumerOffsetsResponse> getConsumerOffsets(
                            GetConsumerOffsetsRequest request) {
                        offsetLookupNanos.set(System.nanoTime());
                        return CompletableFuture.completedFuture(new GetConsumerOffsetsResponse());
                    }
                };
        TestingMetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Collections.singletonList(NODE1),
                        Collections.emptyMap(),
                        Collections.singletonMap(NODE1.id(), gateway),
                        conf);
        LogScannerStatus status = new LogScannerStatus();
        status.assignFromCommittedOffset(new TableBucket(1L, 0));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        TrackingLogFetcher fetcher = new TrackingLogFetcher(status, conf, metadataUpdater, metrics);

        try (TestScanner scanner =
                new TestScanner(status, fetcher, metrics, conf, metadataUpdater)) {
            Duration timeout = Duration.ofSeconds(30);
            long beforePoll = System.nanoTime();
            assertThat(scanner.poll(timeout)).isSameAs(ScanRecords.EMPTY);
            // Starting a fresh timeout after the offset lookup would exceed this upper bound.
            assertThat(fetcher.deadlineNanos)
                    .isBetween(
                            beforePoll + timeout.toNanos(),
                            offsetLookupNanos.get() + timeout.toNanos());
        }
    }

    @Test
    void testZeroTimeoutPollResolvesEachLeaderIndependently() throws Exception {
        LatestOffsetGateway slow = new LatestOffsetGateway();
        LatestOffsetGateway fast = new LatestOffsetGateway();
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(NODE1.id(), slow)
                        .withTabletServerGateway(NODE2.id(), fast)
                        .build();
        LogScannerStatus status = new LogScannerStatus();
        TableBucket first = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket second = new TableBucket(DATA1_TABLE_ID, 1);
        status.assignScanBuckets(Collections.singletonMap(first, LogScanner.LATEST_OFFSET));
        status.assignScanBuckets(Collections.singletonMap(second, LogScanner.LATEST_OFFSET));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetcher fetcher =
                new LogFetcher(
                        "test",
                        status,
                        conf,
                        updater,
                        metrics,
                        new RemoteFileDownloader(1),
                        LogRecordReadContext.SchemaResolution.TARGET);
        try (TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            fetcher.registerTable(
                    new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                    new TestingClientSchemaGetter(
                            DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), updater, conf));
            assertThat(scanner.poll(Duration.ZERO).isEmpty()).isTrue();
            assertThat(scanner.poll(Duration.ZERO).isEmpty()).isTrue();
            assertThat(slow.requests.get()).isOne();
            assertThat(fast.requests.get()).isOne();

            fast.completeOffset(second, 7L);
            ScanRecords records = scanner.poll(Duration.ZERO);
            assertThat(records.records(first)).isEmpty();
            assertThat(records.records(second)).hasSize(DATA1.size());
            assertThat(records.records(second).get(0).logOffset()).isEqualTo(7L);
            assertThat(status.allConsumed()).doesNotContainKey(first);

            status.unassignScanBuckets(Collections.singletonList(first));
            status.assignScanBuckets(Collections.singletonMap(first, 42L));
            slow.completeOffset(first, 100L);
            assertThat(status.getBucketOffset(first)).isEqualTo(42L);
        }
    }

    @Test
    void testLateOffsetResponseAfterScannerClose() throws Exception {
        LatestOffsetGateway gateway = new LatestOffsetGateway();
        TestingMetadataUpdater updater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(NODE1.id(), gateway)
                        .build();
        Configuration conf = new Configuration();
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID, 0);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(bucket, LogScanner.LATEST_OFFSET));
        TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
        LogFetcher fetcher = new TrackingLogFetcher(status, conf, updater, metrics);
        try (TestScanner scanner = new TestScanner(status, fetcher, metrics, conf, updater)) {
            scanner.poll(Duration.ZERO);
            assertThat(gateway.requests.get()).isOne();
        }

        gateway.completeOffset(bucket, 7L);
        assertThat(status.getBucketOffset(bucket)).isNull();
    }

    private static class LatestOffsetGateway extends TestTabletServerGateway {
        private final AtomicInteger requests = new AtomicInteger();
        private final CompletableFuture<ListOffsetsResponse> response = new CompletableFuture<>();

        private final MemoryLogRecords records;

        private LatestOffsetGateway() throws Exception {
            super(false, Collections.emptySet());
            records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        }

        @Override
        public CompletableFuture<ListOffsetsResponse> listOffsets(ListOffsetsRequest request) {
            requests.incrementAndGet();
            return response;
        }

        void completeOffset(TableBucket bucket, long offset) {
            ListOffsetsResponse result = new ListOffsetsResponse();
            result.addBucketsResp().setBucketId(bucket.getBucket()).setOffset(offset);
            response.complete(result);
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            Map<TableBucket, FetchLogResultForBucket> result = new HashMap<>();
            getFetchLogData(request)
                    .forEach(
                            (bucket, info) -> {
                                long offset = info.getFetchOffset();
                                result.put(
                                        bucket,
                                        FetchLogResultForBucket.records(
                                                bucket,
                                                offset == 7L ? records : MemoryLogRecords.EMPTY,
                                                7L + DATA1.size(),
                                                -1L,
                                                -1L));
                            });
            return CompletableFuture.completedFuture(makeFetchLogResponse(result));
        }
    }

    private static class TestScanner extends AbstractLogScanner<ScanRecords> {
        private TestScanner(
                LogScannerStatus status,
                LogFetcher fetcher,
                TestingScannerMetricGroup metrics,
                Configuration conf,
                TestingMetadataUpdater metadataUpdater) {
            super("test", status, fetcher, metrics, conf, metadataUpdater);
        }

        @Override
        protected ScanRecords emptyResult() {
            return ScanRecords.EMPTY;
        }

        @Override
        protected ScanRecords toResult(ScanRecords records) {
            return records;
        }

        @Override
        protected String notSubscribedMessage() {
            return "not subscribed";
        }
    }

    private static class TrackingLogFetcher extends LogFetcher {
        private Long deadlineNanos;

        private TrackingLogFetcher(
                LogScannerStatus status,
                Configuration conf,
                TestingMetadataUpdater metadataUpdater,
                TestingScannerMetricGroup metrics) {
            super(
                    "test",
                    status,
                    conf,
                    metadataUpdater,
                    metrics,
                    new RemoteFileDownloader(1),
                    LogRecordReadContext.SchemaResolution.TARGET);
        }

        @Override
        public void sendFetches() {}

        @Override
        public boolean awaitNotEmpty(long deadlineNanos) {
            this.deadlineNanos = deadlineNanos;
            return false;
        }
    }
}
