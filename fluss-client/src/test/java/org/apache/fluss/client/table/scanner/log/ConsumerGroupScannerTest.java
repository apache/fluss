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

import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.ConsumerOffsetReset;
import org.apache.fluss.exception.FencedMemberEpochException;
import org.apache.fluss.exception.GroupMaxSizeReachedException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.UnknownMemberIdException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.Meter;
import org.apache.fluss.metrics.Metric;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.tablet.TestTabletServerGateway;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE3;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.fromTablePath;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.apache.fluss.utils.concurrent.FutureUtils.completedExceptionally;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests manual and managed scanning, offset controls and incremental ownership changes. */
class ConsumerGroupScannerTest {
    private static final TableBucket FIRST = new TableBucket(DATA1_TABLE_ID, 0);
    private static final TableBucket SECOND = new TableBucket(DATA1_TABLE_ID, 1);
    private final Configuration conf =
            new Configuration()
                    .set(ConfigOptions.CLIENT_CONSUMER_GROUP_ID, "test-group")
                    .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, false);
    private final ScannerGateway gateway = new ScannerGateway();

    @Test
    void testConsumeAndCommittedRequireGroupId() throws Exception {
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(new Configuration(), downloader)) {
            assertThatThrownBy(scanner::consume)
                    .isInstanceOf(InvalidConsumerGroupIdException.class);
            assertThatThrownBy(() -> scanner.committed(Collections.singleton(FIRST)))
                    .isInstanceOf(InvalidConsumerGroupIdException.class);
            scanner.subscribe(0, 12L);
            assertThat(scanner.position(FIRST)).isEqualTo(12L);
        }
    }

    @Test
    void testManualSubscribeAndManagedConsumeAreExclusive() throws Exception {
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                TypedLogScanner<TestRow> scanner =
                        new TypedLogScannerImpl<>(
                                scanner(conf, downloader), TestRow.class, DATA1_TABLE_INFO, null)) {
            scanner.subscribeFromCommittedOffset(0);
            scanner.subscribe(1, 12L);
            scanner.unsubscribe(1);
            assertThatThrownBy(scanner::consume)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("manual subscribe(...)")
                    .hasMessageContaining("managed consume(...)");
            assertThatThrownBy(scanner::stopConsume).isInstanceOf(IllegalStateException.class);
            assertThat(scanner.assignment()).containsExactly(FIRST);
            scanner.unsubscribe(0);
            assertThat(scanner.assignment()).isEmpty();

            scanner.consume();
            // A managed subscription is active even before poll installs the first assignment.
            assertThatThrownBy(() -> scanner.subscribe(0, 7L))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("manual subscribe(...)")
                    .hasMessageContaining("managed consume(...)");
            assertThatThrownBy(() -> scanner.subscribeFromBeginning(0))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> scanner.subscribeFromCommittedOffset(0))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> scanner.unsubscribe(0))
                    .isInstanceOf(IllegalStateException.class);
            scanner.stopConsume();
            scanner.subscribe(0, 7L);
            assertThat(scanner.position(FIRST)).isEqualTo(7L);
        }
    }

    @Test
    void testCommitMembershipFollowsSubscriptionMode() throws Exception {
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        GetConsumerOffsetsResponse offsets = new GetConsumerOffsetsResponse();
        offsets.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(12L);
        offsets.getTableAt(0).addBucket().setBucketId(1).setOffset(13L);
        gateway.offsets.complete(offsets);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.subscribe(0, 42L);
            scanner.unsubscribe(0);
            scanner.consume();
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(20));
                        return scanner.assignment().size() == 2;
                    },
                    Duration.ofSeconds(5),
                    "Scanner did not receive a managed assignment after unsubscribing");
            assertThat(scanner.position(FIRST)).isEqualTo(12L);
            scanner.commitSync();
            assertThat(gateway.commits).hasSize(1);
            CommitConsumerOffsetsRequest managed = gateway.commits.get(0);
            assertThat(managed.getMemberId()).isNotEmpty();
            assertThat(managed.getMemberEpoch()).isOne();

            scanner.stopConsume();
            assertThat(scanner.assignment()).isEmpty();
            assertThatThrownBy(() -> scanner.poll(Duration.ZERO))
                    .isInstanceOf(IllegalStateException.class);
            gateway.records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
            scanner.subscribe(0, 7L);
            assertThat(pollRecords(scanner).records(FIRST).get(0).logOffset()).isEqualTo(7L);
            scanner.commitSync();
            assertThat(gateway.commits).hasSize(2);
            CommitConsumerOffsetsRequest manual = gateway.commits.get(1);
            assertThat(manual.hasMemberId()).isFalse();
            assertThat(manual.hasMemberEpoch()).isFalse();
            assertThat(manual.getTableAt(0).getBucketsList()).hasSize(1);
            assertThat(manual.getTableAt(0).getBucketAt(0).getBucketId()).isZero();
            assertThat(manual.getTableAt(0).getBucketAt(0).getOffset()).isEqualTo(8L);
        }
    }

    @Test
    void testAssignmentAndSeekResolveConcreteOffsets() throws Exception {
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.subscribe(0, 10L);
            Set<TableBucket> snapshot = scanner.assignment();
            scanner.subscribe(1, 11L);
            assertThat(snapshot).containsExactly(FIRST);
            assertThatThrownBy(snapshot::clear).isInstanceOf(UnsupportedOperationException.class);
            assertThat(scanner.assignment()).containsExactlyInAnyOrder(FIRST, SECOND);
            scanner.seek(FIRST, 8L);
            assertThat(scanner.position(FIRST)).isEqualTo(8L);
            assertThat(scanner.position(SECOND)).isEqualTo(11L);
            assertThatThrownBy(() -> scanner.seek(FIRST, -1L))
                    .isInstanceOf(IllegalArgumentException.class);

            scanner.seekToBeginning(Collections.emptyList());
            assertThat(scanner.position(FIRST)).isEqualTo(3L);
            assertThat(scanner.position(SECOND)).isEqualTo(4L);
            scanner.seekToEnd(Collections.singleton(SECOND));
            assertThat(scanner.position(FIRST)).isEqualTo(3L);
            assertThat(scanner.position(SECOND)).isEqualTo(24L);
            scanner.seekToEnd(Collections.emptyList());
            assertThat(scanner.position(FIRST)).isEqualTo(23L);
            scanner.unsubscribe(0);
            assertThatThrownBy(() -> scanner.position(FIRST))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> scanner.seek(FIRST, 5L))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testCommittedLookupTimeoutAndResume() throws Exception {
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.subscribeFromCommittedOffset(0);
            assertThatThrownBy(() -> scanner.committed(scanner.assignment(), Duration.ZERO))
                    .isInstanceOf(TimeoutException.class);
            GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
            response.addTable()
                    .setTableId(DATA1_TABLE_ID)
                    .addBucket()
                    .setBucketId(0)
                    .setOffset(12L)
                    .setMetadata("checkpoint");
            gateway.offsets.complete(response);
            assertThat(scanner.committed(scanner.assignment()))
                    .containsOnlyKeys(FIRST)
                    .containsEntry(FIRST, new OffsetMetadata(12L, "checkpoint"));
            assertThat(scanner.position(FIRST)).isEqualTo(12L);
            scanner.seek(FIRST, 7L);
            assertThat(scanner.committed(scanner.assignment(), Duration.ofSeconds(1)))
                    .containsEntry(FIRST, new OffsetMetadata(12L, "checkpoint"));
            assertThat(scanner.position(FIRST)).isEqualTo(7L);
        }
    }

    @Test
    void testPollRetriesTimedOutAssignmentLookupWithinItsBudget() throws Exception {
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofMillis(250));
        gateway.stallFirstLookup = true;
        gateway.records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        GetConsumerOffsetsResponse response = new GetConsumerOffsetsResponse();
        response.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(7L);
        response.getTableAt(0).addBucket().setBucketId(1).setOffset(7L);
        gateway.offsets.complete(response);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume();
            assertThat(scanner.poll(Duration.ofSeconds(3)).isEmpty()).isFalse();
        }
    }

    @Test
    void testFencingLosesBucketsOnPollAndRejoinsWithoutCommitting() throws Exception {
        conf.set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, true)
                .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_INTERVAL, Duration.ofHours(1));
        gateway.offsets.complete(new GetConsumerOffsetsResponse());
        Thread application = Thread.currentThread();
        List<String> callbacks = new ArrayList<>();
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume(
                    new ConsumerRebalanceListener() {
                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsAssigned(Collection<TableBucket> buckets) {
                            assertThat(buckets).containsExactlyInAnyOrder(FIRST, SECOND);
                            callbacks.add("assigned");
                            buckets.forEach(bucket -> scanner.seek(bucket, 7L));
                        }

                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsRevoked(Collection<TableBucket> buckets) {
                            callbacks.add("revoked");
                        }

                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsLost(Collection<TableBucket> buckets) {
                            assertThat(Thread.currentThread()).isSameAs(application);
                            assertThat(buckets).containsExactlyInAnyOrder(FIRST, SECOND);
                            callbacks.add("lost");
                        }
                    });
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(50));
                        return !callbacks.isEmpty();
                    },
                    Duration.ofSeconds(10),
                    "Scanner did not acquire the initial assignment");
            gateway.fenceNextHeartbeat.set(true);
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(50));
                        return callbacks.size() >= 3;
                    },
                    Duration.ofSeconds(10),
                    "Scanner did not rejoin after fencing");
            assertThat(callbacks).containsExactly("assigned", "lost", "assigned");
            assertThat(gateway.joins).isEqualTo(2);
            assertThat(gateway.commits).isEmpty();
            assertThat(scanner.assignment()).containsExactlyInAnyOrder(FIRST, SECOND);
        }
    }

    @Test
    void testMissingOffsetDoesNotPartiallyInstallAssignment() throws Exception {
        conf.set(ConfigOptions.CLIENT_CONSUMER_AUTO_OFFSET_RESET, ConsumerOffsetReset.NONE);
        GetConsumerOffsetsResponse partial = new GetConsumerOffsetsResponse();
        partial.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(7L);
        gateway.offsets.complete(partial);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume();
            for (int i = 0; i < 2; i++) {
                assertThatThrownBy(() -> scanner.poll(Duration.ofSeconds(5)))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("reset policy is none");
                assertThat(scanner.assignment()).isEmpty();
            }
            partial.getTableAt(0).addBucket().setBucketId(1).setOffset(8L);
            scanner.poll(Duration.ofMillis(50));
            assertThat(scanner.position(SECOND)).isEqualTo(8L);
        }
    }

    @Test
    void testAssignmentDoesNotReuseLookupFromBeforeJoin() throws Exception {
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            assertThatThrownBy(
                            () ->
                                    scanner.committed(
                                            new HashSet<>(Arrays.asList(FIRST, SECOND)),
                                            Duration.ZERO))
                    .isInstanceOf(TimeoutException.class);
            GetConsumerOffsetsResponse fresh = new GetConsumerOffsetsResponse();
            fresh.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(12L);
            gateway.offsets = CompletableFuture.completedFuture(fresh);
            scanner.consume();
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(20));
                        return scanner.assignment().contains(FIRST);
                    },
                    Duration.ofSeconds(5),
                    "No fresh assignment");
            assertThat(scanner.position(FIRST)).isEqualTo(12L);
        }
    }

    @Test
    void testStopConsumeAfterFencingDeliversLossWithoutCommitOrRejoin() throws Exception {
        conf.set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, true);
        gateway.offsets.complete(new GetConsumerOffsetsResponse());
        List<String> callbacks = new ArrayList<>();
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume(
                    new ConsumerRebalanceListener() {
                        @Override
                        public void onBucketsRevoked(Collection<TableBucket> buckets) {
                            callbacks.add("revoked");
                        }

                        @Override
                        public void onBucketsAssigned(Collection<TableBucket> buckets) {
                            callbacks.add("assigned");
                            scanner.seek(FIRST, 8L);
                        }

                        @Override
                        public void onBucketsLost(Collection<TableBucket> buckets) {
                            callbacks.add("lost");
                        }
                    });
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(30));
                        return !callbacks.isEmpty();
                    },
                    Duration.ofSeconds(5),
                    "No assignment");
            gateway.fenceNextHeartbeat.set(true);
            waitUntil(
                    () -> {
                        try {
                            scanner.commitSync();
                            return false;
                        } catch (UnknownMemberIdException fenced) {
                            return true;
                        }
                    },
                    Duration.ofSeconds(5),
                    "Member was not fenced");
            gateway.commits.clear();
            scanner.stopConsume();
            assertThat(callbacks).containsExactly("assigned", "lost");
            assertThat(gateway.commits).isEmpty();
            assertThat(gateway.joins).isOne();
        }
    }

    @Test
    void testFatalJoinErrorIsThrownByPollAndClearsSubscription() throws Exception {
        gateway.joinError = new GroupMaxSizeReachedException("group is full");
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume();
            assertThatThrownBy(() -> scanner.poll(Duration.ofSeconds(10)))
                    .isSameAs(gateway.joinError);
            assertThat(scanner.assignment()).isEmpty();
            assertThatThrownBy(() -> scanner.poll(Duration.ZERO))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testManagedFetchCompletionIsAppliedByPollAndRespectsInterveningSeek() throws Exception {
        gateway.records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        gateway.fetchReady = new CompletableFuture<>();
        GetConsumerOffsetsResponse offsets = new GetConsumerOffsetsResponse();
        offsets.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(7L);
        offsets.getTableAt(0).addBucket().setBucketId(1).setOffset(7L);
        gateway.offsets.complete(offsets);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScannerImpl scanner = scanner(conf, downloader)) {
            scanner.consume();
            waitUntil(
                    () -> {
                        scanner.poll(Duration.ofMillis(20));
                        return scanner.assignment().size() == 2;
                    },
                    Duration.ofSeconds(10),
                    "Did not receive initial assignment");
            CompletableFuture.runAsync(() -> gateway.fetchReady.complete(null))
                    .get(5, TimeUnit.SECONDS);
            assertThat(scanner.logFetcher.getCompletedFetchesSize()).isZero();
            gateway.records = null;
            scanner.seek(FIRST, 30L);
            ScanRecords records = pollRecords(scanner);
            assertThat(records.buckets()).containsExactly(SECOND);
            assertThat(scanner.position(FIRST)).isEqualTo(30L);
        }
    }

    @Test
    void testRetainedRecordsAreAvailableWhileNewBucketWaitsForCommittedOffset() throws Exception {
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        GetConsumerOffsetsResponse initial = new GetConsumerOffsetsResponse();
        initial.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(0).setOffset(7L);
        initial.getTableAt(0).addBucket().setBucketId(1).setOffset(7L);
        gateway.offsets.complete(initial);
        gateway.records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScanner scanner = scanner(conf, downloader)) {
            scanner.consume();
            TableBucket retained = pollRecords(scanner).buckets().iterator().next();
            gateway.changeAssignment(0, 1, 2);
            ScanRecords next = scanner.poll(Duration.ofMillis(100));
            assertThat(
                            gateway.lookupAfterChange
                                    .get(10, TimeUnit.SECONDS)
                                    .getTableAt(0)
                                    .getBucketsList())
                    .extracting(bucket -> bucket.getBucketId())
                    .containsExactly(2);
            assertThat(gateway.offsetsAfterChange).isNotDone();
            assertThat(next.records(retained)).hasSize(1);
            assertThat(next.records(retained).get(0).logOffset()).isEqualTo(8L);

            GetConsumerOffsetsResponse added = new GetConsumerOffsetsResponse();
            added.addTable().setTableId(DATA1_TABLE_ID).addBucket().setBucketId(2).setOffset(42L);
            gateway.offsetsAfterChange.complete(added);
            scanner.poll(Duration.ofMillis(100));
            assertThat(scanner.position(new TableBucket(DATA1_TABLE_ID, 2))).isEqualTo(42L);
        }
    }

    @Test
    void testRevocationCommitsBeforeCallbackAndPreservesBufferedRecords() throws Exception {
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1)
                .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, true)
                .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_INTERVAL, Duration.ofHours(1));
        gateway.offsets.complete(new GetConsumerOffsetsResponse());
        gateway.records = genMemoryLogRecordsWithBaseOffset(7L, DATA1);
        Thread application = Thread.currentThread();
        List<TableBucket> assigned = new ArrayList<>();
        List<TableBucket> revoked = new ArrayList<>();
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScannerImpl scanner = scanner(conf, downloader)) {
            scanner.consume(
                    new ConsumerRebalanceListener() {
                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsAssigned(Collection<TableBucket> buckets) {
                            assertThat(Thread.currentThread()).isSameAs(application);
                            assigned.addAll(buckets);
                            buckets.forEach(bucket -> scanner.seek(bucket, 7L));
                        }

                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsRevoked(Collection<TableBucket> buckets) {
                            assertThat(Thread.currentThread()).isSameAs(application);
                            revoked.addAll(buckets);
                            assertThat(gateway.commits).isNotEmpty();
                            scanner.commitSync();
                        }
                    });

            ScanRecords first = pollRecords(scanner);
            assertThat(assigned).containsExactlyInAnyOrder(FIRST, SECOND);
            assertThat(scanner.logFetcher.getCompletedFetchesSize()).isEqualTo(2);
            TableBucket retained = first.buckets().iterator().next();
            TableBucket removed = retained.equals(FIRST) ? SECOND : FIRST;
            assertThat(first.records(retained).get(0).logOffset()).isEqualTo(7L);

            // Serve no further data. Only the partially consumed fetch can supply offset 8.
            gateway.changeAssignment(retained.getBucket());
            ScanRecords next = pollRecords(scanner);
            assertThat(next.buckets()).containsExactly(retained);
            assertThat(next.records(retained).get(0).logOffset()).isEqualTo(8L);
            assertThat(scanner.logFetcher.getCompletedFetchesSize()).isOne();
            assertThat(scanner.assignment()).containsExactly(retained);
            assertThat(revoked).containsExactly(removed);
            assertThat(assigned).containsExactlyInAnyOrder(FIRST, SECOND);

            assertThat(gateway.commits).hasSize(2);
            CommitConsumerOffsetsRequest finalCommit = gateway.commits.get(0);
            assertThat(finalCommit.getMemberEpoch()).isEqualTo(1);
            assertThat(finalCommit.getTableAt(0).getBucketsList()).hasSize(1);
            assertThat(finalCommit.getTableAt(0).getBucketAt(0).getBucketId())
                    .isEqualTo(removed.getBucket());
            assertThat(finalCommit.getTableAt(0).getBucketAt(0).getOffset()).isEqualTo(7L);
            assertThat(gateway.commits.get(1).getMemberEpoch()).isEqualTo(1);
            assertThat(gateway.acknowledged.get(10, TimeUnit.SECONDS))
                    .containsExactly(retained.getBucket());

            Map<String, Metric> metrics = scanner.scannerMetricGroup.getMetrics();
            assertThat(((Counter) metrics.get(MetricNames.SCANNER_RECONCILE_TOTAL)).getCount())
                    .isEqualTo(2L);
            assertThat(
                            ((Gauge<?>) metrics.get(MetricNames.SCANNER_ASSIGNED_BUCKETS_COUNT))
                                    .getValue())
                    .isEqualTo(1);
            assertThat(((Meter) metrics.get(MetricNames.SCANNER_HEARTBEATS_PER_SECOND)).getCount())
                    .isPositive();
            assertThat(
                            (Double)
                                    ((Gauge<?>)
                                                    metrics.get(
                                                            MetricNames
                                                                    .SCANNER_RECONCILE_LATENCY_AVG_MS))
                                            .getValue())
                    .isNotNegative();
            assertThat(
                            (Long)
                                    ((Gauge<?>)
                                                    metrics.get(
                                                            MetricNames
                                                                    .SCANNER_LAST_HEARTBEAT_SECONDS_AGO))
                                            .getValue())
                    .isNotNegative();
        }
    }

    private static ScanRecords pollRecords(LogScanner scanner) {
        return waitValue(
                () ->
                        Optional.of(scanner.poll(Duration.ofMillis(100)))
                                .filter(records -> !records.isEmpty()),
                Duration.ofSeconds(10),
                "No records delivered");
    }

    private LogScannerImpl scanner(Configuration config, RemoteFileDownloader downloader) {
        TestingMetadataUpdater metadata =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(NODE1.id(), gateway)
                        .withTabletServerGateway(NODE2.id(), gateway)
                        .withTabletServerGateway(NODE3.id(), gateway)
                        .build();
        return new LogScannerImpl(
                config,
                DATA1_TABLE_INFO,
                metadata,
                TestingClientMetricGroup.newInstance(),
                downloader,
                null,
                TEST_SCHEMA_GETTER,
                null,
                null,
                ReadMode.HIGH_WATERMARK);
    }

    /** POJO matching the two columns of the test table. */
    public static class TestRow {
        public Integer a;
        public String b;
    }

    private static final class ScannerGateway extends TestTabletServerGateway {
        private CompletableFuture<GetConsumerOffsetsResponse> offsets = new CompletableFuture<>();
        private final CompletableFuture<GetConsumerOffsetsRequest> lookupAfterChange =
                new CompletableFuture<>();
        private final CompletableFuture<GetConsumerOffsetsResponse> offsetsAfterChange =
                new CompletableFuture<>();
        private final CompletableFuture<Void> changeProcessed = new CompletableFuture<>();
        private final CompletableFuture<int[]> acknowledged = new CompletableFuture<>();
        private final List<CommitConsumerOffsetsRequest> commits = new ArrayList<>();
        private final AtomicBoolean fenceNextHeartbeat = new AtomicBoolean();
        private int joins;
        private MemoryLogRecords records;
        private RuntimeException joinError;
        private CompletableFuture<Void> fetchReady = CompletableFuture.completedFuture(null);
        private volatile int[] changedAssignment;
        private boolean sentChange;
        private boolean stallFirstLookup;

        private ScannerGateway() {
            super(false, Collections.emptySet());
        }

        private void changeAssignment(int... buckets) throws Exception {
            changedAssignment = buckets;
            changeProcessed.get(10, TimeUnit.SECONDS);
        }

        /** {@inheritDoc} */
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

        /** {@inheritDoc} */
        @Override
        public CompletableFuture<ConsumerGroupHeartbeatResponse> consumerGroupHeartbeat(
                ConsumerGroupHeartbeatRequest request) {
            ConsumerGroupHeartbeatResponse response =
                    new ConsumerGroupHeartbeatResponse()
                            .setMemberId(request.getMemberId())
                            .setMemberEpoch(request.getMemberEpoch() == -1 ? -1 : 1)
                            .setHeartbeatIntervalMs(20);
            if (request.getMemberEpoch() == 0) {
                if (joinError != null) {
                    return completedExceptionally(joinError);
                }
                joins++;
                PbAssignedTableBuckets table = assignment(response);
                table.addBucketId(0);
                table.addBucketId(1);
            } else if (request.getMemberEpoch() > 0 && fenceNextHeartbeat.getAndSet(false)) {
                return completedExceptionally(new FencedMemberEpochException("expired"));
            } else if (request.getMemberEpoch() > 0 && changedAssignment != null) {
                if (!sentChange) {
                    assignment(response).setBucketIds(changedAssignment);
                    sentChange = true;
                } else {
                    // This heartbeat proves the previous response reached the background queue.
                    changeProcessed.complete(null);
                    if (request.hasHasOwnedBuckets()
                            && request.isHasOwnedBuckets()
                            && request.getOwnedBucketsCount() == 1) {
                        acknowledged.complete(request.getOwnedBucketAt(0).getBucketIds());
                    }
                }
            }
            return CompletableFuture.completedFuture(response);
        }

        private static PbAssignedTableBuckets assignment(ConsumerGroupHeartbeatResponse response) {
            return response.setAssignment()
                    .addTable()
                    .setTableId(DATA1_TABLE_ID)
                    .setTablePath(fromTablePath(DATA1_TABLE_PATH));
        }

        /** {@inheritDoc} */
        @Override
        public CompletableFuture<GetConsumerOffsetsResponse> getConsumerOffsets(
                GetConsumerOffsetsRequest request) {
            if (stallFirstLookup) {
                stallFirstLookup = false;
                return new CompletableFuture<>();
            }
            if (changedAssignment != null) {
                lookupAfterChange.complete(request);
                return offsetsAfterChange;
            }
            return offsets;
        }

        /** {@inheritDoc} */
        @Override
        public CompletableFuture<CommitConsumerOffsetsResponse> commitConsumerOffsets(
                CommitConsumerOffsetsRequest request) {
            commits.add(request);
            return CompletableFuture.completedFuture(new CommitConsumerOffsetsResponse());
        }

        /** {@inheritDoc} */
        @Override
        public CompletableFuture<ListOffsetsResponse> listOffsets(ListOffsetsRequest request) {
            ListOffsetsResponse response = new ListOffsetsResponse();
            long base = request.getOffsetType() == OffsetSpec.LIST_EARLIEST_OFFSET ? 3L : 23L;
            for (int bucket : request.getBucketIds()) {
                response.addBucketsResp().setBucketId(bucket).setOffset(base + bucket);
            }
            return CompletableFuture.completedFuture(response);
        }

        /** {@inheritDoc} */
        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            if (records == null || changedAssignment != null) {
                return super.fetchLog(request);
            }
            Map<TableBucket, FetchLogResultForBucket> result = new HashMap<>();
            for (TableBucket bucket : getFetchLogData(request).keySet()) {
                result.put(bucket, FetchLogResultForBucket.records(bucket, records, 17L, -1L, -1L));
            }
            return fetchReady.thenApply(ignored -> makeFetchLogResponse(result));
        }
    }
}
