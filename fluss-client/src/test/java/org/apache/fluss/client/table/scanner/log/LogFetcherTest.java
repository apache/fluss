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

import org.apache.fluss.client.metadata.ClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.shaded.netty4.io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.Projection;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE3;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** UT Test for {@link LogFetcher}. */
@Isolated("Observes Netty's process-wide direct-memory metric.")
public class LogFetcherTest {
    private final TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
    private final TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();

    private TestingMetadataUpdater metadataUpdater;
    private LogFetcher logFetcher = null;

    // TODO Add more ut tests like kafka.

    @BeforeEach
    public void setup() {
        metadataUpdater = initializeMetadataUpdater();
        logFetcher = createLogFetcher(new Configuration());
    }

    @AfterEach
    public void tearDown() {
        IOUtils.closeQuietly(logFetcher);
    }

    private LogFetcher createLogFetcher(Configuration conf) {
        return createLogFetcher(conf, metadataUpdater, new RemoteFileDownloader(1));
    }

    private LogFetcher createLogFetcher(
            Configuration conf,
            TestingMetadataUpdater updater,
            RemoteFileDownloader remoteFileDownloader) {
        LogFetcher fetcher =
                new LogFetcher(
                        "default-fetcher",
                        initializeLogScannerStatus(),
                        conf,
                        updater,
                        metrics,
                        remoteFileDownloader,
                        LogRecordReadContext.SchemaResolution.TARGET);
        fetcher.registerTable(
                new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                new TestingClientSchemaGetter(
                        DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), updater, conf));
        return fetcher;
    }

    private ClientSchemaGetter createSchemaGetter(Configuration conf) {
        return new TestingClientSchemaGetter(
                DATA1_TABLE_PATH, new SchemaInfo(DATA1_SCHEMA, 0), metadataUpdater, conf);
    }

    @Test
    void testBoundedPrefetchWithCachedLeader() throws Exception {
        DelayedTabletServerGateway gateway = new DelayedTabletServerGateway();
        TestingMetadataUpdater updater = initializeMetadataUpdater(gateway);
        Configuration conf = new Configuration();
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogFetcher fetcher =
                        new LogFetcher(
                                "missing-partition",
                                initializeLogScannerStatus(),
                                conf,
                                updater,
                                TestingScannerMetricGroup.newInstance(),
                                downloader,
                                LogRecordReadContext.SchemaResolution.TARGET,
                                ReadMode.HIGH_WATERMARK,
                                true)) {
            fetcher.registerTable(
                    new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                    new TestingClientSchemaGetter(
                            DATA1_TABLE_PATH, DATA1_TABLE_INFO.getSchemaInfo(), updater, conf));
            fetcher.prefetch();
            assertThat(gateway.getRequestCount()).isOne();
            gateway.completeResponse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMissingPartitionDuringMetadataRefresh(boolean bounded) throws Exception {
        TableInfo table =
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        DATA1_TABLE_ID,
                        2,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .distributedBy(1)
                                .partitionedBy("b")
                                .build(),
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        0,
                        0);
        AtomicInteger refreshes = new AtomicInteger();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(Collections.singletonMap(DATA1_TABLE_PATH, table)) {
                    @Override
                    public void updateMetadata(
                            Set<TablePath> paths,
                            Collection<PhysicalTablePath> names,
                            Collection<Long> ids) {
                        refreshes.incrementAndGet();
                        throw new PartitionNotExistException("Partition dropped");
                    }
                };
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(
                Collections.singletonMap(new TableBucket(DATA1_TABLE_ID, 42L, 0), 0L));
        Configuration conf = new Configuration();
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogFetcher fetcher =
                        new LogFetcher(
                                "missing-partition",
                                status,
                                conf,
                                updater,
                                TestingScannerMetricGroup.newInstance(),
                                downloader,
                                LogRecordReadContext.SchemaResolution.TARGET,
                                ReadMode.HIGH_WATERMARK,
                                bounded)) {
            fetcher.registerTable(
                    new TableScanSpec(table, null, null, Collections.emptyMap()),
                    new TestingClientSchemaGetter(
                            DATA1_TABLE_PATH, table.getSchemaInfo(), updater, conf));
            fetcher.prefetch();
            if (bounded) {
                assertThat(refreshes.get()).isZero();
                assertThatThrownBy(fetcher::sendFetches)
                        .isInstanceOf(PartitionNotExistException.class);
            } else {
                assertThat(refreshes.get()).isOne();
                fetcher.sendFetches();
            }
            assertThat(refreshes.get()).isEqualTo(bounded ? 1 : 2);
        }
    }

    @Test
    void testFetchRequestPreservesBucketOrderAcrossTables() {
        TablePath otherPath = TablePath.of("test_db", "other_table");
        long otherTableId = DATA1_TABLE_ID + 1;
        TableInfo otherTable =
                TableInfo.of(
                        otherPath,
                        otherTableId,
                        2,
                        DATA1_TABLE_DESCRIPTOR,
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        0,
                        0);
        Map<TablePath, TableInfo> tables = new HashMap<>();
        tables.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        tables.put(otherPath, otherTable);
        IOUtils.closeQuietly(logFetcher);
        metadataUpdater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Arrays.asList(NODE1, NODE1, NODE2),
                        tables,
                        null,
                        new Configuration());
        logFetcher = createLogFetcher(new Configuration());
        Predicate filter = new PredicateBuilder(otherTable.getRowType()).greaterThan(0, 5);
        logFetcher.registerTable(
                new TableScanSpec(
                        otherTable, Projection.of(new int[] {1}), filter, Collections.emptyMap()),
                new TestingClientSchemaGetter(
                        otherPath,
                        otherTable.getSchemaInfo(),
                        metadataUpdater,
                        new Configuration()));
        TableBucket a0 = new TableBucket(otherTableId, 0);
        TableBucket a1 = new TableBucket(otherTableId, 1);
        TableBucket a2 = new TableBucket(otherTableId, 2);
        TableBucket b0 = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket b1 = new TableBucket(DATA1_TABLE_ID, 1);
        List<TableBucket> buckets = Arrays.asList(a0, a2, b0, b1, a1);
        Map<TableBucket, Long> offsets = new HashMap<>();
        buckets.forEach(bucket -> offsets.put(bucket, 0L));
        logFetcher.getLogScannerStatus().assignScanBuckets(offsets);

        Map<Integer, FetchLogRequest> requests = logFetcher.prepareFetchLogRequests(buckets);

        List<PbFetchLogReqForTable> tablesForLeader = requests.get(1).getTablesReqsList();
        assertThat(tablesForLeader)
                .extracting(PbFetchLogReqForTable::getTableId)
                .containsExactly(otherTableId, DATA1_TABLE_ID, otherTableId);
        for (PbFetchLogReqForTable entry :
                Arrays.asList(tablesForLeader.get(0), tablesForLeader.get(2))) {
            assertThat(entry.isProjectionPushdownEnabled()).isTrue();
            assertThat(entry.getProjectedFields()).containsExactly(1);
            assertThat(
                            PredicateMessageUtils.toPredicate(
                                    entry.getFilterPredicate(), otherTable.getRowType()))
                    .isEqualTo(filter);
            assertThat(entry.getFilterSchemaId()).isEqualTo(otherTable.getSchemaId());
        }
        assertThat(tablesForLeader.get(0).getBucketsReqsList())
                .extracting(PbFetchLogReqForBucket::getBucketId)
                .containsExactly(0);
        assertThat(tablesForLeader.get(1).getBucketsReqsList())
                .extracting(PbFetchLogReqForBucket::getBucketId)
                .containsExactly(0, 1);
        assertThat(tablesForLeader.get(2).getBucketsReqsList())
                .extracting(PbFetchLogReqForBucket::getBucketId)
                .containsExactly(1);
        assertThat(requests.get(2).getTablesReqsList()).hasSize(1);
        assertThat(requests.get(2).getTablesReqsList().get(0).getBucketsReqsList())
                .extracting(PbFetchLogReqForBucket::getBucketId)
                .containsExactly(2);
    }

    @Test
    void testVariantHintsUseTableIndexesAfterColumnReordering() {
        TablePath path = TablePath.of("test_db", "variant_projection");
        long tableId = DATA1_TABLE_ID + 1;
        TableInfo table =
                TableInfo.of(
                        path,
                        tableId,
                        1,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("unused", DataTypes.VARIANT())
                                                .column("v", DataTypes.VARIANT())
                                                .build())
                                .distributedBy(3)
                                .build(),
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        0,
                        0);
        Map<TablePath, TableInfo> tables = new HashMap<>();
        tables.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        tables.put(path, table);
        IOUtils.closeQuietly(logFetcher);
        metadataUpdater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Arrays.asList(NODE1, NODE1, NODE2),
                        tables,
                        null,
                        new Configuration());
        logFetcher = createLogFetcher(new Configuration());
        logFetcher.registerTable(
                new TableScanSpec(
                        table,
                        Projection.of(new int[] {2, 0}),
                        null,
                        Collections.singletonMap(2, Arrays.asList("x", "y"))),
                new TestingClientSchemaGetter(
                        path, table.getSchemaInfo(), metadataUpdater, new Configuration()));
        TableBucket bucket = new TableBucket(tableId, 0);
        logFetcher.getLogScannerStatus().assignScanBuckets(Collections.singletonMap(bucket, 0L));
        PbFetchLogReqForTable request =
                logFetcher
                        .prepareFetchLogRequests(Collections.singletonList(bucket))
                        .get(1)
                        .getTablesReqAt(0);
        assertThat(request.getProjectedFields()).containsExactly(0, 2);
        assertThat(request.getVariantFieldProjectionsCount()).isEqualTo(1);
        assertThat(request.getVariantFieldProjectionAt(0).getColumnIndex()).isEqualTo(2);
        assertThat(request.getVariantFieldProjectionAt(0).getFieldNamesList())
                .containsExactly("x", "y");
    }

    @Test
    void sendFetchRequestWithNotLeaderOrFollowerException() {
        List<TableBucket> fetchable = Collections.singletonList(tb1);
        Map<Integer, FetchLogRequest> requestMap = logFetcher.prepareFetchLogRequests(fetchable);
        Set<Integer> serverSet = requestMap.keySet();
        assertThat(serverSet).containsExactlyInAnyOrder(1);

        assertThat(metadataUpdater.getBucketLocation(tb1))
                .hasValue(
                        new BucketLocation(
                                PhysicalTablePath.of(DATA1_TABLE_PATH),
                                tb1,
                                1,
                                new int[] {1, 2, 3}));

        // send fetchLogRequest to serverId 1, which will respond with NotLeaderOrFollowerException
        // as responseLogicId=1 do.
        logFetcher.sendFetchRequest(1, requestMap.get(1));

        // When NotLeaderOrFollowerException is received, the bucketLocation will be removed from
        // metadata updater to trigger get the latest bucketLocation in next fetch round.
        assertThat(metadataUpdater.getBucketLocation(tb1)).isNotPresent();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRefetchBucketAfterLeaderNotAvailable(boolean useDirectMemory) throws Exception {
        IOUtils.closeQuietly(logFetcher);
        long fetchOffset = 5L;
        MemoryLogRecords records = genMemoryLogRecordsWithBaseOffset(fetchOffset, DATA1);
        metadataUpdater =
                initializeMetadataUpdater(
                        new ErrorThenRecordsTabletServerGateway(
                                Errors.LEADER_NOT_AVAILABLE_EXCEPTION,
                                records,
                                fetchOffset + DATA1.size()));
        Configuration conf = new Configuration();
        if (useDirectMemory) {
            conf.set(ConfigOptions.CLIENT_ARROW_USE_DIRECT_MEMORY, true);
        }
        logFetcher = createLogFetcher(conf);
        long nettyMemoryBefore = UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory();
        LogScannerStatus scannerStatus = logFetcher.getLogScannerStatus();
        scannerStatus.assignScanBuckets(Collections.singletonMap(tb1, fetchOffset));

        logFetcher.sendFetchRequest(
                1, logFetcher.prepareFetchLogRequests(Collections.singletonList(tb1)).get(1));

        assertThat(metadataUpdater.getBucketLocation(tb1)).isNotPresent();
        assertThat(logFetcher.collectFetch()).isEmpty();
        assertThat(scannerStatus.getBucketOffset(tb1)).isEqualTo(fetchOffset);

        metadataUpdater.updateTableInfos(
                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        FetchLogRequest retryRequest =
                logFetcher.prepareFetchLogRequests(Collections.singletonList(tb1)).get(1);
        assertThat(getFetchLogData(retryRequest).get(tb1).getFetchOffset()).isEqualTo(fetchOffset);
        logFetcher.sendFetchRequest(1, retryRequest);

        assertThat(logFetcher.collectFetch().records(tb1)).hasSize(DATA1.size());
        assertThat(scannerStatus.getBucketOffset(tb1)).isEqualTo(fetchOffset + DATA1.size());
        long nettyMemoryAfter = UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory();
        if (useDirectMemory) {
            assertThat(nettyMemoryAfter).isGreaterThan(nettyMemoryBefore);
        } else {
            assertThat(nettyMemoryAfter).isEqualTo(nettyMemoryBefore);
        }
        logFetcher.close();
        assertThat(UnpooledByteBufAllocator.DEFAULT.metric().usedDirectMemory())
                .isEqualTo(nettyMemoryBefore);
    }

    @Test
    void testInflightDataFetchIsDiscardedAfterOffsetReset() {
        IOUtils.closeQuietly(logFetcher);
        DelayedTabletServerGateway gateway = new DelayedTabletServerGateway();
        metadataUpdater = initializeMetadataUpdater(gateway);
        logFetcher = createLogFetcher(new Configuration());
        logFetcher.sendFetches();

        LogScannerStatus status = logFetcher.getLogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(tb1, LogScanner.LATEST_OFFSET));
        BucketScanStatus reset = status.beginOffsetResets(0L).get(tb1);
        status.completeOffsetReset(tb1, reset, 10L);
        gateway.completeResponse();

        assertThat(logFetcher.getCompletedFetchesSize()).isZero();
        assertThat(metadataUpdater.getBucketLocation(tb1)).isPresent();
        assertThat(status.getBucketOffset(tb1)).isEqualTo(10L);
    }

    @Test
    void testLatestResetRetriesWithFreshMetadata() throws Exception {
        IOUtils.closeQuietly(logFetcher);
        AtomicInteger requests = new AtomicInteger();
        CompletableFuture<ListOffsetsResponse> retriedOffsets = new CompletableFuture<>();
        TestTabletServerGateway gateway =
                new TestTabletServerGateway(false, Collections.emptySet()) {
                    @Override
                    public CompletableFuture<ListOffsetsResponse> listOffsets(
                            ListOffsetsRequest request) {
                        if (requests.incrementAndGet() == 1) {
                            ListOffsetsResponse response = new ListOffsetsResponse();
                            response.addBucketsResp()
                                    .setBucketId(tb1.getBucket())
                                    .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code());
                            return CompletableFuture.completedFuture(response);
                        }
                        return retriedOffsets;
                    }
                };
        BlockingMetadataUpdater updater = new BlockingMetadataUpdater(gateway);
        metadataUpdater = updater;
        logFetcher = createLogFetcher(new Configuration());
        LogScannerStatus status = logFetcher.getLogScannerStatus();
        status.assignScanBuckets(Collections.singletonMap(tb1, LogScanner.LATEST_OFFSET));
        logFetcher.resetPositionsIfNeeded();
        assertThat(updater.getBucketLocation(tb1)).isNotPresent();
        assertThat(status.getBucketOffset(tb1)).isNull();

        updater.continueMetadataUpdate();
        retry(
                Duration.ofSeconds(10),
                () -> {
                    logFetcher.resetPositionsIfNeeded();
                    assertThat(requests.get()).isEqualTo(2);
                });
        assertThat(updater.metadataUpdateStarted).isCompletedWithValue(Thread.currentThread());
        assertThat(status.getBucketOffset(tb1)).isNull();

        ListOffsetsResponse response = new ListOffsetsResponse();
        response.addBucketsResp().setBucketId(tb1.getBucket()).setOffset(42L);
        retriedOffsets.complete(response);
        assertThat(status.getBucketOffset(tb1)).isEqualTo(42L);
    }

    @Test
    void testUnregisterTableDiscardsBufferedFetches() {
        Map<Integer, FetchLogRequest> requestMap =
                logFetcher.prepareFetchLogRequests(Collections.singletonList(tb1));
        logFetcher.sendFetchRequest(1, requestMap.get(1));
        assertThat(logFetcher.getCompletedFetchesSize()).isEqualTo(1);

        logFetcher.getLogScannerStatus().unassignScanBuckets(Collections.singletonList(tb1));
        logFetcher.unregisterTable(DATA1_TABLE_ID);

        assertThat(logFetcher.getCompletedFetchesSize()).isZero();
        assertThat(logFetcher.getRegisteredTableCount()).isZero();
    }

    @Test
    void testDiscardStaleResponseAfterTableReregistered() {
        IOUtils.closeQuietly(logFetcher);
        DelayedTabletServerGateway delayedGateway = new DelayedTabletServerGateway();
        metadataUpdater = initializeMetadataUpdater(delayedGateway);
        Configuration conf = new Configuration();
        logFetcher = createLogFetcher(conf);

        Map<Integer, FetchLogRequest> requestMap =
                logFetcher.prepareFetchLogRequests(Collections.singletonList(tb1));
        logFetcher.sendFetchRequest(1, requestMap.get(1));

        logFetcher.getLogScannerStatus().unassignScanBuckets(Collections.singletonList(tb1));
        logFetcher.unregisterTable(DATA1_TABLE_ID);
        logFetcher.registerTable(
                new TableScanSpec(DATA1_TABLE_INFO, null, null, Collections.emptyMap()),
                createSchemaGetter(conf));
        logFetcher.getLogScannerStatus().assignScanBuckets(Collections.singletonMap(tb1, 0L));

        delayedGateway.completeResponse();

        assertThat(logFetcher.getCompletedFetchesSize()).isZero();
        assertThat(logFetcher.getRegisteredTableCount()).isEqualTo(1);
    }

    @Test
    void testSendFetchesRechecksFetchableBucketsAfterMetadataUpdate() throws Exception {
        IOUtils.closeQuietly(logFetcher);
        DelayedTabletServerGateway delayedGateway = new DelayedTabletServerGateway();
        BlockingMetadataUpdater blockingMetadataUpdater =
                new BlockingMetadataUpdater(delayedGateway);
        metadataUpdater = blockingMetadataUpdater;
        logFetcher = createLogFetcher(new Configuration());

        logFetcher.sendFetches();
        assertThat(delayedGateway.getRequestCount()).isOne();

        blockingMetadataUpdater.invalidateTableMetadata();
        // Keep the test thread free to release the metadata update latch.
        CompletableFuture<Void> secondSend =
                CompletableFuture.runAsync(
                        logFetcher::sendFetches,
                        task -> new Thread(task, "log-fetcher-second-send").start());
        try {
            blockingMetadataUpdater.metadataUpdateStarted.get(30, TimeUnit.SECONDS);
            delayedGateway.completeResponse();
            assertThat(logFetcher.getCompletedFetchesSize()).isOne();
        } finally {
            blockingMetadataUpdater.continueMetadataUpdate();
            delayedGateway.completeResponse();
        }

        secondSend.get(30, TimeUnit.SECONDS);
        assertThat(delayedGateway.getRequestCount()).isOne();
    }

    @Test
    void testPrepareFetchLogRequestWithReadPreference() throws Exception {
        Map<Integer, FetchLogRequest> defaultRequestMap =
                logFetcher.prepareFetchLogRequests(Collections.singletonList(tb1));
        FetchLogRequest defaultRequest = defaultRequestMap.get(1);
        assertThat(defaultRequest.hasReadPreference()).isTrue();
        assertThat(defaultRequest.getReadPreference())
                .isEqualTo(FetchLogReadPreference.LOCAL_FIRST.value());

        Configuration remoteFirstConf = new Configuration();
        remoteFirstConf.setString(
                ConfigOptions.CLIENT_SCANNER_LOG_READ_PREFERENCE.key(),
                FetchLogReadPreference.REMOTE_FIRST.toString());
        LogFetcher remoteFirstFetcher = createLogFetcher(remoteFirstConf);
        try {
            Map<Integer, FetchLogRequest> remoteFirstRequestMap =
                    remoteFirstFetcher.prepareFetchLogRequests(Collections.singletonList(tb1));
            FetchLogRequest remoteFirstRequest = remoteFirstRequestMap.get(1);
            assertThat(remoteFirstRequest.hasReadPreference()).isTrue();
            assertThat(remoteFirstRequest.getReadPreference())
                    .isEqualTo(FetchLogReadPreference.REMOTE_FIRST.value());
        } finally {
            remoteFirstFetcher.close();
        }
    }

    @Test
    void testRemoteFetchSkipsPrefixOnlyForFirstSegment(@TempDir Path tabletDir) throws Exception {
        MemoryLogRecords prefix = genMemoryLogRecordsWithBaseOffset(0L, DATA1);
        MemoryLogRecords tail = genMemoryLogRecordsWithBaseOffset(DATA1.size(), DATA1);
        long secondStart = 2L * DATA1.size();
        MemoryLogRecords next = genMemoryLogRecordsWithBaseOffset(secondStart, DATA1);
        RemoteLogSegment first = writeSegment(tabletDir, 0L, prefix, tail);
        RemoteLogSegment second = writeSegment(tabletDir, secondStart, next);
        TestingMetadataUpdater updater =
                initializeMetadataUpdater(
                        remoteFetchGateway(
                                tabletDir.toString(), prefix.sizeInBytes(), first, second));
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogFetcher fetcher = createLogFetcher(new Configuration(), updater, downloader)) {
            // The index points to the second batch, but only its last record is requested.
            long offset = secondStart - 1;
            fetcher.getLogScannerStatus().updateOffset(tb1, offset);
            fetcher.sendFetches();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (offset < second.remoteLogEndOffset()) {
                assertThat(fetcher.awaitNotEmpty(deadline)).isTrue();
                for (ScanRecord record : fetcher.collectFetch().records(tb1)) {
                    assertThat(record.logOffset()).isEqualTo(offset++);
                }
            }
            assertThat(offset).isEqualTo(second.remoteLogEndOffset());
            assertThat(metrics.remoteFetchBytes().getCount())
                    .isEqualTo(tail.sizeInBytes() + next.sizeInBytes());
        }
    }

    @Test
    void throwExceptionWhenRemoteDownloadFails() throws Exception {
        TestingMetadataUpdater localMetadataUpdater =
                initializeMetadataUpdater(
                        remoteFetchGateway(
                                "/tmp/remote/log",
                                0,
                                remoteSegment(UUID.randomUUID(), 0L, 100L, 1024)));

        try (RemoteFileDownloader failingDownloader =
                        new RemoteFileDownloader(1) {
                            @Override
                            protected long downloadFile(
                                    Path targetFilePath, FsPath remoteFilePath, long startPosition)
                                    throws IOException {
                                throw new IOException("Simulated remote download failure");
                            }
                        };
                LogFetcher fetcher =
                        createLogFetcher(
                                new Configuration(), localMetadataUpdater, failingDownloader)) {

            Map<Integer, FetchLogRequest> requestMap =
                    fetcher.prepareFetchLogRequests(Collections.singletonList(tb1));
            fetcher.sendFetchRequest(1, requestMap.get(1));
            retry(Duration.ofSeconds(30), () -> assertThat(fetcher.hasAvailableFetches()).isTrue());
            // collectFetch should throw FetchException due to download failure
            assertThatThrownBy(fetcher::collectFetch)
                    .isInstanceOf(FetchException.class)
                    .rootCause()
                    .hasMessageContaining("Simulated remote download failure");
        }
    }

    private LogScannerStatus initializeLogScannerStatus() {
        Map<TableBucket, Long> scanBucketAndOffsets = new HashMap<>();
        scanBucketAndOffsets.put(tb1, 0L);
        LogScannerStatus status = new LogScannerStatus();
        status.assignScanBuckets(scanBucketAndOffsets);
        return status;
    }

    private RemoteLogSegment writeSegment(
            Path tabletDir, long startOffset, MemoryLogRecords... batches) throws IOException {
        UUID id = UUID.randomUUID();
        Path dir = Files.createDirectory(tabletDir.resolve(id.toString()));
        try (FileLogRecords file =
                FileLogRecords.open(FlussPaths.logFile(dir.toFile(), startOffset))) {
            for (MemoryLogRecords batch : batches) {
                file.append(batch);
            }
            return remoteSegment(
                    id,
                    startOffset,
                    startOffset + (long) batches.length * DATA1.size(),
                    file.sizeInBytes());
        }
    }

    private RemoteLogSegment remoteSegment(UUID id, long startOffset, long endOffset, int size) {
        return RemoteLogSegment.Builder.builder()
                .tableBucket(tb1)
                .physicalTablePath(PhysicalTablePath.of(DATA1_TABLE_PATH))
                .remoteLogSegmentId(id)
                .remoteLogStartOffset(startOffset)
                .remoteLogEndOffset(endOffset)
                .maxTimestamp(1000L)
                .segmentSizeInBytes(size)
                .build();
    }

    private TestTabletServerGateway remoteFetchGateway(
            String tabletDir, int firstStartPos, RemoteLogSegment... segments) {
        RemoteLogFetchInfo info =
                new RemoteLogFetchInfo(tabletDir, null, Arrays.asList(segments), firstStartPos);
        FetchLogResultForBucket result =
                FetchLogResultForBucket.remote(
                        tb1, info, segments[segments.length - 1].remoteLogEndOffset());
        return new TestTabletServerGateway(false, Collections.emptySet()) {
            @Override
            public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
                return CompletableFuture.completedFuture(
                        makeFetchLogResponse(Collections.singletonMap(tb1, result)));
            }
        };
    }

    private static class TestingTabletServerGateway extends TestTabletServerGateway {

        public TestingTabletServerGateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            Map<TableBucket, FetchReqInfo> fetchLogData = getFetchLogData(request);
            Map<TableBucket, FetchLogResultForBucket> resultForBucketMap = new HashMap<>();
            // return with NotLeaderOrFollowerException.
            fetchLogData.forEach(
                    (tableBucket, fetchData) -> {
                        FetchLogResultForBucket fetchLogResultForBucket =
                                FetchLogResultForBucket.error(
                                        tableBucket,
                                        ApiError.fromThrowable(
                                                new NotLeaderOrFollowerException(
                                                        "mock fetchLog fail for not leader or follower exception.")));
                        resultForBucketMap.put(tableBucket, fetchLogResultForBucket);
                    });
            return CompletableFuture.completedFuture(makeFetchLogResponse(resultForBucketMap));
        }
    }

    private static class ErrorThenRecordsTabletServerGateway extends TestTabletServerGateway {
        private final Errors error;
        private final MemoryLogRecords records;
        private final long highWatermark;
        private boolean errorReturned;

        ErrorThenRecordsTabletServerGateway(
                Errors error, MemoryLogRecords records, long highWatermark) {
            super(false, Collections.emptySet());
            this.error = error;
            this.records = records;
            this.highWatermark = highWatermark;
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            Map<TableBucket, FetchLogResultForBucket> resultForBucketMap = new HashMap<>();
            for (TableBucket tableBucket : getFetchLogData(request).keySet()) {
                resultForBucketMap.put(
                        tableBucket,
                        errorReturned
                                ? FetchLogResultForBucket.records(
                                        tableBucket, records, highWatermark, -1L, -1L)
                                : FetchLogResultForBucket.error(
                                        tableBucket, new ApiError(error, "mock fetch error")));
            }
            errorReturned = true;
            return CompletableFuture.completedFuture(makeFetchLogResponse(resultForBucketMap));
        }
    }

    private static class DelayedTabletServerGateway extends TestingTabletServerGateway {
        private final CompletableFuture<FetchLogResponse> responseFuture =
                new CompletableFuture<>();
        private final AtomicInteger requestCount = new AtomicInteger();
        private FetchLogResponse response;

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            requestCount.incrementAndGet();
            response = super.fetchLog(request).join();
            return responseFuture;
        }

        private int getRequestCount() {
            return requestCount.get();
        }

        private void completeResponse() {
            responseFuture.complete(response);
        }
    }

    private static class BlockingMetadataUpdater extends TestingMetadataUpdater {
        private final CompletableFuture<Thread> metadataUpdateStarted = new CompletableFuture<>();
        private final CountDownLatch continueMetadataUpdate = new CountDownLatch(1);
        private final Cluster refreshedCluster;

        private BlockingMetadataUpdater(TestTabletServerGateway gateway) {
            super(
                    COORDINATOR,
                    Arrays.asList(NODE1, NODE2, NODE3),
                    Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO),
                    Collections.singletonMap(1, gateway),
                    new Configuration());
            refreshedCluster = getCluster();
        }

        @Override
        public void updateTableOrPartitionMetadata(TablePath tablePath, Long partitionId) {
            metadataUpdateStarted.complete(Thread.currentThread());
            try {
                if (!continueMetadataUpdate.await(30, TimeUnit.SECONDS)) {
                    throw new AssertionError("Timed out waiting to continue metadata update");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while blocking metadata update", e);
            }
            updateCluster(refreshedCluster);
        }

        private void invalidateTableMetadata() {
            updateCluster(
                    getCluster()
                            .invalidPhysicalTableBucketMeta(
                                    Collections.singleton(PhysicalTablePath.of(DATA1_TABLE_PATH))));
        }

        private void continueMetadataUpdate() {
            continueMetadataUpdate.countDown();
        }
    }

    private TestingMetadataUpdater initializeMetadataUpdater() {
        return initializeMetadataUpdater(new TestingTabletServerGateway());
    }

    private TestingMetadataUpdater initializeMetadataUpdater(TestTabletServerGateway gateway) {
        return new TestingMetadataUpdater(
                TestingMetadataUpdater.COORDINATOR,
                Arrays.asList(NODE1, NODE2, NODE3),
                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO),
                Collections.singletonMap(1, gateway),
                new Configuration());
    }
}
