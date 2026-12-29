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

package org.apache.fluss.flink.tiering.source.enumerator;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.KvSnapshotLease;
import org.apache.fluss.client.admin.ListOffsetsResult;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.AcquireKvSnapshotLeaseResult;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.event.FailedTieringEvent;
import org.apache.fluss.flink.tiering.event.FinishedTieringEvent;
import org.apache.fluss.flink.tiering.event.TieringReachMaxDurationEvent;
import org.apache.fluss.flink.tiering.source.TieringTestBase;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.FlinkRuntimeException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.config.ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Unit tests for {@link TieringSourceEnumerator} and {@link TieringSplitGenerator}. */
class TieringSourceEnumeratorTest extends TieringTestBase {

    private static Configuration flussConf;

    @BeforeAll
    protected static void beforeAll() {
        TieringTestBase.beforeAll();
        flussConf = new Configuration(clientConf);
    }

    @BeforeEach
    protected void beforeEach() throws Exception {
        super.beforeEach();
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "null, false",
                "2026, false",
                HISTORICAL_PARTITION_VALUE + ", false",
                "null, true",
                "2026, true"
            },
            nullValues = "null")
    void testKvSnapshotsOnlyRequestedForUntieredBuckets(
            @Nullable String partitionName, boolean deletionVectors) throws Exception {
        boolean partitioned = partitionName != null;
        boolean withoutKvSnapshots =
                deletionVectors || HISTORICAL_PARTITION_VALUE.equals(partitionName);
        long tableId = 1L;
        Long partitionId = partitioned ? 2L : null;
        TableInfo tableInfo =
                TableInfo.of(
                        defaultTablePath,
                        tableId,
                        1,
                        TableDescriptor.builder(
                                        partitioned
                                                ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                                                : DEFAULT_PK_TABLE_DESCRIPTOR)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED,
                                        deletionVectors)
                                .build(),
                        null,
                        0,
                        0);
        List<PartitionInfo> partitions =
                partitioned
                        ? Collections.singletonList(
                                new PartitionInfo(
                                        partitionId,
                                        ResolvedPartitionSpec.fromPartitionValue(
                                                "date", partitionName),
                                        null,
                                        DEFAULT_BUCKET_NUM))
                        : Collections.emptyList();
        Map<Integer, CompletableFuture<Long>> offsets = new HashMap<>();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            offsets.put(bucket, CompletableFuture.completedFuture(0L));
        }
        ListOffsetsResult latestOffsets = new ListOffsetsResult(offsets);
        AtomicReference<LakeSnapshot> lakeSnapshot = new AtomicReference<>();
        AtomicReference<KvSnapshots> kvSnapshots =
                new AtomicReference<>(
                        new KvSnapshots(
                                tableId,
                                partitionId,
                                Collections.singletonMap(2, 1L),
                                Collections.singletonMap(2, 6L)));
        AtomicInteger kvSnapshotRequests = new AtomicInteger();
        Admin tieringAdmin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath path) {
                        return lakeSnapshot.get() == null
                                ? FutureUtils.completedExceptionally(
                                        new LakeTableSnapshotNotExistException("No lake snapshot"))
                                : CompletableFuture.completedFuture(lakeSnapshot.get());
                    }

                    @Override
                    public ListOffsetsResult listOffsets(
                            TablePath path, Collection<Integer> buckets, OffsetSpec spec) {
                        return latestOffsets;
                    }

                    @Override
                    public ListOffsetsResult listOffsets(
                            TablePath path,
                            String partition,
                            Collection<Integer> buckets,
                            OffsetSpec spec) {
                        return latestOffsets;
                    }

                    @Override
                    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(TablePath path) {
                        return getLatestKvSnapshots(path, null);
                    }

                    @Override
                    public CompletableFuture<KvSnapshots> getLatestKvSnapshots(
                            TablePath path, @Nullable String partition) {
                        assertThat(partition).isEqualTo(partitionName);
                        kvSnapshotRequests.incrementAndGet();
                        return CompletableFuture.completedFuture(kvSnapshots.get());
                    }
                };
        TieringSplitGenerator generator = new TieringSplitGenerator(tieringAdmin);

        assertThat(generator.generateTableSplits(tableInfo, partitions)).isEmpty();
        assertThat(kvSnapshotRequests).hasValue(0);

        TableBucket bucket0 = new TableBucket(tableId, partitionId, 0);
        TableBucket bucket1 = new TableBucket(tableId, partitionId, 1);
        TableBucket bucket2 = new TableBucket(tableId, partitionId, 2);
        Map<TableBucket, Long> committedOffsets = new HashMap<>();
        committedOffsets.put(bucket0, 0L);
        committedOffsets.put(bucket1, 10L);
        committedOffsets.put(bucket2, 12L);
        lakeSnapshot.set(new LakeSnapshot(1, committedOffsets));
        offsets.replaceAll((bucket, offset) -> CompletableFuture.completedFuture(10L));

        assertThat(generator.generateTableSplits(tableInfo, partitions))
                .containsExactly(logSplit(defaultTablePath, bucket0, partitionName, 0, 10, 0, 1));
        assertThat(kvSnapshotRequests).hasValue(0);

        committedOffsets.remove(bucket1);
        committedOffsets.remove(bucket2);
        lakeSnapshot.set(new LakeSnapshot(2, committedOffsets));
        TieringLogSplit logSplit = logSplit(defaultTablePath, bucket0, partitionName, 0, 10, 0, 2);
        // an untiered bucket is planned on the table's lake snapshot too
        TieringLogSplit bucket1LogSplit =
                logSplit(defaultTablePath, bucket1, partitionName, EARLIEST_OFFSET, 10, 0, 2);
        TieringLogSplit bucket2LogSplit =
                logSplit(defaultTablePath, bucket2, partitionName, EARLIEST_OFFSET, 10, 0, 2);
        TieringSplit untieredBucketSplit =
                withoutKvSnapshots
                        ? bucket2LogSplit
                        : new TieringSnapshotSplit(
                                defaultTablePath,
                                bucket2,
                                partitionName,
                                1,
                                6,
                                0,
                                false,
                                TieringSplit.UNKNOWN_SPLIT_INDEX,
                                TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP,
                                2);

        assertThat(generator.generateTableSplits(tableInfo, partitions))
                .containsExactly(logSplit, bucket1LogSplit, untieredBucketSplit);
        assertThat(kvSnapshotRequests).hasValue(withoutKvSnapshots ? 0 : 1);
        if (!withoutKvSnapshots) {
            kvSnapshots.set(
                    new KvSnapshots(
                            tableId, partitionId, Collections.emptyMap(), Collections.emptyMap()));
            assertThat(generator.generateTableSplits(tableInfo, partitions))
                    .containsExactly(logSplit, bucket1LogSplit, bucket2LogSplit);
            assertThat(kvSnapshotRequests).hasValue(2);

            kvSnapshots.set(null);
            assertThatThrownBy(() -> generator.generateTableSplits(tableInfo, partitions))
                    .isInstanceOf(IllegalStateException.class);

            kvSnapshots.set(
                    new KvSnapshots(
                            tableId,
                            partitionId,
                            Collections.singletonMap(2, 1L),
                            Collections.emptyMap()));
            assertThatThrownBy(() -> generator.generateTableSplits(tableInfo, partitions))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPrimaryKeyTableWithNoSnapshotSplits(boolean markDoneEnabled) throws Throwable {
        TablePath tablePath = defaultTablePath;
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        Configuration tieringConfig = new Configuration();
        tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, markDoneEnabled);
        // test get snapshot split & log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator =
                    new TieringSourceEnumerator(
                            flussConf,
                            tieringConfig,
                            context,
                            new TestingLakeTieringFactory(),
                            500);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // try to assign splits
            context.runPeriodicCallable(0);

            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            // no split assignment for empty buckets
            assertThat(actualAssignment).isEmpty();

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> bucketOffsetOfInitialWrite = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                bucketOffsetOfInitialWrite.put(tableBucket, 0L);
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 0, bucketOffsetOfInitialWrite))
                    .get();

            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
            triggerAndWaitSnapshot(tableId);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < 3; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);

            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        logSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits,
                                0));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testPrimaryKeyTableWithSnapshotSplits() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-pk-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        final Map<Integer, Long> bucketOffsetOfInitialWrite =
                upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        long snapshotId = 0;
        triggerAndWaitSnapshot(tableId);

        int expectNumberOfSplits = 3;

        // test get snapshot split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            List<TieringSplit> expectedSnapshotAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedSnapshotAssignment.add(
                        new TieringSnapshotSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                snapshotId,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));
            assertTieringSplitsMatch(actualAssignment, expectedSnapshotAssignment);

            // Lease should have been acquired for this table's snapshot buckets after the
            // snapshot splits are generated and assigned.
            assertThat(enumerator.getLeasedBucketsByTable()).containsOnlyKeys(tableId);
            assertThat(enumerator.getLeasedBucketsByTable().get(tableId))
                    .hasSize(DEFAULT_BUCKET_NUM);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> initialBucketOffsets = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                initialBucketOffsets.put(tableBucket, EARLIEST_OFFSET);
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 1, bucketOffsetOfInitialWrite))
                    .get();

            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            // Once the table is finished, the lease held for its buckets should be released.
            assertThat(enumerator.getLeasedBucketsByTable()).doesNotContainKey(tableId);

            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 10, 20);
            triggerAndWaitSnapshot(tableId);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < 3; subtaskId++) {
                String hostName = "localhost-" + subtaskId;
                enumerator.handleSplitRequest(subtaskId, hostName);
            }

            // three log splits will be ready soon
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        logSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits,
                                1));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testLogTableSplits() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        // test get log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // write one row to one bucket, keep the other buckets empty
            Map<Integer, Long> bucketOffsetOfFirstWrite =
                    appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 1);

            // only non-empty buckets should generate splits
            waitUntilTieringTableSplitAssignmentReady(context, 1, 200L);
            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (int bucketId : bucketOffsetOfFirstWrite.keySet()) {
                expectedAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, bucketId),
                                null,
                                EARLIEST_OFFSET,
                                bucketOffsetOfFirstWrite.get(bucketId),
                                bucketOffsetOfFirstWrite.size()));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Integer, Long> bucketOffsetOfInitialWrite = new HashMap<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                bucketOffsetOfInitialWrite.put(
                        tableBucket, bucketOffsetOfFirstWrite.getOrDefault(tableBucket, 0L));
            }
            // commit and notify this table tiering task finished
            coordinatorGateway
                    .commitLakeTableSnapshot(
                            genCommitLakeTableSnapshotRequest(
                                    tableId, null, 0, bucketOffsetOfInitialWrite))
                    .get();
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            // write rows to every bucket
            Map<Integer, Long> bucketOffsetOfSecondWrite =
                    appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 1, 10);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);

            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                expectedLogAssignment.add(
                        logSplit(
                                tablePath,
                                new TableBucket(tableId, tableBucket),
                                null,
                                bucketOffsetOfInitialWrite.get(tableBucket),
                                bucketOffsetOfInitialWrite.get(tableBucket)
                                        + bucketOffsetOfSecondWrite.get(tableBucket),
                                expectNumberOfSplits,
                                0));
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualLogAssignment::addAll));
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testTableIsReportedWithEpochOfCoordinatorThatAssignedIt() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-coordinator-epoch");
        createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int coordinatorEpoch =
                coordinatorGateway
                        .lakeTieringHeartbeat(new LakeTieringHeartbeatRequest())
                        .get()
                        .getCoordinatorEpoch();

        // once bumped, heartbeat responses look like they come from a new coordinator leader
        AtomicInteger epochBump = new AtomicInteger(0);
        Map<Long, Integer> coordinatorEpochOfFinishedTables = new ConcurrentHashMap<>();
        CoordinatorGateway gateway =
                (CoordinatorGateway)
                        Proxy.newProxyInstance(
                                CoordinatorGateway.class.getClassLoader(),
                                new Class<?>[] {CoordinatorGateway.class},
                                (proxy, method, args) -> {
                                    Object result = method.invoke(coordinatorGateway, args);
                                    if (!method.getName().equals("lakeTieringHeartbeat")) {
                                        return result;
                                    }
                                    ((LakeTieringHeartbeatRequest) args[0])
                                            .getFinishedTablesList()
                                            .forEach(
                                                    finishedTable ->
                                                            coordinatorEpochOfFinishedTables.put(
                                                                    finishedTable.getTableId(),
                                                                    finishedTable
                                                                            .getCoordinatorEpoch()));
                                    return ((CompletableFuture<?>) result)
                                            .thenApply(
                                                    response -> {
                                                        LakeTieringHeartbeatResponse heartbeat =
                                                                (LakeTieringHeartbeatResponse)
                                                                        response;
                                                        return heartbeat.setCoordinatorEpoch(
                                                                heartbeat.getCoordinatorEpoch()
                                                                        + epochBump.get());
                                                    });
                                });

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(1)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start(gateway, admin, new TieringSplitGenerator(admin));
            appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 1);
            registerReaderAndHandleSplitRequests(context, enumerator, 1, 0);

            // assigned by the old coordinator, so still reported with the old epoch
            waitUntilTieringTableSplitAssignmentReady(context, 1, 200L);
            long oldCoordinatorTableId = lastAssignedTableId(context);
            epochBump.set(1);
            finishTableAndWaitUntilReported(
                    context, enumerator, oldCoordinatorTableId, coordinatorEpochOfFinishedTables);
            assertThat(coordinatorEpochOfFinishedTables)
                    .containsEntry(oldCoordinatorTableId, coordinatorEpoch);

            // assigned by the new coordinator, so reported with the new epoch
            coordinatorEpochOfFinishedTables.clear();
            appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 1);
            enumerator.handleSplitRequest(0, "localhost-0");
            waitUntilTieringTableSplitAssignmentReady(context, 2, 200L);
            long newCoordinatorTableId = lastAssignedTableId(context);
            finishTableAndWaitUntilReported(
                    context, enumerator, newCoordinatorTableId, coordinatorEpochOfFinishedTables);
            assertThat(coordinatorEpochOfFinishedTables)
                    .containsEntry(newCoordinatorTableId, coordinatorEpoch + 1);
        }
    }

    // the shared cluster may assign a table of another test, so use the one actually assigned
    private static long lastAssignedTableId(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context) {
        List<SplitsAssignment<FlinkTieringSplit>> assignments =
                context.getSplitsAssignmentSequence();
        return assignments.get(assignments.size() - 1).assignment().values().stream()
                .flatMap(List::stream)
                .findFirst()
                .get()
                .unwrap()
                .getTableBucket()
                .getTableId();
    }

    private static void finishTableAndWaitUntilReported(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            TieringSourceEnumerator enumerator,
            long tableId,
            Map<Long, Integer> coordinatorEpochOfFinishedTables) {
        enumerator.handleSourceEvent(0, new FinishedTieringEvent(tableId));
        retry(
                Duration.ofMinutes(1),
                () -> {
                    context.runPeriodicCallable(0);
                    assertThat(coordinatorEpochOfFinishedTables).containsKey(tableId);
                });
    }

    @Test
    void testPartitionedPrimaryKeyTable() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-test-partitioned-pk-table");
        long tableId =
                createPartitionedTable(tablePath, DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR);
        Map<String, Long> partitionNameByIds =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(
                        tablePath, TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue());

        int numSubtasks = 6;
        int expectNumberOfSplits = 6;
        Configuration tieringConfig = new Configuration();
        LakeTieringFactory<?, ?> factory = mock(LakeTieringFactory.class);
        when(factory.supportsPartitionMarkDone()).thenReturn(true);
        // test get snapshot split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(numSubtasks);
                TieringSourceEnumerator enumerator =
                        new TieringSourceEnumerator(
                                flussConf, tieringConfig, context, factory, 500)) {
            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            // try to assign splits
            context.runPeriodicCallable(0);

            List<FlinkTieringSplit> actualSnapshotAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualSnapshotAssignment::addAll);
            }

            // no snapshot split should be assigned for empty buckets
            assertThat(actualSnapshotAssignment).isEmpty();

            tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, true);
            enumerator.generateAndAssignSplits(Tuple3.of(tableId, 1L, tablePath), null);
            List<FlinkTieringSplit> maintenanceSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(maintenanceSplits::addAll));
            assertThat(maintenanceSplits)
                    .singleElement()
                    .satisfies(
                            split -> {
                                assertThat(split.unwrap().getTableBucket().getTableId())
                                        .isEqualTo(tableId);
                                assertThat(split.unwrap().shouldSkipCurrentRound()).isTrue();
                            });
            assertValidTieringRound(maintenanceSplits);
            verify(factory).supportsPartitionMarkDone();
            verifyNoMoreInteractions(factory);
            tieringConfig.set(ConfigOptions.LAKE_TIERING_PARTITION_MARK_DONE_ENABLED, false);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            long snapshotId = 1;
            final Map<Long, Map<Integer, Long>> bucketOffsetOfInitialWrite = new HashMap<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                Map<Integer, Long> partitionBucketOffsetOfEarliest = new HashMap<>();
                Map<Integer, Long> partitionBucketOffsetOfInitialWrite = new HashMap<>();
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    partitionBucketOffsetOfEarliest.put(tableBucket, EARLIEST_OFFSET);
                    partitionBucketOffsetOfInitialWrite.put(tableBucket, 0L);
                }
                bucketOffsetOfInitialWrite.put(
                        partitionNameById.getValue(), partitionBucketOffsetOfInitialWrite);
                // commit lake table partition
                coordinatorGateway
                        .commitLakeTableSnapshot(
                                genCommitLakeTableSnapshotRequest(
                                        tableId,
                                        partitionNameById.getValue(),
                                        snapshotId++,
                                        bucketOffsetOfInitialWrite.get(
                                                partitionNameById.getValue())))
                        .get();
            }
            // notify this table tiering task finished
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Long, Map<Integer, Long>> bucketOffsetOfSecondWrite =
                    upsertRowForPartitionedTable(
                            tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, partitionNameByIds, 10, 20);
            triggerAndWaitUntilPartitionTableSnapshot(tableId, partitionNameByIds);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(
                    context, DEFAULT_BUCKET_NUM * partitionNameByIds.size(), 500L);
            long baseLakeSnapshotId = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    long partitionId = partitionNameById.getValue();
                    expectedLogAssignment.add(
                            logSplit(
                                    tablePath,
                                    new TableBucket(tableId, partitionId, tableBucket),
                                    partitionNameById.getKey(),
                                    bucketOffsetOfInitialWrite.get(partitionId).get(tableBucket),
                                    bucketOffsetOfInitialWrite.get(partitionId).get(tableBucket)
                                            + bucketOffsetOfSecondWrite
                                                    .get(partitionId)
                                                    .get(tableBucket),
                                    expectNumberOfSplits,
                                    baseLakeSnapshotId));
                }
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualLogAssignment::addAll);
            }
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testPartitionedLogTableSplits() throws Throwable {
        TablePath tablePath =
                tableNames.tablePath(DEFAULT_DB, "tiering-test-partitioned-log-table");
        long tableId =
                createPartitionedTable(tablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        Map<String, Long> partitionNameByIds =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(
                        tablePath, TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue());

        int numSubtasks = 6;
        int expectNumberOfSplits = 6;
        // test get log split assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);

            Map<Long, Map<Integer, Long>> bucketOffsetOfFirstWrite =
                    appendRowForPartitionedTable(
                            tablePath,
                            DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR,
                            partitionNameByIds,
                            0,
                            1);

            waitUntilTieringTableSplitAssignmentReady(context, partitionNameByIds.size(), 3000L);

            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                long partitionId = partitionNameById.getValue();
                for (int tableBucket : bucketOffsetOfFirstWrite.get(partitionId).keySet()) {
                    expectedAssignment.add(
                            new TieringLogSplit(
                                    tablePath,
                                    new TableBucket(tableId, partitionId, tableBucket),
                                    partitionNameById.getKey(),
                                    EARLIEST_OFFSET,
                                    bucketOffsetOfFirstWrite.get(partitionId).get(tableBucket),
                                    bucketOffsetOfFirstWrite.size()));
                }
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualAssignment::addAll);
            }
            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock finished tiered this round, check second round
            context.getSplitsAssignmentSequence().clear();
            final Map<Long, Map<Integer, Long>> bucketOffsetOfInitialWrite = new HashMap<>();
            long snapshot = 1;
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                long partitionId = partitionNameById.getValue();
                Map<Integer, Long> partitionBucketOffsetOfInitialWrite = new HashMap<>();
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    partitionBucketOffsetOfInitialWrite.put(
                            tableBucket,
                            bucketOffsetOfFirstWrite
                                    .getOrDefault(partitionId, Collections.emptyMap())
                                    .getOrDefault(tableBucket, 0L));
                }
                bucketOffsetOfInitialWrite.put(partitionId, partitionBucketOffsetOfInitialWrite);
                // commit lake table partition
                coordinatorGateway
                        .commitLakeTableSnapshot(
                                genCommitLakeTableSnapshotRequest(
                                        tableId,
                                        partitionId,
                                        snapshot++,
                                        bucketOffsetOfInitialWrite.get(partitionId)))
                        .get();
            }
            // notify this table tiering task finished
            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));

            Map<Long, Map<Integer, Long>> bucketOffsetOfSecondWrite =
                    appendRowForPartitionedTable(
                            tablePath,
                            DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR,
                            partitionNameByIds,
                            1,
                            10);

            // request tiering table splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }

            waitUntilTieringTableSplitAssignmentReady(
                    context, DEFAULT_BUCKET_NUM * partitionNameByIds.size(), 500L);
            long baseLakeSnapshotId = admin.getLatestLakeSnapshot(tablePath).get().getSnapshotId();
            List<TieringSplit> expectedLogAssignment = new ArrayList<>();
            for (Map.Entry<String, Long> partitionNameById : partitionNameByIds.entrySet()) {
                for (int tableBucket = 0; tableBucket < DEFAULT_BUCKET_NUM; tableBucket++) {
                    long partionId = partitionNameById.getValue();
                    expectedLogAssignment.add(
                            logSplit(
                                    tablePath,
                                    new TableBucket(tableId, partionId, tableBucket),
                                    partitionNameById.getKey(),
                                    bucketOffsetOfInitialWrite.get(partionId).get(tableBucket),
                                    bucketOffsetOfInitialWrite.get(partionId).get(tableBucket)
                                            + bucketOffsetOfSecondWrite
                                                    .get(partionId)
                                                    .get(tableBucket),
                                    expectNumberOfSplits,
                                    baseLakeSnapshotId));
                }
            }
            List<FlinkTieringSplit> actualLogAssignment = new ArrayList<>();
            for (SplitsAssignment<FlinkTieringSplit> splitsAssignment :
                    context.getSplitsAssignmentSequence()) {
                splitsAssignment.assignment().values().forEach(actualLogAssignment::addAll);
            }
            assertTieringSplitsMatch(actualLogAssignment, expectedLogAssignment);
        }
    }

    @Test
    void testHandleFailedTieringTableEvent() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-fail-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 4;
        int expectNumberOfSplits = 3;
        Map<Integer, Long> bucketOffsetOfWrite =
                appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);
        // test get log split and the assignment
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register all readers
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 200);

            List<TieringSplit> expectedAssignment = new ArrayList<>();
            for (int bucketId = 0; bucketId < DEFAULT_BUCKET_NUM; bucketId++) {
                expectedAssignment.add(
                        new TieringLogSplit(
                                tablePath,
                                new TableBucket(tableId, bucketId),
                                null,
                                EARLIEST_OFFSET,
                                bucketOffsetOfWrite.get(bucketId),
                                expectNumberOfSplits));
            }
            List<FlinkTieringSplit> actualAssignment = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment::addAll));

            assertTieringSplitsMatch(actualAssignment, expectedAssignment);

            // mock tiering fail by send tiering fail event
            context.getSplitsAssignmentSequence().clear();
            enumerator.handleSourceEvent(1, new FailedTieringEvent(tableId, "test_reason"));

            // request tiering table splits, should get splits
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
            }
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 500L);
            List<FlinkTieringSplit> actualAssignment1 = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(actualAssignment1::addAll));
            assertTieringSplitsMatch(actualAssignment1, expectedAssignment);
        }
    }

    @Test
    void testHandleReaderFailOver() throws Throwable {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder(DEFAULT_LOG_TABLE_DESCRIPTOR)
                        .distributedBy(4, "id")
                        .build();
        TablePath tablePath1 = tableNames.tablePath(DEFAULT_DB, "tiering-failover-test-log-table1");
        createTable(tablePath1, tableDescriptor);
        appendRow(tablePath1, tableDescriptor, 0, 10);

        TablePath tablePath2 = tableNames.tablePath(DEFAULT_DB, "tiering-failover-test-log-table2");
        createTable(tablePath2, tableDescriptor);
        appendRow(tablePath2, tableDescriptor, 0, 10);

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(3)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // register readers and handle split requests for attempt 0
            registerReaderAndHandleSplitRequests(context, enumerator, 3, 0);

            // Assign three of the four splits, leaving one pending when failover starts.
            verifyTieringSplitAssignment(context, 3, tablePath1);
            assertThat(context.getSplitsAssignmentSequence())
                    .flatExtracting(assignment -> assignment.assignment().values())
                    .flatExtracting(splits -> splits)
                    .extracting(split -> split.unwrap().getNumberOfSplits())
                    .containsOnly(4);

            // clean assignment
            context.getSplitsAssignmentSequence().clear();

            // readers failover: Enumerator marks tablePath1 as failed and clears its splits
            // register readers and handle split requests (attempt 1)
            registerReaderAndHandleSplitRequests(context, enumerator, 3, 1);

            // Only tablePath2 splits are assigned; the pending tablePath1 split was cleared.
            verifyTieringSplitAssignment(context, 3, tablePath2);

            // clean assignment
            context.getSplitsAssignmentSequence().clear();

            // readers failover again: Enumerator marks tablePath2 as failed and clears its splits
            // register readers and process split requests for attempt 2
            registerReaderAndHandleSplitRequests(context, enumerator, 2, 2);

            // now, should get no tiering split, since all pending split for tablePath1 and
            // tablePath2 is clear and there still one sub-task is not registered
            verifyTieringSplitAssignment(context, 0, tablePath2);

            // Once reader 2 restarts, failover completes and tablePath1 splits can be assigned.
            registerSingleReaderAndHandleSplitRequests(context, enumerator, 2, 2);
            verifyTieringSplitAssignment(context, 3, tablePath1);
        }
    }

    private static CommitLakeTableSnapshotRequest genCommitLakeTableSnapshotRequest(
            long tableId,
            @Nullable Long partitionId,
            long snapshotId,
            Map<Integer, Long> bucketLogEndOffsets) {
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();
        PbLakeTableSnapshotInfo reqForTable = commitLakeTableSnapshotRequest.addTablesReq();
        reqForTable.setTableId(tableId);
        reqForTable.setSnapshotId(snapshotId);
        for (Map.Entry<Integer, Long> bucketLogEndOffset : bucketLogEndOffsets.entrySet()) {
            int bucketId = bucketLogEndOffset.getKey();
            TableBucket tb = new TableBucket(tableId, partitionId, bucketId);
            PbLakeTableOffsetForBucket lakeTableOffsetForBucket = reqForTable.addBucketsReq();
            if (tb.getPartitionId() != null) {
                lakeTableOffsetForBucket.setPartitionId(tb.getPartitionId());
            }
            lakeTableOffsetForBucket.setBucketId(tb.getBucket());
            lakeTableOffsetForBucket.setLogEndOffset(bucketLogEndOffset.getValue());
        }
        return commitLakeTableSnapshotRequest;
    }

    // --------------------- Test Utils ---------------------

    private static TieringLogSplit logSplit(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            long startingOffset,
            long stoppingOffset,
            int numberOfSplits,
            long baseLakeSnapshotId) {
        return new TieringLogSplit(
                tablePath,
                tableBucket,
                partitionName,
                startingOffset,
                stoppingOffset,
                numberOfSplits,
                false,
                TieringSplit.UNKNOWN_SPLIT_INDEX,
                TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP,
                baseLakeSnapshotId);
    }

    /**
     * Asserts that the actual assigned splits match the expected ones. {@code splitIndex} and
     * {@code tieringRoundTimestamp} are assigned at split-generation time and unknown to the
     * expected splits constructed in tests, so they are validated as round metadata via {@link
     * #assertValidTieringRound} and then normalized away before comparing the remaining fields with
     * the regular {@code equals}.
     */
    private static void assertTieringSplitsMatch(
            List<FlinkTieringSplit> actualSplits, List<TieringSplit> expectedSplits) {
        assertValidTieringRound(actualSplits);
        List<TieringSplit> normalizedActualSplits =
                actualSplits.stream()
                        .map(
                                flinkSplit -> {
                                    TieringSplit split = flinkSplit.unwrap();
                                    return split.copy(
                                            split.getNumberOfSplits(),
                                            TieringSplit.UNKNOWN_SPLIT_INDEX,
                                            TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP);
                                })
                        .collect(Collectors.toList());
        assertThat(normalizedActualSplits).containsExactlyInAnyOrderElementsOf(expectedSplits);
    }

    /**
     * Validates the per-round metadata of the assigned splits: the split indexes cover {@code
     * 0..size-1} with exactly one first split, every split reports the round size as its number of
     * splits, and all splits share the same positive tiering round timestamp.
     */
    private static void assertValidTieringRound(List<FlinkTieringSplit> tieringSplits) {
        assertThat(tieringSplits).isNotEmpty();
        assertThat(tieringSplits).filteredOn(split -> split.unwrap().isFirstSplit()).hasSize(1);
        assertThat(tieringSplits)
                .extracting(split -> split.unwrap().getSplitIndex())
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, tieringSplits.size())
                                .boxed()
                                .collect(Collectors.toList()));
        long tieringRoundTimestamp = tieringSplits.get(0).unwrap().getTieringRoundTimestamp();
        assertThat(tieringRoundTimestamp).isPositive();
        assertThat(tieringSplits)
                .allSatisfy(
                        split -> {
                            assertThat(split.unwrap().getNumberOfSplits())
                                    .isEqualTo(tieringSplits.size());
                            assertThat(split.unwrap().getTieringRoundTimestamp())
                                    .isEqualTo(tieringRoundTimestamp);
                        });
    }

    private void registerReaderAndHandleSplitRequests(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            TieringSourceEnumerator enumerator,
            int numSubtasks,
            int attemptNumber) {
        for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
            registerSingleReaderAndHandleSplitRequests(
                    context, enumerator, subtaskId, attemptNumber);
        }
    }

    private void registerSingleReaderAndHandleSplitRequests(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            TieringSourceEnumerator enumerator,
            int subtaskId,
            int attemptNumber) {
        context.registerSourceReader(subtaskId, attemptNumber, "localhost-" + subtaskId);
        enumerator.addReader(subtaskId);
        enumerator.handleSplitRequest(subtaskId, "localhost-" + subtaskId);
    }

    private void waitUntilTieringTableSplitAssignmentReady(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            int expectedSplitsNum,
            long sleepMs)
            throws Throwable {
        while (context.getSplitsAssignmentSequence().size() < expectedSplitsNum) {
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            } else {
                context.runNextOneTimeCallable();
            }
            Thread.sleep(sleepMs);
        }
    }

    private void verifyTieringSplitAssignment(
            FlussMockSplitEnumeratorContext<FlinkTieringSplit> context,
            int expectedSplitSize,
            TablePath expectedTablePath)
            throws Throwable {
        waitUntilTieringTableSplitAssignmentReady(context, expectedSplitSize, 200);
        List<SplitsAssignment<FlinkTieringSplit>> actualAssignment =
                context.getSplitsAssignmentSequence();

        List<FlinkTieringSplit> allTieringSplits =
                actualAssignment.stream()
                        .flatMap(assignments -> assignments.assignment().values().stream())
                        .flatMap(List::stream)
                        .collect(Collectors.toList());
        assertThat(allTieringSplits).hasSize(expectedSplitSize);
        assertThat(allTieringSplits)
                .allMatch(
                        tieringSplit ->
                                tieringSplit.unwrap().getTablePath().equals(expectedTablePath));
    }

    private TieringSourceEnumerator createTieringSourceEnumerator(
            Configuration flussConf, MockSplitEnumeratorContext<FlinkTieringSplit> context) {
        return createTieringSourceEnumerator(flussConf, context, new TestingLakeTieringFactory());
    }

    private TieringSourceEnumerator createTieringSourceEnumerator(
            Configuration flussConf,
            MockSplitEnumeratorContext<FlinkTieringSplit> context,
            LakeTieringFactory<?, ?> lakeTieringFactory) {
        return new TieringSourceEnumerator(flussConf, context, lakeTieringFactory, 500);
    }

    @Test
    void testTableValidationFailureDoesNotAssignSplits() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "tiering-validation-failure");
        createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        AtomicReference<TableInfo> validatedTable = new AtomicReference<>();
        TestingLakeTieringFactory lakeTieringFactory =
                new TestingLakeTieringFactory() {
                    @Override
                    public void validateTable(TableInfo tableInfo) throws IOException {
                        validatedTable.set(tableInfo);
                        throw new IOException("expected validation failure");
                    }
                };

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(1);
                TieringSourceEnumerator enumerator =
                        createTieringSourceEnumerator(flussConf, context, lakeTieringFactory)) {
            enumerator.start();
            context.registerSourceReader(0, 0, "localhost-0");
            enumerator.addReader(0);

            // createTable returns before the coordinator moves the table to Pending
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        context.runPeriodicCallable(0);
                        assertThat(validatedTable.get()).isNotNull();
                    });
            assertThat(validatedTable.get().getTablePath()).isEqualTo(tablePath);
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
        }
    }

    @Test
    void testNetworkErrorInHeartbeatTriggersFailover() throws Exception {
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(1)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            FlinkRuntimeException networkError =
                    new FlinkRuntimeException(
                            "Failed to wait heartbeat response due to ",
                            new NetworkException("coordinator disconnected"));
            assertThatThrownBy(() -> enumerator.generateAndAssignSplits(null, networkError))
                    .isSameAs(networkError);
        }
    }

    @Test
    void testTableReachMaxTieringDuration() throws Throwable {
        TablePath tablePath =
                tableNames.tablePath(DEFAULT_DB, "tiering-max-duration-test-log-table");
        long tableId = createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 2;

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                        new FlussMockSplitEnumeratorContext<>(numSubtasks);
                TieringSourceEnumerator enumerator =
                        createTieringSourceEnumerator(flussConf, context)) {
            enumerator.start();

            // Register all readers
            for (int subtaskId = 0; subtaskId < numSubtasks; subtaskId++) {
                context.registerSourceReader(subtaskId, subtaskId, "localhost-" + subtaskId);
            }

            appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);

            for (int subTask = 0; subTask < numSubtasks; subTask++) {
                enumerator.handleSplitRequest(subTask, "localhost-" + subTask);
            }

            // Wait for initial assignment
            waitUntilTieringTableSplitAssignmentReady(context, 2, 200L);

            retry(
                    Duration.ofSeconds(5),
                    () -> {
                        // Verify that TieringReachMaxDurationEvent was sent to all readers
                        // Use reflection to access events sent to readers
                        Map<Integer, List<SourceEvent>> eventsToReaders =
                                context.getSentSourceEvent();
                        assertThat(eventsToReaders).hasSize(numSubtasks);
                        for (Map.Entry<Integer, List<SourceEvent>> entry :
                                eventsToReaders.entrySet()) {
                            assertThat(entry.getValue())
                                    .containsExactly(new TieringReachMaxDurationEvent(tableId));
                        }
                    });

            // clear split assignment
            context.getSplitsAssignmentSequence().clear();

            // request a split again
            enumerator.handleSplitRequest(0, "localhost-0");

            // the split should be marked as skipCurrentRound
            waitUntilTieringTableSplitAssignmentReady(context, 1, 100L);

            List<FlinkTieringSplit> assignedSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(assignedSplits::addAll));
            assertThat(assignedSplits).hasSize(1);
            assertThat(assignedSplits.get(0).unwrap().shouldSkipCurrentRound()).isTrue();

            // alter table freshness to 10 min to make sure we won't assign in
            // normal finish
            conn.getAdmin()
                    .alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.set(
                                            ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(), "10min")),
                            false)
                    .get();

            // Mock tiering finished
            // This simulates the reader finishing tiering after reaching max duration
            enumerator.handleSourceEvent(0, new FinishedTieringEvent(tableId));

            // Clear split assignment to prepare for next round
            context.getSplitsAssignmentSequence().clear();

            // Run periodic callable to trigger heartbeat, which will report force finish to
            // coordinator
            // The coordinator will move the table from Tiered to Pending state
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            }

            // Request table again - since the table was force finished, it should be immediately
            // available in Pending state
            for (int subTask = 0; subTask < numSubtasks; subTask++) {
                enumerator.handleSplitRequest(subTask, "localhost-" + subTask);
            }

            // Run periodic callable again to request table from coordinator
            if (!context.getPeriodicCallables().isEmpty()) {
                context.runPeriodicCallable(0);
            }

            // The table should be immediately requested again (epoch should be 2)
            // Wait for the table to be assigned again
            waitUntilTieringTableSplitAssignmentReady(context, 2, 500L);

            List<FlinkTieringSplit> reassignedSplits = new ArrayList<>();
            context.getSplitsAssignmentSequence()
                    .forEach(a -> a.assignment().values().forEach(reassignedSplits::addAll));
            assertThat(reassignedSplits).hasSize(2);
            // Verify that the table is requested again with a new epoch (epoch 2)
            assertThat(reassignedSplits)
                    .allMatch(
                            split ->
                                    split.unwrap().getTableBucket().getTableId() == tableId
                                            && !split.unwrap().shouldSkipCurrentRound());
        }
    }

    @Test
    void testLeaseReleasedOnFailedTieringEvent() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-lease-fail-test");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;

        upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        triggerAndWaitSnapshot(tableId);

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();

            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            assertThat(enumerator.getLeasedBucketsByTable()).containsOnlyKeys(tableId);

            enumerator.handleSourceEvent(1, new FailedTieringEvent(tableId, "test failure"));

            assertThat(enumerator.getLeasedBucketsByTable()).doesNotContainKey(tableId);
        }
    }

    @Test
    void testLeaseReleasedOnReaderFailover() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-lease-failover-test");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;

        upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        triggerAndWaitSnapshot(tableId);

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();

            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            assertThat(enumerator.getLeasedBucketsByTable()).containsOnlyKeys(tableId);

            context.getSplitsAssignmentSequence().clear();
            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 1);

            assertThat(enumerator.getLeasedBucketsByTable()).doesNotContainKey(tableId);
        }
    }

    @Test
    void testLogOnlyTableDoesNotAcquireLease() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-lease-log-only-test");
        createTable(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        int numSubtasks = 3;

        appendRow(tablePath, DEFAULT_LOG_TABLE_DESCRIPTOR, 0, 10);

        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();

            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            assertThat(enumerator.getLeasedBucketsByTable()).isEmpty();
        }
    }

    @Test
    void testTransientReleaseFailureKeepsBucketsForRetry() throws Exception {
        assertReleaseFailureTracking(new RuntimeException("transient release failure"), true);
    }

    @Test
    void testUnsupportedReleaseDropsTrackedBuckets() throws Exception {
        assertReleaseFailureTracking(
                new UnsupportedVersionException("server has no kv snapshot lease API"), false);
    }

    @Test
    void testFailedReleaseRetriedOnNextHeartbeat() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-lease-retry-heartbeat-test");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;

        upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        triggerAndWaitSnapshot(tableId);

        AtomicBoolean failRelease = new AtomicBoolean(true);
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();

            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            assertThat(enumerator.getLeasedBucketsByTable()).containsOnlyKeys(tableId);
            setFlussAdmin(enumerator, wrapAdmin(getFlussAdmin(enumerator), failRelease, null));

            enumerator.handleSourceEvent(1, new FinishedTieringEvent(tableId));
            // The finish path and the heartbeat it triggers both see the injected failure, so
            // the buckets stay tracked for a later retry.
            assertThat(enumerator.getLeasedBucketsByTable()).containsKey(tableId);

            failRelease.set(false);
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        context.runPeriodicCallable(0);
                        assertThat(enumerator.getLeasedBucketsByTable()).doesNotContainKey(tableId);
                    });
        }
    }

    @Test
    void testCloseDropsKvSnapshotLease() throws Throwable {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "tiering-lease-close-drop-test");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;

        upsertRow(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR, 0, 10);
        triggerAndWaitSnapshot(tableId);

        AtomicBoolean dropped = new AtomicBoolean(false);
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(numSubtasks)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            enumerator.start();

            registerReaderAndHandleSplitRequests(context, enumerator, numSubtasks, 0);
            waitUntilTieringTableSplitAssignmentReady(context, DEFAULT_BUCKET_NUM, 1000L);

            assertThat(enumerator.getLeasedBucketsByTable()).containsOnlyKeys(tableId);
            setFlussAdmin(enumerator, wrapAdmin(getFlussAdmin(enumerator), null, dropped));

            enumerator.close();

            assertThat(dropped).isTrue();
            assertThat(enumerator.getLeasedBucketsByTable()).isEmpty();
        }
    }

    private void assertReleaseFailureTracking(Exception releaseFailure, boolean keepTracked)
            throws Exception {
        long tableId = 42L;
        TableBucket bucket = new TableBucket(tableId, 0);
        try (FlussMockSplitEnumeratorContext<FlinkTieringSplit> context =
                new FlussMockSplitEnumeratorContext<>(1)) {
            TieringSourceEnumerator enumerator = createTieringSourceEnumerator(flussConf, context);
            setFlussAdmin(enumerator, new ReleaseFailingAdmin(releaseFailure));
            enumerator
                    .getLeasedBucketsByTable()
                    .computeIfAbsent(tableId, id -> new HashSet<>())
                    .add(bucket);

            enumerator.handleSourceEvent(0, new FailedTieringEvent(tableId, "reader failed"));

            if (keepTracked) {
                assertThat(enumerator.getLeasedBucketsByTable().get(tableId)).contains(bucket);
            } else {
                assertThat(enumerator.getLeasedBucketsByTable()).doesNotContainKey(tableId);
            }
        }
    }

    private static void setFlussAdmin(TieringSourceEnumerator enumerator, Admin admin)
            throws Exception {
        Field adminField = TieringSourceEnumerator.class.getDeclaredField("flussAdmin");
        adminField.setAccessible(true);
        adminField.set(enumerator, admin);
    }

    private static Admin getFlussAdmin(TieringSourceEnumerator enumerator) throws Exception {
        Field adminField = TieringSourceEnumerator.class.getDeclaredField("flussAdmin");
        adminField.setAccessible(true);
        return (Admin) adminField.get(enumerator);
    }

    /**
     * Delegates to {@code delegate}, optionally failing {@code releaseSnapshots} while {@code
     * failRelease} is true and recording {@code dropLease}.
     */
    private static Admin wrapAdmin(
            Admin delegate, @Nullable AtomicBoolean failRelease, @Nullable AtomicBoolean dropped) {
        return (Admin)
                Proxy.newProxyInstance(
                        Admin.class.getClassLoader(),
                        new Class<?>[] {Admin.class},
                        (proxy, method, args) -> {
                            Object result = method.invoke(delegate, args);
                            if (!method.getName().equals("createKvSnapshotLease")) {
                                return result;
                            }
                            KvSnapshotLease lease = (KvSnapshotLease) result;
                            return new KvSnapshotLease() {
                                @Override
                                public String leaseId() {
                                    return lease.leaseId();
                                }

                                @Override
                                public long leaseDurationMs() {
                                    return lease.leaseDurationMs();
                                }

                                @Override
                                public CompletableFuture<AcquireKvSnapshotLeaseResult>
                                        acquireSnapshots(Map<TableBucket, Long> snapshotIds) {
                                    return lease.acquireSnapshots(snapshotIds);
                                }

                                @Override
                                public CompletableFuture<Void> renew() {
                                    return lease.renew();
                                }

                                @Override
                                public CompletableFuture<Void> releaseSnapshots(
                                        Set<TableBucket> bucketsToRelease) {
                                    if (failRelease != null && failRelease.get()) {
                                        return failedFuture(
                                                new RuntimeException("transient release failure"));
                                    }
                                    return lease.releaseSnapshots(bucketsToRelease);
                                }

                                @Override
                                public CompletableFuture<Void> dropLease() {
                                    if (dropped != null) {
                                        dropped.set(true);
                                    }
                                    return lease.dropLease();
                                }
                            };
                        });
    }

    /** Admin whose snapshot release fails with a caller-supplied exception. */
    private static final class ReleaseFailingAdmin extends TestAdminAdapter {
        private final Exception cause;

        private ReleaseFailingAdmin(Exception cause) {
            this.cause = cause;
        }

        @Override
        public KvSnapshotLease createKvSnapshotLease(String leaseId, long leaseDurationMs) {
            return new ReleaseFailingLease(leaseId, leaseDurationMs, cause);
        }
    }

    private static final class ReleaseFailingLease implements KvSnapshotLease {
        private final String leaseId;
        private final long leaseDurationMs;
        private final Exception cause;

        private ReleaseFailingLease(String leaseId, long leaseDurationMs, Exception cause) {
            this.leaseId = leaseId;
            this.leaseDurationMs = leaseDurationMs;
            this.cause = cause;
        }

        @Override
        public String leaseId() {
            return leaseId;
        }

        @Override
        public long leaseDurationMs() {
            return leaseDurationMs;
        }

        @Override
        public CompletableFuture<AcquireKvSnapshotLeaseResult> acquireSnapshots(
                Map<TableBucket, Long> snapshotIds) {
            return failedFuture(cause);
        }

        @Override
        public CompletableFuture<Void> renew() {
            return failedFuture(cause);
        }

        @Override
        public CompletableFuture<Void> releaseSnapshots(Set<TableBucket> bucketsToRelease) {
            return failedFuture(cause);
        }

        @Override
        public CompletableFuture<Void> dropLease() {
            return failedFuture(cause);
        }
    }

    private static <T> CompletableFuture<T> failedFuture(Exception cause) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(cause);
        return future;
    }
}
