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

package org.apache.fluss.flink.source.enumerator;

import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.initializer.NoStoppingOffsetsInitializer;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLakeSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareSplit;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.tiering.TieringSnapshotSplit;
import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.client.tiering.TieringSplitGenerator;
import org.apache.fluss.client.write.HashBucketAssigner;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.KvBatchStrategy;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.lake.split.DeletionVectorAwareSourceSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.lake.split.LakeSnapshotSplit;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.source.FlinkSource;
import org.apache.fluss.flink.source.deserializer.RowDataDeserializationSchema;
import org.apache.fluss.flink.source.event.PartitionBucketsUnsubscribedEvent;
import org.apache.fluss.flink.source.event.PartitionsRemovedEvent;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.source.split.HybridSnapshotLogSplit;
import org.apache.fluss.flink.source.split.KvBatchSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.source.state.SourceEnumeratorState;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.coordinator.LakeTableHelper;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.FlinkRuntimeException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.testutils.KvTestUtils.registerRecoverySnapshot;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link FlinkSourceEnumerator}. */
class FlinkSourceEnumeratorTest extends FlinkTestBase {

    private static final int PARTITION_DISCOVERY_CALLABLE_INDEX = 0;
    private static Configuration flussConf;
    private static final long DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS = 10000L;
    private static final boolean streaming = true;

    @BeforeAll
    protected static void beforeAll() {
        FlinkTestBase.beforeAll();
        flussConf = new Configuration(clientConf);
        flussConf.setString(
                FlinkConnectorOptions.SCAN_PARTITION_DISCOVERY_INTERVAL.key(),
                Duration.ofSeconds(10).toString());
    }

    @ParameterizedTest
    @CsvSource({
        "HIGH_WATERMARK, false",
        "HIGH_WATERMARK, true",
        "SYNC_INDEX_WATERMARK, false",
        "SYNC_INDEX_WATERMARK, true"
    })
    void testSyncIndexWatermarkSnapshotDiscoveryAndRestore(ReadMode mode, boolean partitioned)
            throws Throwable {
        TableInfo info =
                TableInfo.of(
                        defaultTablePath,
                        1L,
                        1,
                        partitioned
                                ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                                : DEFAULT_PK_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        0L,
                        0L);
        FlinkSource<RowData> source =
                new FlinkSource<>(
                        new Configuration(),
                        defaultTablePath,
                        mode,
                        true,
                        partitioned,
                        info.getRowType(),
                        null,
                        null,
                        null,
                        OffsetsInitializer.full(),
                        new NoStoppingOffsetsInitializer(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        0L,
                        10,
                        new RowDataDeserializationSchema(),
                        null,
                        true,
                        null,
                        null,
                        LeaseContext.DEFAULT,
                        false);
        SourceEnumeratorState state = null;
        for (int round = 1; round <= (partitioned ? 2 : 1); round++) {
            try (MockSplitEnumeratorContext<SourceSplitBase> context =
                            new MockSplitEnumeratorContext<>(1);
                    FlinkSourceEnumerator enumerator =
                            (FlinkSourceEnumerator)
                                    (state == null
                                            ? source.createEnumerator(context)
                                            : source.restoreEnumerator(context, state))) {
                SnapshotAdmin snapshots = new SnapshotAdmin(info, mode, round);
                enumerator.start(snapshots);
                registerReader(context, enumerator, 0);
                if (partitioned) {
                    context.runNextOneTimeCallable();
                }
                context.runNextOneTimeCallable();
                TableBucket bucket =
                        new TableBucket(info.getTableId(), partitioned ? (long) round : null, 0);
                assertThat(getReadersAssignments(context).get(0))
                        .containsExactly(
                                new LogSplit(
                                        bucket,
                                        snapshots.partitionName(),
                                        mode == ReadMode.SYNC_INDEX_WATERMARK
                                                ? 0L
                                                : EARLIEST_OFFSET));
                state = enumerator.snapshotState(round);
                enumerator.notifyCheckpointComplete(round);
            }
        }
    }

    private static class SnapshotAdmin extends TestAdminAdapter {
        private final TableInfo info;
        private final ReadMode expectedMode;
        private final PartitionInfo partition;

        SnapshotAdmin(TableInfo info, ReadMode expectedMode, int round) {
            this.info = info;
            this.expectedMode = expectedMode;
            partition =
                    new PartitionInfo(
                            round,
                            ResolvedPartitionSpec.fromPartitionName(
                                    Collections.singletonList("dt"), "p" + round),
                            null,
                            1);
        }

        @Nullable
        private String partitionName() {
            return info.isPartitioned() ? partition.getPartitionName() : null;
        }

        @Override
        public CompletableFuture<TableInfo> getTableInfo(TablePath path) {
            return CompletableFuture.completedFuture(info);
        }

        @Override
        public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
                TablePath path, boolean includeSystemPartitions) {
            return CompletableFuture.completedFuture(Collections.singletonList(partition));
        }

        @Override
        public CompletableFuture<KvSnapshots> getLatestKvSnapshots(
                TablePath path, @Nullable String name, ReadMode mode) {
            assertThat(mode).isEqualTo(expectedMode);
            assertThat(name).isEqualTo(partitionName());
            return CompletableFuture.completedFuture(
                    new KvSnapshots(
                            info.getTableId(),
                            name == null ? null : partition.getPartitionId(),
                            Collections.singletonMap(0, null),
                            Collections.singletonMap(
                                    0, mode == ReadMode.SYNC_INDEX_WATERMARK ? 0L : null)));
        }
    }

    @Test
    void testPkTableNoSnapshotSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        // test get snapshot split & log split and the assignment
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();

            // register all read
            for (int i = 0; i < 3; i++) {
                registerReader(context, enumerator, i);
            }

            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // make enumerate to get splits and assign
            context.runNextOneTimeCallable();

            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            for (int i = 0; i < numSubtasks; i++) {
                // one split for one subtask
                expectedAssignment.put(i, Collections.singletonList(genLogSplit(tableId, i)));
            }

            Map<Integer, List<SourceSplitBase>> actualAssignment = getReadersAssignments(context);
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
            for (int i = 0; i < numSubtasks; i++) {
                assertThat(context.hasNoMoreSplits(i)).isTrue();
            }
        }
    }

    @Test
    void testBoundedPkTableEmitsKvBatchSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = DEFAULT_BUCKET_NUM;
        Configuration enabled = new Configuration(flussConf);
        enabled.set(ConfigOptions.CLIENT_SCANNER_KV_BATCH_STRATEGY, KvBatchStrategy.SERVER_SCAN);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            enabled,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            false, // bounded
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // Drive the bounded-mode async split generation.
            context.runNextOneTimeCallable();

            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
                KvBatchSplit split = new KvBatchSplit(new TableBucket(tableId, bucket), null);
                int owner = enumerator.getSplitOwner(split);
                expectedAssignment.computeIfAbsent(owner, k -> new ArrayList<>()).add(split);
            }
            Map<Integer, List<SourceSplitBase>> actualAssignment = getReadersAssignments(context);
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
            actualAssignment
                    .values()
                    .forEach(
                            splits -> splits.forEach(s -> assertThat(s.isKvBatchSplit()).isTrue()));
        }
    }

    @Test
    void testBoundedPkTableEmitsSnapshotSplitsByDefault() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "bounded-pk-snapshot-default");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        // Bounded snapshot splits require the latest offset from every bucket leader. Creating
        // table metadata does not wait for TabletServers to create replicas and become leaders.
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(new TableBucket(tableId, bucket));
        }
        int numSubtasks = DEFAULT_BUCKET_NUM;
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            tablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            false, // bounded
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            context.runNextOneTimeCallable();

            List<SourceSplitBase> allAssigned =
                    context.getSplitsAssignmentSequence().stream()
                            .flatMap(a -> a.assignment().values().stream())
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(allAssigned).isNotEmpty();
            allAssigned.forEach(s -> assertThat(s.isHybridSnapshotLogSplit()).isTrue());
        }
    }

    /**
     * Under {@code server-scan} and a partitioned primary-key table the enumerator must emit one
     * {@link KvBatchSplit} per (partition, bucket) pair — one for each auto-created partition and
     * each bucket within it.
     */
    @Test
    void testBoundedPartitionedPkTableEmitsKvBatchSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitionNameByIds =
                waitUntilPartitions(zooKeeperClient, defaultTablePath);

        int numSubtasks = DEFAULT_BUCKET_NUM;
        Configuration enabled = new Configuration(flussConf);
        enabled.set(ConfigOptions.CLIENT_SCANNER_KV_BATCH_STRATEGY, KvBatchStrategy.SERVER_SCAN);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            enabled,
                            true,
                            true,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            false,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            context.runNextOneTimeCallable();

            // Every split must be a KvBatchSplit.
            List<SourceSplitBase> allAssigned =
                    context.getSplitsAssignmentSequence().stream()
                            .flatMap(a -> a.assignment().values().stream())
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(allAssigned).isNotEmpty();
            allAssigned.forEach(s -> assertThat(s.isKvBatchSplit()).isTrue());

            // Expect one split per bucket per partition.
            int expectedSplitCount = partitionNameByIds.size() * DEFAULT_BUCKET_NUM;
            assertThat(allAssigned).hasSize(expectedSplitCount);

            // Each split must carry the correct partition name.
            Set<String> assignedPartitionNames =
                    allAssigned.stream()
                            .map(SourceSplitBase::getPartitionName)
                            .collect(Collectors.toSet());
            assertThat(assignedPartitionNames)
                    .containsExactlyInAnyOrderElementsOf(partitionNameByIds.values());

            // All table IDs in the splits must match the created table.
            allAssigned.forEach(
                    s -> assertThat(s.getTableBucket().getTableId()).isEqualTo(tableId));
        }
    }

    @Test
    void testSplitAssignmentBatchSize() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(1)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            2,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            registerReader(context, enumerator, 0);
            context.runNextOneTimeCallable();

            List<SplitsAssignment<SourceSplitBase>> assignments =
                    context.getSplitsAssignmentSequence();
            assertThat(assignments).hasSize(2);
            assertThat(assignments.get(0).assignment().get(0)).hasSize(2);
            assertThat(assignments.get(1).assignment().get(0)).hasSize(1);

            List<SourceSplitBase> assignedSplits = new ArrayList<>();
            assignments.forEach(
                    assignment -> assignedSplits.addAll(assignment.assignment().get(0)));
            assertThat(assignedSplits)
                    .containsExactly(
                            genLogSplit(tableId, 0),
                            genLogSplit(tableId, 1),
                            genLogSplit(tableId, 2));
        }
    }

    @Test
    void testDefaultSplitAssignmentBatchSize() throws Throwable {
        createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                true,
                                false,
                                context,
                                OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            registerReader(context, enumerator, 0);
            context.runNextOneTimeCallable();

            assertThat(context.getSplitsAssignmentSequence())
                    .hasSize(DEFAULT_BUCKET_NUM)
                    .allSatisfy(
                            assignment -> assertThat(assignment.assignment().get(0)).hasSize(1));
        }
    }

    @Test
    void testInvalidSplitAssignmentBatchSize() throws Exception {
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(1)) {
            assertThatThrownBy(
                            () ->
                                    new FlinkSourceEnumerator(
                                            defaultTablePath,
                                            flussConf,
                                            true,
                                            false,
                                            context,
                                            OffsetsInitializer.full(),
                                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                            0,
                                            streaming,
                                            null,
                                            null,
                                            LeaseContext.DEFAULT,
                                            false))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Split assignment batch size must be positive");
        }
    }

    @Test
    void testRestoreFlussOnlySourceWithLakeSourceDoesNotGenerateLakeSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitionNameByIds =
                waitUntilPartitions(zooKeeperClient, defaultTablePath);
        Long partitionId = partitionNameByIds.keySet().stream().sorted().findFirst().get();
        String partitionName = partitionNameByIds.get(partitionId);

        LakeTableSnapshot lakeTableSnapshot =
                new LakeTableSnapshot(
                        0,
                        ImmutableMap.of(
                                new TableBucket(tableId, partitionId, 0), 50L,
                                new TableBucket(tableId, partitionId, 1), 50L,
                                new TableBucket(tableId, partitionId, 2), 50L));
        LakeTableHelper.registerLakeTableSnapshotV1(zooKeeperClient, tableId, lakeTableSnapshot);

        ResolvedPartitionSpec partitionSpec =
                ResolvedPartitionSpec.fromPartitionName(
                        Collections.singletonList("name"), partitionName);
        LakeSource<LakeSplit> lakeSource =
                new TestingLakeSource(
                        DEFAULT_BUCKET_NUM,
                        Collections.singletonList(
                                new PartitionInfo(
                                        partitionId,
                                        partitionSpec,
                                        DEFAULT_REMOTE_DATA_DIR,
                                        DEFAULT_BUCKET_NUM)));

        SourceEnumeratorState checkpointState;
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                SplitEnumerator<SourceSplitBase, SourceEnumeratorState> enumerator =
                        createStreamingSource(OffsetsInitializer.timestamp(1000L), null)
                                .createEnumerator(context)) {
            checkpointState = enumerator.snapshotState(1L);
            assertThat(checkpointState.getRemainingHybridLakeFlussSplits()).isNull();
        }

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(DEFAULT_BUCKET_NUM);
                SplitEnumerator<SourceSplitBase, SourceEnumeratorState> restoredEnumerator =
                        createStreamingSource(OffsetsInitializer.full(), lakeSource)
                                .restoreEnumerator(context, checkpointState)) {
            assertThat(restoredEnumerator.snapshotState(1L).getRemainingHybridLakeFlussSplits())
                    .isEmpty();

            restoredEnumerator.start();
            context.runNextOneTimeCallable();
            context.runNextOneTimeCallable();

            for (int i = 0; i < DEFAULT_BUCKET_NUM; i++) {
                registerReader(context, restoredEnumerator, i);
            }

            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(assignedSplits).isNotEmpty();
            assertThat(assignedSplits).allMatch(split -> split instanceof LogSplit);
            assertThat(assignedSplits).noneMatch(split -> split instanceof LakeSnapshotSplit);
        }
    }

    @Test
    void testDesignatedSnapshotsInSourceAndTieringSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 5;
        // write data and wait snapshot finish to make sure
        // we can hava snapshot split
        Map<Integer, Integer> bucketIdToNumRecords = putRows(defaultTablePath, 10);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(defaultTablePath);
        putRows(defaultTablePath, 10);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(defaultTablePath);
        ZooKeeperClient zk = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            TableBucket tableBucket = new TableBucket(tableId, bucket);
            registerRecoverySnapshot(
                    zk, tableBucket, zk.getTableBucketSnapshot(tableBucket, 0L).get());
        }

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);
            enumerator.start();
            // register all read
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            // make enumerate to get splits and assign
            context.runNextOneTimeCallable();

            Map<Integer, List<SourceSplitBase>> actualAssignment = getReadersAssignments(context);

            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();

            // the split with same bucket should be assigned to same task
            TableBucket bucket0 = new TableBucket(tableId, 0);
            TableBucket bucket1 = new TableBucket(tableId, 1);
            TableBucket bucket2 = new TableBucket(tableId, 2);

            expectedAssignment.put(
                    0,
                    Collections.singletonList(
                            new HybridSnapshotLogSplit(
                                    bucket0,
                                    null,
                                    0L,
                                    0,
                                    false,
                                    bucketIdToNumRecords.get(0),
                                    LogSplit.NO_STOPPING_OFFSET,
                                    false)));
            expectedAssignment.put(
                    1,
                    Collections.singletonList(
                            new HybridSnapshotLogSplit(
                                    bucket1,
                                    null,
                                    0L,
                                    0,
                                    false,
                                    bucketIdToNumRecords.get(1),
                                    LogSplit.NO_STOPPING_OFFSET,
                                    false)));
            expectedAssignment.put(
                    2,
                    Collections.singletonList(
                            new HybridSnapshotLogSplit(
                                    bucket2,
                                    null,
                                    0L,
                                    0,
                                    false,
                                    bucketIdToNumRecords.get(2),
                                    LogSplit.NO_STOPPING_OFFSET,
                                    false)));
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
            List<TieringSplit> tieringSplits =
                    new TieringSplitGenerator(admin)
                            .generateTableSplits(admin.getTableInfo(defaultTablePath).get());
            assertThat(tieringSplits)
                    .hasSize(DEFAULT_BUCKET_NUM)
                    .allSatisfy(
                            split -> {
                                assertThat(split).isInstanceOf(TieringSnapshotSplit.class);
                                TieringSnapshotSplit snapshot = (TieringSnapshotSplit) split;
                                assertThat(snapshot.getSnapshotId()).isZero();
                                assertThat(snapshot.getLogOffsetOfSnapshot())
                                        .isEqualTo(
                                                bucketIdToNumRecords
                                                        .get(split.getTableBucket().getBucket())
                                                        .longValue());
                            });
        }
    }

    @Test
    void testBatchPkTableWithSnapshotSplits() throws Throwable {
        createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 5;
        putRows(defaultTablePath, 10);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(defaultTablePath);

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                true,
                                false,
                                context,
                                OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                false,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            context.runNextOneTimeCallable();

            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(assignedSplits).hasSize(DEFAULT_BUCKET_NUM);
            assertThat(assignedSplits)
                    .allSatisfy(
                            split -> {
                                assertThat(split).isInstanceOf(HybridSnapshotLogSplit.class);
                                assertThat(split.asHybridSnapshotLogSplit().isBatch()).isTrue();
                            });
        }
    }

    @Test
    void testBatchPartitionFilterOnlyGeneratesMatchingPartitionSplits() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map.Entry<Long, String> targetPartition =
                waitUntilPartitions(zooKeeperClient, defaultTablePath).entrySet().iterator().next();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, targetPartition.getKey());
        RowType partitionRowType = RowType.builder().field("name", DataTypes.STRING()).build();
        Object partitionValue =
                PredicateBuilder.convertJavaObject(
                        partitionRowType.getTypeAt(0), targetPartition.getValue());
        Predicate partitionFilter = new PredicateBuilder(partitionRowType).equal(0, partitionValue);
        int numSubtasks = 3;

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                OffsetsInitializer.earliest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                false,
                                partitionFilter,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            context.runNextOneTimeCallable();

            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(assignedSplits).hasSize(DEFAULT_BUCKET_NUM);
            assertThat(assignedSplits)
                    .allSatisfy(
                            split -> {
                                assertThat(split).isInstanceOf(LogSplit.class);
                                assertThat(split.getTableBucket().getPartitionId())
                                        .isEqualTo(targetPartition.getKey());
                                assertThat(split.getPartitionName())
                                        .isEqualTo(targetPartition.getValue());
                            });
        }
    }

    @Test
    void testBatchPkTableRejectsNonFullStartupMode() throws Throwable {
        createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                true,
                                false,
                                context,
                                OffsetsInitializer.earliest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                false,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            assertThatThrownBy(enumerator::start)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(
                            "Batch mode on primary-key tables only supports full startup mode.");
        }
    }

    @Test
    void testNonPkTable() throws Throwable {
        int numSubtasks = 3;
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();

        TableDescriptor nonPkTableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(DEFAULT_BUCKET_NUM, "id")
                        .build();

        TablePath path1 = tableNames.tablePath(DEFAULT_DB, "test-non-pk-table");
        admin.createTable(path1, nonPkTableDescriptor, true).get();
        long tableId = admin.getTableInfo(path1).get().getTableId();

        // test get snapshot log split and the assignment
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            path1,
                            flussConf,
                            false,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();

            // register all read
            for (int i = 0; i < 3; i++) {
                registerReader(context, enumerator, i);
            }

            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            // make enumerate to get splits and assign
            context.runNextOneTimeCallable();

            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            for (int i = 0; i < numSubtasks; i++) {
                // one split for one subtask
                expectedAssignment.put(
                        i,
                        Collections.singletonList(
                                new LogSplit(new TableBucket(tableId, i), null, -2L)));
            }

            Map<Integer, List<SourceSplitBase>> actualAssignment = getReadersAssignments(context);
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
        }
    }

    @Test
    void testReaderRegistrationTriggerAssignments() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        // test get snapshot split & log split and the assignment
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();

            context.runNextOneTimeCallable();

            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            registerReader(context, enumerator, 0);

            // check assignment then
            Map<Integer, List<SourceSplitBase>> actualAssignment =
                    getLastReadersAssignments(context);
            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            expectedAssignment.put(0, Collections.singletonList(genLogSplit(tableId, 0)));
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
        }
    }

    @Test
    void testAddSplitBack() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        // test get snapshot split & log split and the assignment
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            true,
                            false,
                            context,
                            OffsetsInitializer.full(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();

            context.runNextOneTimeCallable();

            registerReader(context, enumerator, 0);

            // Simulate a reader failure.
            int readerId = 0;
            context.unregisterReader(readerId);

            enumerator.addSplitsBack(
                    context.getSplitsAssignmentSequence().get(0).assignment().get(readerId),
                    readerId);
            assertThat(context.getSplitsAssignmentSequence())
                    .as("The added back splits should have not been assigned")
                    .hasSize(1);

            // Simulate a reader recovery.
            registerReader(context, enumerator, readerId);

            assertThat(context.getSplitsAssignmentSequence())
                    .as("The added back splits should have been assigned")
                    .hasSize(2);

            Map<Integer, List<SourceSplitBase>> actualAssignment =
                    getLastReadersAssignments(context);
            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            expectedAssignment.put(0, Collections.singletonList(genLogSplit(tableId, 0)));
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
        }
    }

    @Test
    void testRestore() throws Throwable {
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        int numSubtasks = 3;
        // test get snapshot split & log split and the assignment
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {

            // mock bucket1 has been assigned
            TableBucket bucket1 = new TableBucket(tableId, 1);
            Set<TableBucket> assignedBuckets = new HashSet<>(Collections.singletonList(bucket1));

            // mock restore with assigned buckets
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            false,
                            false,
                            context,
                            assignedBuckets,
                            Collections.emptyMap(),
                            Collections.emptyList(),
                            OffsetsInitializer.earliest(),
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            streaming,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            true,
                            true,
                            Collections.emptyList());

            enumerator.start();
            assertThat(context.getSplitsAssignmentSequence()).isEmpty();

            context.runNextOneTimeCallable();

            // register all readers
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            // check assignment then, should contain bucket0 and bucket2
            // which are not in assigned buckets
            Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
            expectedAssignment.put(0, Collections.singletonList(genLogSplit(tableId, 0)));
            expectedAssignment.put(2, Collections.singletonList(genLogSplit(tableId, 2)));
            Map<Integer, List<SourceSplitBase>> actualAssignment = getReadersAssignments(context);
            assertThat(actualAssignment).isEqualTo(expectedAssignment);
        }
    }

    @Test
    void testNewPartitionsUseEarliestOffset() throws Throwable {
        int numSubtasks = 3;
        createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.latest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                null,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false)) {

            Map<Long, String> partitionNameByIds =
                    waitUntilPartitions(zooKeeperClient, defaultTablePath);
            enumerator.start();

            // register readers
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }

            // Offset initialization can retry while the new partition leaders become ready.
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        runPeriodicPartitionDiscovery(workExecutor);
                        assertThat(enumerator.snapshotState(1L).isInitialDiscoveryFinished())
                                .isTrue();
                    });

            // Verify initial partitions got latest offset (offset >= 0, not EARLIEST_OFFSET)
            List<SourceSplitBase> initialAssignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(initialAssignedSplits)
                    .hasSize(partitionNameByIds.size() * DEFAULT_BUCKET_NUM);
            for (SourceSplitBase split : initialAssignedSplits) {
                assertThat(split).isInstanceOf(LogSplit.class);
                LogSplit logSplit = (LogSplit) split;
                // latest offset for empty partition should be 0
                assertThat(logSplit.getStartingOffset())
                        .as("Initial partitions should use latest offset (>=0), not earliest (-2)")
                        .isGreaterThanOrEqualTo(0L);
            }

            // Create new partitions
            List<String> newPartitions = Arrays.asList("newPartition1", "newPartition2");
            createPartitions(zooKeeperClient, defaultTablePath, newPartitions);

            // Second partition discovery: new partitions should use earliest offset
            int assignmentStart = context.getSplitsAssignmentSequence().size();
            runPeriodicPartitionDiscovery(workExecutor);

            List<SourceSplitBase> newAssignedSplits =
                    getReadersAssignments(context, assignmentStart).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(newAssignedSplits).isNotEmpty();
            for (SourceSplitBase split : newAssignedSplits) {
                assertThat(split).isInstanceOf(LogSplit.class);
                LogSplit logSplit = (LogSplit) split;
                assertThat(logSplit.getStartingOffset())
                        .as("Newly discovered partitions should use earliest offset")
                        .isEqualTo(EARLIEST_OFFSET);
            }

            // Verify snapshot state is consistent after new partitions
            SourceEnumeratorState state2 = enumerator.snapshotState(2L);
            assertThat(state2.isInitialDiscoveryFinished()).isTrue();
        }
    }

    /**
     * Tests FLIP-288 restore: after restore with initialDiscoveryFinished=true, unassigned splits
     * from state preserve their original offset (latest), while newly discovered partitions still
     * use earliest offset.
     */
    @Test
    void testRestorePreservesInitialDiscoveryFinished() throws Throwable {
        int numSubtasks = 3;
        long tableId = createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitions = waitUntilPartitions(zooKeeperClient, defaultTablePath);

        // Pick one partition to simulate as an unassigned split from previous checkpoint.
        // This split was initialized with "latest" offset (resolved to 0 for empty partition)
        // before the failover, but had not been assigned to any reader yet.
        Map.Entry<Long, String> unassignedPartitionEntry = partitions.entrySet().iterator().next();
        long unassignedPartitionId = unassignedPartitionEntry.getKey();
        String unassignedPartitionName = unassignedPartitionEntry.getValue();
        long latestResolvedOffset = 0L;
        LogSplit unassignedSplit =
                new LogSplit(
                        new TableBucket(tableId, unassignedPartitionId, 0),
                        unassignedPartitionName,
                        latestResolvedOffset);

        // Simulate restore: initialDiscoveryFinished=true, one unassigned split from state
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.latest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                Integer.MAX_VALUE,
                                streaming,
                                null,
                                null,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false,
                                true,
                                Collections.singletonList(unassignedSplit))) {

            enumerator.start();

            // register readers
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }

            // Partition discovery after restore: since initialDiscoveryFinished=true,
            // newly discovered partitions should use earliest offset.
            // The unassigned split's partition should be filtered out (already in pending).
            runPeriodicPartitionDiscovery(workExecutor);

            // Collect all assigned splits across all readers
            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());

            // Verify the restored unassigned split preserves its original latest offset
            List<SourceSplitBase> restoredSplits =
                    assignedSplits.stream()
                            .filter(
                                    s ->
                                            s.getTableBucket()
                                                    .equals(
                                                            new TableBucket(
                                                                    tableId,
                                                                    unassignedPartitionId,
                                                                    0)))
                            .collect(Collectors.toList());
            assertThat(restoredSplits).hasSize(1);
            LogSplit restoredLogSplit = (LogSplit) restoredSplits.get(0);
            assertThat(restoredLogSplit.getStartingOffset())
                    .as(
                            "Unassigned split from state should preserve its original "
                                    + "latest offset, not be re-initialized")
                    .isEqualTo(latestResolvedOffset);

            // Verify other partitions (truly new discoveries) use earliest offset
            List<SourceSplitBase> newDiscoverySplits =
                    assignedSplits.stream()
                            .filter(
                                    s ->
                                            !s.getTableBucket()
                                                    .equals(
                                                            new TableBucket(
                                                                    tableId,
                                                                    unassignedPartitionId,
                                                                    0)))
                            .collect(Collectors.toList());
            assertThat(newDiscoverySplits).isNotEmpty();
            for (SourceSplitBase split : newDiscoverySplits) {
                assertThat(split).isInstanceOf(LogSplit.class);
                LogSplit logSplit = (LogSplit) split;
                assertThat(logSplit.getStartingOffset())
                        .as(
                                "After restore with initialDiscoveryFinished=true, "
                                        + "newly discovered partitions should use earliest offset")
                        .isEqualTo(EARLIEST_OFFSET);
            }

            // Verify state after restore + discovery
            SourceEnumeratorState state = enumerator.snapshotState(3L);
            assertThat(state.isInitialDiscoveryFinished()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDiscoverPartitionsPeriodically(boolean isPrimaryKeyTable) throws Throwable {
        int numSubtasks = 3;
        TableDescriptor tableDescriptor =
                isPrimaryKeyTable
                        ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                        : DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR;
        long tableId = createTable(defaultTablePath, tableDescriptor);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                isPrimaryKeyTable,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                null,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false)) {

            Map<Long, String> partitionNameByIds =
                    waitUntilPartitions(zooKeeperClient, defaultTablePath);
            enumerator.start();

            // invoke partition discovery callable again and there should be pending assignments.
            runPeriodicPartitionDiscovery(workExecutor);

            // register two readers
            registerReader(context, enumerator, 0);
            registerReader(context, enumerator, 1);

            // invoke partition discovery callable again, shouldn't produce RemovePartitionEvent.
            runPeriodicPartitionDiscovery(workExecutor);
            assertThat(context.getSentSourceEvent()).isEmpty();

            // now, register the third reader
            registerReader(context, enumerator, 2);

            // check the assignments
            Map<Integer, List<SourceSplitBase>> expectedAssignment =
                    expectAssignments(enumerator, tableId, partitionNameByIds);
            Map<Integer, List<SourceSplitBase>> actualAssignments = getReadersAssignments(context);
            checkAssignmentIgnoreOrder(actualAssignments, expectedAssignment);

            // now, create a new partition and runPeriodicPartitionDiscovery again,
            // there should be new assignments
            List<String> newPartitions = Arrays.asList("newPartition1", "newPartition2");

            Map<Long, String> newPartitionNameIds =
                    createPartitions(zooKeeperClient, defaultTablePath, newPartitions);

            /// invoke partition discovery callable again and there should assignments.
            int assignmentStart = context.getSplitsAssignmentSequence().size();
            runPeriodicPartitionDiscovery(workExecutor);

            expectedAssignment = expectAssignments(enumerator, tableId, newPartitionNameIds);
            actualAssignments = getReadersAssignments(context, assignmentStart);
            checkAssignmentIgnoreOrder(actualAssignments, expectedAssignment);

            // drop + create partitions;
            Set<String> dropPartitions = new HashSet<>(newPartitions);
            Map<Long, String> expectedRemovedPartitions = newPartitionNameIds;
            newPartitions = Collections.singletonList("newPartition3");

            dropPartitions(zooKeeperClient, defaultTablePath, dropPartitions);
            newPartitionNameIds =
                    createPartitions(zooKeeperClient, defaultTablePath, newPartitions);

            // invoke partition discovery callable again
            assignmentStart = context.getSplitsAssignmentSequence().size();
            runPeriodicPartitionDiscovery(workExecutor);

            // there should be partition removed events
            Map<Integer, List<SourceEvent>> sentSourceEvents = context.getSentSourceEvent();
            assertThat(sentSourceEvents).hasSize(numSubtasks);
            for (int subtask = 0; subtask < numSubtasks; subtask++) {
                // get the source event send to reader
                List<SourceEvent> sourceEvents = sentSourceEvents.get(subtask);
                assertThat(sourceEvents).hasSize(1);
                SourceEvent sourceEvent = sourceEvents.get(0);
                PartitionsRemovedEvent partitionsRemovedEvent =
                        (PartitionsRemovedEvent) sourceEvent;

                // get the partition infos in the event
                Map<Long, String> removedPartitions = partitionsRemovedEvent.getRemovedPartitions();
                assertThat(removedPartitions).isEqualTo(expectedRemovedPartitions);
            }

            // check new assignments.
            expectedAssignment = expectAssignments(enumerator, tableId, newPartitionNameIds);
            actualAssignments = getReadersAssignments(context, assignmentStart);
            checkAssignmentIgnoreOrder(actualAssignments, expectedAssignment);

            Map<Long, String> assignedPartitions =
                    new HashMap<>(enumerator.getAssignedPartitions());

            // mock enumerator receive PartitionBucketsUnsubscribedEvent,
            // partitions should be removed from the enumerator's assigned partition
            int removedPartitionsCount = 2;
            Set<Long> removedPartitions = new HashSet<>();
            Iterator<Long> partitionIdIterator = assignedPartitions.keySet().iterator();
            for (int i = 0; i < removedPartitionsCount; i++) {
                removedPartitions.add(partitionIdIterator.next());
                partitionIdIterator.remove();
            }

            Set<TableBucket> tableBuckets = new HashSet<>();
            for (long removedPartition : removedPartitions) {
                for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
                    tableBuckets.add(new TableBucket(tableId, removedPartition, bucket));
                }
            }

            enumerator.handleSourceEvent(0, new PartitionBucketsUnsubscribedEvent(tableBuckets));

            // check the assigned partitions, should equal to the assignment with removed partition
            assertThat(enumerator.getAssignedPartitions()).isEqualTo(assignedPartitions);
        }
    }

    @Test
    void testBatchModeWithTimestampStoppingOffsets() throws Throwable {
        int numSubtasks = DEFAULT_BUCKET_NUM;
        createTable(defaultTablePath, DEFAULT_LOG_TABLE_DESCRIPTOR);
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            rows.add(row(i, "v" + i));
        }
        writeRows(conn, defaultTablePath, rows, true);

        // A stopping timestamp not earlier than all commit timestamps resolves to the latest
        // offsets, so the generated splits cover all written records.
        List<Integer> bucketIds = new ArrayList<>();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            bucketIds.add(bucket);
        }
        Map<Integer, Long> latestOffsets =
                admin.listOffsets(defaultTablePath, bucketIds, new OffsetSpec.LatestSpec())
                        .all()
                        .get();

        // wait until the clock strictly advances past the write acknowledgement, so that the
        // stopping timestamp is strictly greater than all commit timestamps
        long writeAckTime = System.currentTimeMillis();
        long stoppingTimestamp;
        do {
            stoppingTimestamp = System.currentTimeMillis();
        } while (stoppingTimestamp <= writeAckTime);

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            false,
                            false,
                            context,
                            OffsetsInitializer.earliest(),
                            OffsetsInitializer.timestamp(stoppingTimestamp),
                            Boundedness.BOUNDED,
                            ReadMode.HIGH_WATERMARK,
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                            false,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            context.runNextOneTimeCallable();

            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(assignedSplits).hasSize(DEFAULT_BUCKET_NUM);
            assertThat(assignedSplits)
                    .allSatisfy(
                            split -> {
                                LogSplit logSplit = split.asLogSplit();
                                assertThat(logSplit.getStartingOffset()).isEqualTo(EARLIEST_OFFSET);
                                assertThat(logSplit.getStoppingOffset())
                                        .contains(
                                                latestOffsets.get(
                                                        logSplit.getTableBucket().getBucket()));
                            });
        }
    }

    @Test
    void testBoundedStreamingReadSignalsNoMoreSplits() throws Throwable {
        int numSubtasks = 3;
        createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitionNameByIds =
                waitUntilPartitions(zooKeeperClient, defaultTablePath);
        List<InternalRow> rows = new ArrayList<>();
        for (String partitionName : partitionNameByIds.values()) {
            for (int i = 0; i < 5; i++) {
                rows.add(row(i, partitionName));
            }
        }
        writeRows(conn, defaultTablePath, rows, true);

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                new MockSplitEnumeratorContext<>(numSubtasks)) {
            // a streaming read with user-supplied stopping offsets is a bounded read
            FlinkSourceEnumerator enumerator =
                    new FlinkSourceEnumerator(
                            defaultTablePath,
                            flussConf,
                            false,
                            true,
                            context,
                            OffsetsInitializer.earliest(),
                            OffsetsInitializer.latest(),
                            Boundedness.BOUNDED,
                            ReadMode.HIGH_WATERMARK,
                            DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                            FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                            true,
                            null,
                            null,
                            LeaseContext.DEFAULT,
                            false);

            enumerator.start();
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }

            // a bounded streaming read only performs a one-time partition discovery, even though
            // the partition discovery interval is positive
            assertThat(context.getPeriodicCallables()).isEmpty();
            // discover the partitions and then initialize the splits
            context.runNextOneTimeCallable();
            context.runNextOneTimeCallable();

            List<SourceSplitBase> assignedSplits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(assignedSplits)
                    .hasSize(partitionNameByIds.size() * DEFAULT_BUCKET_NUM)
                    .allSatisfy(
                            split -> {
                                LogSplit logSplit = split.asLogSplit();
                                assertThat(logSplit.getStartingOffset()).isEqualTo(EARLIEST_OFFSET);
                                assertThat(logSplit.getStoppingOffset()).isPresent();
                            });
            // the stopping offsets are the latest offsets captured at startup, which sum up to
            // the total number of written records
            long totalStoppingOffset =
                    assignedSplits.stream()
                            .mapToLong(split -> split.asLogSplit().getStoppingOffset().get())
                            .sum();
            assertThat(totalStoppingOffset).isEqualTo(rows.size());

            // all splits are added at once for a bounded read, so all readers have been signaled
            // that no more splits will come, which lets the job finish eventually
            for (int i = 0; i < numSubtasks; i++) {
                assertThat(context.hasNoMoreSplits(i)).isTrue();
            }
        }
    }

    @Test
    void testBoundedStreamingReadWithNoPartitionsSignalsNoMoreSplits() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "bounded-empty-partition-table");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("partition_col", DataTypes.STRING())
                        .build();
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("partition_col")
                        .distributedBy(DEFAULT_BUCKET_NUM, "id")
                        .build();
        createTable(tablePath, tableDescriptor);

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(2);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                tablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                OffsetsInitializer.earliest(),
                                OffsetsInitializer.latest(),
                                Boundedness.BOUNDED,
                                ReadMode.HIGH_WATERMARK,
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE
                                        .defaultValue(),
                                true,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            registerReader(context, enumerator, 0);
            registerReader(context, enumerator, 1);

            context.runNextOneTimeCallable();

            assertThat(context.getSplitsAssignmentSequence()).isEmpty();
            assertThat(context.hasNoMoreSplits(0)).isTrue();
            assertThat(context.hasNoMoreSplits(1)).isTrue();
        }
    }

    @Test
    void testBoundedPartitionDiscoveryFailureIsPropagated() throws Throwable {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "bounded-discovery-failure");
        createTable(tablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                tablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                OffsetsInitializer.earliest(),
                                OffsetsInitializer.latest(),
                                Boundedness.BOUNDED,
                                ReadMode.HIGH_WATERMARK,
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE
                                        .defaultValue(),
                                true,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            assertThat(context.getPeriodicCallables()).isEmpty();
            assertThat(context.getOneTimeCallables()).hasSize(1);
            admin.dropTable(tablePath, false).get();

            assertThatThrownBy(context::runNextOneTimeCallable)
                    .isInstanceOf(FlinkRuntimeException.class)
                    .hasMessageContaining("Failed to list partitions for " + tablePath);
        }
    }

    @Test
    void testGetSplitOwner() throws Exception {
        int numSubtasks = 3;
        long tableId = createTable(defaultTablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {

            // test splits for same non-partitioned bucket, should assign to same task
            TableBucket t1 = new TableBucket(tableId, 0);
            SourceSplitBase s1 = new LogSplit(t1, null, 1);
            SourceSplitBase s2 =
                    new HybridSnapshotLogSplit(
                            t1, null, 0L, 0, false, 1, LogSplit.NO_STOPPING_OFFSET, false);
            assertThat(enumerator.getSplitOwner(s1)).isEqualTo(enumerator.getSplitOwner(s2));

            // test splits for same partitioned bucket, should assign to same task
            t1 = new TableBucket(tableId, 1L, 0);
            s1 = new LogSplit(t1, "p1", 1);
            s2 =
                    new HybridSnapshotLogSplit(
                            t1, "p1", 0L, 0, false, 2, LogSplit.NO_STOPPING_OFFSET, false);
            assertThat(enumerator.getSplitOwner(s1)).isEqualTo(enumerator.getSplitOwner(s2));

            // test splits for partitioned bucket
            // splits are with same partition id
            t1 = new TableBucket(tableId, 0L, 0);
            TableBucket t2 = new TableBucket(tableId, 0L, 1);
            s1 = new LogSplit(t1, "p0", 0);
            s2 = new LogSplit(t2, "p0", 0);
            assertThat(enumerator.getSplitOwner(s1)).isEqualTo(0);
            assertThat(enumerator.getSplitOwner(s2)).isEqualTo(1);

            // splits are with different partitions
            t1 = new TableBucket(tableId, 1L, 0);
            t2 = new TableBucket(tableId, 2L, 0);
            s1 = new LogSplit(t1, "p1", 0);
            s2 = new LogSplit(t2, "p2", 0);
            assertThat(enumerator.getSplitOwner(s1)).isEqualTo(1);
            assertThat(enumerator.getSplitOwner(s2)).isEqualTo(2);
        }
    }

    @Test
    void testSpreadDeletionVectorAwareSplitsOfBucket() throws Throwable {
        TableInfo tableInfo = deletionVectorsTable(DEFAULT_PK_TABLE_DESCRIPTOR);
        List<LakeSplit> lakeSplits = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            lakeSplits.add(
                    new TestingLakeSplit(
                            0, Collections.emptyList(), Collections.singletonList("file-" + i)));
        }
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(2);
                FlinkSourceEnumerator enumerator =
                        createLakeEnumerator(context, tableInfo, lakeSplits, false)) {
            enumerator.start(new DeletionVectorsAdmin(tableInfo));
            context.runNextOneTimeCallable();

            registerReader(context, enumerator, 1);
            List<SourceSplitBase> splitsOfReader1 = getReadersAssignments(context).get(1);
            assertThat(splitsOfReader1).extracting(this::describe).containsExactly("file-1", "log");
            // the splits of the reader that is not registered yet stay in the checkpoint
            assertThat(enumerator.snapshotState(1L).getUnassignedSplits())
                    .extracting(this::describe)
                    .containsExactly("file-0", "file-2");

            registerReader(context, enumerator, 0);
            assertThat(getReadersAssignments(context).get(0))
                    .extracting(this::describe)
                    .containsExactly("file-0", "file-2");
        }
    }

    @Test
    void testStreamingReadWithDeletionVectors() throws Throwable {
        TableInfo tableInfo = deletionVectorsTable(DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR);
        SnapshotAdmin admin = new DeletionVectorsAdmin(tableInfo);
        LakeSplit activeLakeSplit =
                new TestingLakeSplit(0, Collections.singletonList(admin.partitionName()));
        LakeSplit expiredLakeSplit = new TestingLakeSplit(0, Collections.singletonList("expired"));
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        createLakeEnumerator(
                                context,
                                tableInfo,
                                Arrays.asList(activeLakeSplit, expiredLakeSplit),
                                true)) {
            enumerator.start(admin);
            registerReader(context, enumerator, 0);

            List<SourceSplitBase> splits = getReadersAssignments(context).get(0);
            assertThat(splits).hasSize(2);
            assertThat(splits.get(0).getPartitionName()).isEqualTo("expired");
            assertThat(((LakeSnapshotSplit) splits.get(0)).getLakeSplit())
                    .isSameAs(expiredLakeSplit);
            // follow the changelog from the offset of the lake snapshot
            LakeSnapshotAndFlussLogSplit split = (LakeSnapshotAndFlussLogSplit) splits.get(1);
            assertThat(split.getLakeSplits()).containsExactly(activeLakeSplit);
            assertThat(split.getStartingOffset()).isEqualTo(10L);
            assertThat(split.isStreaming()).isTrue();
        }
    }

    private String describe(SourceSplitBase split) {
        DeletionVectorAwareSplit deletionVectorAwareSplit =
                ((DeletionVectorAwareSourceSplit) split).getSplit();
        return deletionVectorAwareSplit instanceof DeletionVectorAwareLakeSplit
                ? ((DeletionVectorAwareLakeSplit) deletionVectorAwareSplit)
                        .getLakeSplit()
                        .fileNames()
                        .get(0)
                : "log";
    }

    private TableInfo deletionVectorsTable(TableDescriptor descriptor) {
        return TableInfo.of(
                defaultTablePath,
                1L,
                1,
                TableDescriptor.builder(descriptor)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build(),
                DEFAULT_REMOTE_DATA_DIR,
                0L,
                0L);
    }

    private FlinkSourceEnumerator createLakeEnumerator(
            MockSplitEnumeratorContext<SourceSplitBase> context,
            TableInfo tableInfo,
            List<LakeSplit> lakeSplits,
            boolean streaming) {
        return new FlinkSourceEnumerator(
                defaultTablePath,
                flussConf,
                true,
                tableInfo.isPartitioned(),
                context,
                OffsetsInitializer.full(),
                0L,
                streaming,
                null,
                TestingLakeSource.fromSplits(lakeSplits),
                LeaseContext.DEFAULT,
                // there is no KV snapshot lease to drop
                true);
    }

    /** An admin of a table with deletion vectors, whose bucket is tiered up to offset 10. */
    private static class DeletionVectorsAdmin extends SnapshotAdmin {
        private final TableBucket bucket;

        DeletionVectorsAdmin(TableInfo tableInfo) {
            super(tableInfo, ReadMode.HIGH_WATERMARK, 1);
            this.bucket =
                    new TableBucket(
                            tableInfo.getTableId(), tableInfo.isPartitioned() ? 1L : null, 0);
        }

        @Override
        public CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(TablePath path) {
            return CompletableFuture.completedFuture(
                    new LakeSnapshot(1L, Collections.singletonMap(bucket, 10L)));
        }

        @Override
        public CompletableFuture<DeletionVectors> getDeletionVectors(
                TablePath path, TableBucket bucket, @Nullable Long lakeSnapshotId) {
            return CompletableFuture.completedFuture(
                    new DeletionVectors(1L, 10L, 20L, null, Collections.emptyMap()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionsExpiredInFlussButExistInLake(boolean isPrimaryKeyTable) throws Throwable {
        int numSubtasks = 3;
        TableDescriptor tableDescriptor =
                isPrimaryKeyTable
                        ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                        : DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR;
        long tableId = createTable(defaultTablePath, tableDescriptor);

        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitionNameByIds =
                waitUntilPartitions(zooKeeperClient, defaultTablePath);
        assertThat(partitionNameByIds.size()).isEqualTo(2);
        // Assume some data in the first partition has been tiered to the lake
        Long hybridPartitionId = partitionNameByIds.keySet().stream().sorted().findFirst().get();
        String hybridPartitionName = partitionNameByIds.get(hybridPartitionId);

        // Mock expired partitions which already expired in Fluss, but exist in lake.
        // Use a dummy partition id since these partitions are expired in fluss
        Map<Long, String> expiredPartitions = new HashMap<>();
        expiredPartitions.put(-1L, "expiredPartition1");
        expiredPartitions.put(-2L, "expiredPartition2");

        // Mock a lake snapshot for expired partitions and the first partition exists in Fluss
        long lakeEndOffset = 50L;
        LakeTableSnapshot lakeTableSnapshot =
                new LakeTableSnapshot(
                        0,
                        ImmutableMap.of(
                                new TableBucket(tableId, -1L, 0), 100L,
                                new TableBucket(tableId, -1L, 1), 100L,
                                new TableBucket(tableId, -1L, 2), 100L,
                                new TableBucket(tableId, -2L, 0), 100L,
                                new TableBucket(tableId, -2L, 1), 100L,
                                new TableBucket(tableId, -2L, 2), 100L,
                                new TableBucket(tableId, hybridPartitionId, 0), lakeEndOffset,
                                new TableBucket(tableId, hybridPartitionId, 1), lakeEndOffset,
                                new TableBucket(tableId, hybridPartitionId, 2), lakeEndOffset));
        LakeTableHelper.registerLakeTableSnapshotV1(zooKeeperClient, tableId, lakeTableSnapshot);

        // Create PartitionInfo for lake partitions
        List<PartitionInfo> lakePartitionInfos = new ArrayList<>();
        for (Map.Entry<Long, String> partition : expiredPartitions.entrySet()) {
            Long partitionId = partition.getKey();
            String partitionName = partition.getValue();
            ResolvedPartitionSpec partitionSpec =
                    ResolvedPartitionSpec.fromPartitionName(
                            Collections.singletonList(isPrimaryKeyTable ? "date" : "name"),
                            partitionName);
            lakePartitionInfos.add(
                    new PartitionInfo(
                            partitionId,
                            partitionSpec,
                            DEFAULT_REMOTE_DATA_DIR,
                            DEFAULT_BUCKET_NUM));
        }
        ResolvedPartitionSpec partitionSpec =
                ResolvedPartitionSpec.fromPartitionName(
                        Collections.singletonList(isPrimaryKeyTable ? "date" : "name"),
                        hybridPartitionName);
        lakePartitionInfos.add(
                new PartitionInfo(
                        hybridPartitionId,
                        partitionSpec,
                        DEFAULT_REMOTE_DATA_DIR,
                        DEFAULT_BUCKET_NUM));

        LakeSource<LakeSplit> lakeSource =
                new TestingLakeSource(DEFAULT_BUCKET_NUM, lakePartitionInfos);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                isPrimaryKeyTable,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                lakeSource,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();

            // Remove the hybrid partition to mock expire after enumerator start
            dropPartitions(
                    zooKeeperClient, defaultTablePath, Collections.singleton(hybridPartitionName));

            // Run periodic partition discovery to trigger handlePartitionsRemoved once
            runPeriodicPartitionDiscovery(workExecutor);
            // Verify that the pending splits belong to expired partitions are not removed
            Map<Integer, List<SourceSplitBase>> pendingSplitAssignment =
                    enumerator.getPendingSplitAssignment();
            assertThat(
                            (int)
                                    pendingSplitAssignment.values().stream()
                                            .flatMap(List::stream)
                                            .filter(
                                                    split ->
                                                            expiredPartitions.containsKey(
                                                                    split.getTableBucket()
                                                                            .getPartitionId()))
                                            .count())
                    .isEqualTo(expiredPartitions.size() * DEFAULT_BUCKET_NUM);
            // Verify that the pending LakeSnapshotSplit(for log) and
            // LakeSnapshotAndFlussLogSplit(for kv) are not removed for the expired partition
            List<SourceSplitBase> hybridPendingSplits =
                    pendingSplitAssignment.values().stream()
                            .flatMap(List::stream)
                            .filter(
                                    split ->
                                            Objects.equals(
                                                    split.getTableBucket().getPartitionId(),
                                                    hybridPartitionId))
                            .collect(Collectors.toList());
            // log table will have 3 LakeSnapshotSplit
            // kv table will have 3 LakeSnapshotAndFlussLogSplit
            assertThat(hybridPendingSplits).hasSize(DEFAULT_BUCKET_NUM);
            // Shouldn't have any PartitionsRemovedEvent, since no readers registered
            assertThat(context.getSentSourceEvent()).isEmpty();

            // Register the readers
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }

            // All partitions include expired partitions should be assigned
            Map<Long, String> expectedAssignedPartitions = new HashMap<>(partitionNameByIds);
            lakePartitionInfos.forEach(
                    partitionInfo ->
                            expectedAssignedPartitions.put(
                                    partitionInfo.getPartitionId(),
                                    partitionInfo.getPartitionName()));
            assertThat(enumerator.getAssignedPartitions()).isEqualTo(expectedAssignedPartitions);

            // Verify that splits for expired partitions are generated and assigned
            Map<Integer, List<SourceSplitBase>> actualAssignments = getReadersAssignments(context);
            Map<TableBucket, Integer> lakeSnapshotSplitsSplitIndex =
                    actualAssignments.values().stream()
                            .flatMap(List::stream)
                            .filter(split -> split instanceof LakeSnapshotSplit)
                            .map(split -> (LakeSnapshotSplit) split)
                            .collect(
                                    Collectors.toMap(
                                            SourceSplitBase::getTableBucket,
                                            LakeSnapshotSplit::getSplitIndex));
            Map<Integer, List<SourceSplitBase>> expectedAssignments =
                    expectAssignments(
                            enumerator,
                            tableId,
                            isPrimaryKeyTable,
                            partitionNameByIds,
                            lakePartitionInfos,
                            lakeSnapshotSplitsSplitIndex,
                            expiredPartitions);
            checkAssignmentIgnoreOrder(actualAssignments, expectedAssignments);

            // Run periodic partition discovery to trigger handlePartitionsRemoved again
            runPeriodicPartitionDiscovery(workExecutor);

            // Verify that PartitionsRemovedEvent is sent
            Map<Integer, List<SourceEvent>> expectedSentSourceEvent = new HashMap<>();
            for (int i = 0; i < 3; i++) {
                Map<Long, String> removedPartitions = new HashMap<>();
                // Add removed fluss partition
                removedPartitions.put(hybridPartitionId, hybridPartitionName);
                // Add lake partitions
                lakePartitionInfos.forEach(
                        partitionInfo ->
                                removedPartitions.put(
                                        partitionInfo.getPartitionId(),
                                        partitionInfo.getPartitionName()));

                expectedSentSourceEvent.put(
                        i,
                        Collections.singletonList(new PartitionsRemovedEvent(removedPartitions)));
            }
            Map<Integer, List<SourceEvent>> actualSentSourceEvent = context.getSentSourceEvent();
            assertThat(actualSentSourceEvent).isEqualTo(expectedSentSourceEvent);
        }
    }

    /**
     * Regression test: verifies that when a partition is dropped after splits are restored into
     * {@code unassignedSplits}, the stale splits are removed from both {@code unassignedSplits} and
     * {@code pendingSplitAssignment}. Without this fix, stale splits would survive in checkpoint
     * state and be assigned to readers for a deleted partition after failover.
     */
    @Test
    void testDroppedPartitionSplitsRemovedFromUnassignedSplits() throws Throwable {
        int numSubtasks = 3;
        long tableId = createTable(defaultTablePath, DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR);
        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        Map<Long, String> partitions = waitUntilPartitions(zooKeeperClient, defaultTablePath);

        // Pick one partition to simulate as "dropped after checkpoint"
        Map.Entry<Long, String> partitionToDrop = partitions.entrySet().iterator().next();
        long droppedPartitionId = partitionToDrop.getKey();
        String droppedPartitionName = partitionToDrop.getValue();

        // Mock unassigned splits as if they were restored from a previous checkpoint.
        // These splits include one for the partition that will be dropped.
        List<SourceSplitBase> unassignedSplits = new ArrayList<>();
        for (Map.Entry<Long, String> entry : partitions.entrySet()) {
            for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
                unassignedSplits.add(
                        new LogSplit(
                                new TableBucket(tableId, entry.getKey(), bucket),
                                entry.getValue(),
                                EARLIEST_OFFSET));
            }
        }

        // Drop the partition before restoring the enumerator
        dropPartitions(
                zooKeeperClient, defaultTablePath, Collections.singleton(droppedPartitionName));

        // Restore enumerator with mock unassigned splits (simulating failover recovery)
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(numSubtasks);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                flussConf,
                                false,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.earliest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                Integer.MAX_VALUE,
                                streaming,
                                null,
                                null,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false,
                                true,
                                unassignedSplits)) {

            enumerator.start();

            // Partition discovery detects the dropped partition and calls handlePartitionsRemoved
            runPeriodicPartitionDiscovery(workExecutor);

            // Verify unassignedSplits no longer contains splits for the dropped partition
            SourceEnumeratorState state = enumerator.snapshotState(1L);
            List<SourceSplitBase> staleSplits =
                    state.getUnassignedSplits().stream()
                            .filter(
                                    split ->
                                            Objects.equals(
                                                    split.getTableBucket().getPartitionId(),
                                                    droppedPartitionId))
                            .collect(Collectors.toList());
            assertThat(staleSplits)
                    .as(
                            "Splits for dropped partition should be removed from "
                                    + "unassignedSplits to prevent stale assignment after failover")
                    .isEmpty();

            // Verify pendingSplitAssignment is also cleaned
            long stalePendingSplits =
                    enumerator.getPendingSplitAssignment().values().stream()
                            .flatMap(List::stream)
                            .filter(
                                    split ->
                                            Objects.equals(
                                                    split.getTableBucket().getPartitionId(),
                                                    droppedPartitionId))
                            .count();
            assertThat(stalePendingSplits)
                    .as(
                            "Splits for dropped partition should be removed from pendingSplitAssignment")
                    .isZero();

            // Register readers and verify no stale splits are assigned
            for (int i = 0; i < numSubtasks; i++) {
                registerReader(context, enumerator, i);
            }
            List<SourceSplitBase> allAssigned =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(allAssigned)
                    .as("No assigned split should belong to the dropped partition")
                    .noneMatch(
                            split ->
                                    Objects.equals(
                                            split.getTableBucket().getPartitionId(),
                                            droppedPartitionId));
        }
    }

    // ---------------------
    private FlinkSource<RowData> createStreamingSource(
            OffsetsInitializer startingOffsets, @Nullable LakeSource<LakeSplit> lakeSource) {
        return new FlinkSource<>(
                flussConf,
                defaultTablePath,
                ReadMode.HIGH_WATERMARK,
                false,
                true,
                DEFAULT_LOG_TABLE_SCHEMA.getRowType(),
                null,
                null,
                null,
                startingOffsets,
                new NoStoppingOffsetsInitializer(),
                Boundedness.CONTINUOUS_UNBOUNDED,
                0L,
                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                new RowDataDeserializationSchema(),
                null,
                streaming,
                null,
                lakeSource,
                LeaseContext.DEFAULT,
                false);
    }

    private void registerReader(
            MockSplitEnumeratorContext<SourceSplitBase> context,
            SplitEnumerator<SourceSplitBase, SourceEnumeratorState> enumerator,
            int readerId) {
        context.registerReader(new ReaderInfo(readerId, "location " + readerId));
        enumerator.addReader(readerId);
    }

    private Map<Integer, List<SourceSplitBase>> expectAssignments(
            FlinkSourceEnumerator enumerator, long tableId, Map<Long, String> partitionNameIds) {
        Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();
        for (Long partitionId : partitionNameIds.keySet()) {
            for (int i = 0; i < DEFAULT_BUCKET_NUM; i++) {
                TableBucket tableBucket = new TableBucket(tableId, partitionId, i);
                LogSplit logSplit =
                        new LogSplit(
                                tableBucket, partitionNameIds.get(partitionId), EARLIEST_OFFSET);
                int task = enumerator.getSplitOwner(logSplit);
                expectedAssignment.computeIfAbsent(task, k -> new ArrayList<>()).add(logSplit);
            }
        }
        return expectedAssignment;
    }

    private Map<Integer, List<SourceSplitBase>> expectAssignments(
            FlinkSourceEnumerator enumerator,
            long tableId,
            boolean hasPrimaryKey,
            Map<Long, String> partitionNameIds,
            List<PartitionInfo> lakePartitionInfos,
            Map<TableBucket, Integer> lakeSnapshotSplitsSplitIndex,
            Map<Long, String> expiredPartitions) {
        Map<Integer, List<SourceSplitBase>> expectedAssignment = new HashMap<>();

        // for partitions exist in Fluss when startup
        for (Long partitionId : partitionNameIds.keySet()) {
            for (int i = 0; i < DEFAULT_BUCKET_NUM; i++) {
                TableBucket tableBucket = new TableBucket(tableId, partitionId, i);
                List<SourceSplitBase> splits = new ArrayList<>();
                if (hasPrimaryKey) {
                    splits.add(
                            new LakeSnapshotAndFlussLogSplit(
                                    tableBucket,
                                    partitionNameIds.get(partitionId),
                                    null,
                                    EARLIEST_OFFSET,
                                    Long.MIN_VALUE));
                } else {
                    if (lakePartitionInfos.stream()
                            .map(PartitionInfo::getPartitionId)
                            .anyMatch(partitionId::equals)) {
                        splits.add(
                                new LakeSnapshotSplit(
                                        tableBucket,
                                        partitionNameIds.get(partitionId),
                                        new TestingLakeSplit(
                                                i,
                                                Collections.singletonList(
                                                        partitionNameIds.get(partitionId))),
                                        lakeSnapshotSplitsSplitIndex.get(tableBucket)));
                    } else {
                        splits.add(
                                new LogSplit(
                                        tableBucket,
                                        partitionNameIds.get(partitionId),
                                        EARLIEST_OFFSET));
                    }
                }
                splits.forEach(
                        split -> {
                            int task = enumerator.getSplitOwner(split);
                            expectedAssignment
                                    .computeIfAbsent(task, k -> new ArrayList<>())
                                    .add(split);
                        });
            }
        }

        // for partitions expired in Fluss but exists in lake
        for (PartitionInfo lakePartitionInfo : lakePartitionInfos) {
            Long partitionId = lakePartitionInfo.getPartitionId();
            if (!expiredPartitions.containsKey(partitionId)) {
                continue;
            }

            String lakePartitionName = lakePartitionInfo.getPartitionName();
            List<String> partitionValues =
                    lakePartitionInfo.getResolvedPartitionSpec().getPartitionValues();
            for (int i = 0; i < DEFAULT_BUCKET_NUM; i++) {
                TableBucket tableBucket =
                        new TableBucket(tableId, lakePartitionInfo.getPartitionId(), i);
                SourceSplitBase split =
                        new LakeSnapshotSplit(
                                tableBucket,
                                lakePartitionName,
                                new TestingLakeSplit(i, partitionValues),
                                lakeSnapshotSplitsSplitIndex.get(tableBucket));
                int task = enumerator.getSplitOwner(split);
                expectedAssignment.computeIfAbsent(task, k -> new ArrayList<>()).add(split);
            }
        }

        return expectedAssignment;
    }

    private void checkAssignmentIgnoreOrder(
            Map<Integer, List<SourceSplitBase>> actualAssignment,
            Map<Integer, List<SourceSplitBase>> expectedAssignment) {
        assertThat(actualAssignment).hasSameSizeAs(expectedAssignment);
        for (Map.Entry<Integer, List<SourceSplitBase>> actualSplitAssignEntry :
                actualAssignment.entrySet()) {
            List<SourceSplitBase> actualSplits =
                    expectedAssignment.get(actualSplitAssignEntry.getKey());
            List<SourceSplitBase> expectedSplits = actualSplitAssignEntry.getValue();
            assertThat(actualSplits).containsExactlyInAnyOrderElementsOf(expectedSplits);
        }
    }

    private void runPeriodicPartitionDiscovery(MockWorkExecutor workExecutor) throws Throwable {
        // Fetch potential topic descriptions
        workExecutor.runPeriodicCallable(PARTITION_DISCOVERY_CALLABLE_INDEX);
        // Initialize offsets for discovered partitions
        if (!workExecutor.getOneTimeCallables().isEmpty()) {
            workExecutor.runNextOneTimeCallable();
        }
    }

    private LogSplit genLogSplit(long tableId, int bucketId) {
        return new LogSplit(new TableBucket(tableId, bucketId), null, -2L);
    }

    private Map<Integer, List<SourceSplitBase>> getReadersAssignments(
            MockSplitEnumeratorContext<SourceSplitBase> context) {
        return getReadersAssignments(context, 0);
    }

    private Map<Integer, List<SourceSplitBase>> getReadersAssignments(
            MockSplitEnumeratorContext<SourceSplitBase> context, int startIndex) {
        List<SplitsAssignment<SourceSplitBase>> splitsAssignments =
                context.getSplitsAssignmentSequence();
        Map<Integer, List<SourceSplitBase>> assignment = new HashMap<>();
        for (int i = startIndex; i < splitsAssignments.size(); i++) {
            for (Map.Entry<Integer, List<SourceSplitBase>> splitAssignment :
                    splitsAssignments.get(i).assignment().entrySet()) {
                assignment
                        .computeIfAbsent(splitAssignment.getKey(), key -> new ArrayList<>())
                        .addAll(splitAssignment.getValue());
            }
        }
        return assignment;
    }

    private Map<Integer, List<SourceSplitBase>> getLastReadersAssignments(
            MockSplitEnumeratorContext<SourceSplitBase> context) {
        List<SplitsAssignment<SourceSplitBase>> splitsAssignments =
                context.getSplitsAssignmentSequence();
        // get the last one
        SplitsAssignment<SourceSplitBase> splitAssignment =
                splitsAssignments.get(splitsAssignments.size() - 1);
        return splitAssignment.assignment();
    }

    private Map<Integer, Integer> putRows(TablePath tablePath, int rowsNum) throws Exception {
        CompactedKeyEncoder keyEncoder =
                new CompactedKeyEncoder(
                        DEFAULT_PK_TABLE_SCHEMA.getRowType(),
                        DEFAULT_PK_TABLE_SCHEMA.getPrimaryKeyIndexes());
        HashBucketAssigner hashBucketAssigner = new HashBucketAssigner();
        Map<Integer, Integer> bucketRows = new HashMap<>();
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 0; i < rowsNum; i++) {
                InternalRow row = row(i, "v" + i);
                upsertWriter.upsert(row);

                byte[] key = keyEncoder.encodeKey(row);
                int bucketId = hashBucketAssigner.assignBucket(key, DEFAULT_BUCKET_NUM);

                bucketRows.merge(bucketId, 1, Integer::sum);
            }
            upsertWriter.flush();
        }
        return bucketRows;
    }

    // ==================== Per-Partition Bucket Count Tests ====================

    private static final int OLD_BUCKET_NUM = 2;
    private static final int NEW_BUCKET_NUM = 4;

    private static final TableDescriptor RESCALE_LOG_TABLE =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .column("id", DataTypes.INT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                    .distributedBy(OLD_BUCKET_NUM)
                    .partitionedBy("name")
                    .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, false)
                    .build();

    /**
     * Creates a partitioned log table, creates "old" partition, ALTERs bucket.num to {@link
     * #NEW_BUCKET_NUM}, creates "new" partition, writes rows to both. Returns [tablePath,
     * tableInfo, oldPartitionId, newPartitionId].
     */
    private Object[] setupRescaledPartitionedTable() throws Exception {
        TablePath tablePath =
                tableNames.tablePath(DEFAULT_DB, "rescale_split_" + System.nanoTime());
        createTable(tablePath, RESCALE_LOG_TABLE);
        PartitionSpec oldSpec = new PartitionSpec(Collections.singletonMap("name", "old"));
        PartitionSpec newSpec = new PartitionSpec(Collections.singletonMap("name", "new"));
        admin.createPartition(tablePath, oldSpec, false).get();
        writeRows(conn, tablePath, genRows(10, "old"), true);
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(TableChange.modifyBucketCount(NEW_BUCKET_NUM)),
                        false)
                .get();
        admin.createPartition(tablePath, newSpec, false).get();
        writeRows(conn, tablePath, genRows(20, "new"), true);
        List<PartitionInfo> infos = admin.listPartitionInfos(tablePath).get();
        PartitionInfo oldInfo =
                infos.stream().filter(i -> "old".equals(i.getPartitionName())).findFirst().get();
        PartitionInfo newInfo =
                infos.stream().filter(i -> "new".equals(i.getPartitionName())).findFirst().get();
        assertThat(oldInfo.getBucketCount()).isEqualTo(OLD_BUCKET_NUM);
        assertThat(newInfo.getBucketCount()).isEqualTo(NEW_BUCKET_NUM);
        return new Object[] {
            tablePath,
            admin.getTableInfo(tablePath).get(),
            oldInfo.getPartitionId(),
            newInfo.getPartitionId()
        };
    }

    private static List<InternalRow> genRows(int count, String partition) {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(row(i, partition));
        }
        return rows;
    }

    /**
     * Tests that {@link FlinkSourceEnumerator} generates splits using each partition's actual
     * bucket count after an ALTER bucket.num, in both streaming and batch modes.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFlussSplitsEnumeratePerPartitionBucketCount(boolean streaming) throws Throwable {
        Object[] ctx = setupRescaledPartitionedTable();
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(3);
                MockWorkExecutor workExecutor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                (TablePath) ctx[0],
                                flussConf,
                                false,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                streaming
                                        ? OffsetsInitializer.earliest()
                                        : OffsetsInitializer.full(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                streaming,
                                null,
                                null,
                                workExecutor,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            if (streaming) {
                runPeriodicPartitionDiscovery(workExecutor);
            } else {
                workExecutor.runNextOneTimeCallable();
            }
            for (int i = 0; i < 3; i++) {
                registerReader(context, enumerator, i);
            }
            long oldId = (long) ctx[2];
            long newId = (long) ctx[3];
            List<SourceSplitBase> splits =
                    getReadersAssignments(context).values().stream()
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
            assertThat(splits).allMatch(s -> s instanceof LogSplit);
            assertThat(
                            splits.stream()
                                    .filter(s -> s.getTableBucket().getPartitionId() == oldId)
                                    .map(s -> s.getTableBucket().getBucket())
                                    .collect(Collectors.toList()))
                    .containsExactlyInAnyOrder(0, 1);
            assertThat(
                            splits.stream()
                                    .filter(s -> s.getTableBucket().getPartitionId() == newId)
                                    .map(s -> s.getTableBucket().getBucket())
                                    .collect(Collectors.toList()))
                    .containsExactlyInAnyOrder(0, 1, 2, 3);
        }
    }

    /**
     * Tests that {@link TieringSplitGenerator} generates tiering splits using each partition's
     * actual bucket count after an ALTER bucket.num.
     */
    @Test
    void testTieringSplitsEnumeratePerPartitionBucketCount() throws Throwable {
        Object[] ctx = setupRescaledPartitionedTable();
        TableInfo tableInfo = (TableInfo) ctx[1];
        long oldPartitionId = (long) ctx[2];
        long newPartitionId = (long) ctx[3];
        List<TieringSplit> splits = new TieringSplitGenerator(admin).generateTableSplits(tableInfo);
        assertThat(
                        splits.stream()
                                .filter(s -> s.getTableBucket().getPartitionId() == oldPartitionId)
                                .map(s -> s.getTableBucket().getBucket())
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder(0, 1);
        assertThat(
                        splits.stream()
                                .filter(s -> s.getTableBucket().getPartitionId() == newPartitionId)
                                .map(s -> s.getTableBucket().getBucket())
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder(0, 1, 2, 3);
    }
}
