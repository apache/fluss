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

import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.initializer.NoStoppingOffsetsInitializer;
import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.source.FlinkSource;
import org.apache.fluss.flink.source.deserializer.RowDataDeserializationSchema;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.source.state.SourceEnumeratorState;
import org.apache.fluss.flink.tiering.source.TieringTestBase;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.coordinator.LakeTableHelper;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.PartitionUtils;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.mocks.MockSplitEnumeratorContext;
import org.apache.flink.table.data.RowData;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.utils.FlinkTestBase.createPartitions;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests split discovery with the shared historical partition in a lake-enabled cluster. */
class FlinkSourceEnumeratorLakeTest extends TieringTestBase {

    private static final long DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS = 10000L;

    @ParameterizedTest
    @CsvSource({"true, true", "false, true", "false, false"})
    void testGroupOffsetsWithHistoricalPartitionEnabled(boolean hasPrimaryKey, boolean streaming)
            throws Throwable {
        TableDescriptor descriptor =
                TableDescriptor.builder(DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE, 1)
                        .build();
        long tableId = createPartitionedTable(defaultTablePath, descriptor);
        Map<String, Long> partitions =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(defaultTablePath, 2);
        assertThat(partitions).containsKey(PartitionUtils.HISTORICAL_PARTITION_VALUE);

        String groupId = tableNames.tableName("historical-offsets");
        Map<TableBucket, OffsetMetadata> committed = new HashMap<>();
        Map<TableBucket, Long> expected = new HashMap<>();
        for (Map.Entry<String, Long> partition : partitions.entrySet()) {
            boolean historical =
                    PartitionUtils.HISTORICAL_PARTITION_VALUE.equals(partition.getKey());
            if (!streaming && historical) {
                // Only streaming discovery includes the historical partition.
                continue;
            }
            if (!streaming) {
                // Batch scans fetch the stopping offsets from the bucket leaders.
                FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partition.getValue());
            }
            long offset = historical ? 42L : 7L;
            TableBucket first = new TableBucket(tableId, partition.getValue(), 0);
            committed.put(first, new OffsetMetadata(offset));
            expected.put(first, offset);
            for (int bucket = 1; bucket < DEFAULT_BUCKET_NUM; bucket++) {
                expected.put(
                        new TableBucket(tableId, partition.getValue(), bucket), EARLIEST_OFFSET);
            }
        }
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(admin.alterConsumerGroupOffsets(groupId, committed).all())
                                .succeedsWithin(Duration.ofSeconds(10)));

        // The base table only supports group offsets in streaming mode. Its $changelog
        // source reads log splits in both streaming and batch mode.
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                clientConf,
                                hasPrimaryKey,
                                true,
                                context,
                                OffsetsInitializer.committed(groupId),
                                0L,
                                streaming,
                                null,
                                null,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            registerReader(context, enumerator, 0);
            if (streaming) {
                context.runNextOneTimeCallable(); // discover partitions
            }
            context.runNextOneTimeCallable(); // initialize splits
            List<SourceSplitBase> splits = assignedSplits(context);
            assertThat(splits)
                    .extracting(split -> split.asLogSplit().getStoppingOffset())
                    .containsOnly(streaming ? Optional.empty() : Optional.of(0L));
            Map<TableBucket, Long> actual =
                    splits.stream()
                            .collect(
                                    Collectors.toMap(
                                            SourceSplitBase::getTableBucket,
                                            split -> split.asLogSplit().getStartingOffset()));
            assertThat(actual).isEqualTo(expected);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartitionFilterRetainsHistoricalPartitionAcrossDiscoveryAndRestore(boolean primaryKey)
            throws Throwable {
        TableDescriptor descriptor =
                TableDescriptor.builder(
                                primaryKey
                                        ? DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR
                                        : DEFAULT_AUTO_PARTITIONED_LOG_TABLE_DESCRIPTOR)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .build();
        long tableId = createPartitionedTable(defaultTablePath, descriptor);
        Map<String, Long> partitionIds =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(
                        defaultTablePath,
                        ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue() + 1);
        String historicalName = PartitionUtils.HISTORICAL_PARTITION_VALUE;
        Long historicalId = partitionIds.get(historicalName);

        assertThat(historicalId).isNotNull();

        TableInfo tableInfo = admin.getTableInfo(defaultTablePath).get();
        Predicate predicate =
                new PredicateBuilder(PartitionUtils.partitionRowType(tableInfo))
                        .in(
                                0,
                                Arrays.asList(
                                        BinaryString.fromString("newPartition"),
                                        BinaryString.fromString("restoredPartition")));
        SourceEnumeratorState checkpoint;
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                MockWorkExecutor executor = new MockWorkExecutor(context);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                clientConf,
                                primaryKey,
                                true,
                                context,
                                Collections.emptySet(),
                                Collections.emptyMap(),
                                null,
                                OffsetsInitializer.earliest(),
                                DEFAULT_SCAN_PARTITION_DISCOVERY_INTERVAL_MS,
                                true,
                                predicate,
                                null,
                                executor,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            registerReader(context, enumerator, 0);
            runPeriodicPartitionDiscovery(executor);

            assertThat(assignedSplits(context))
                    .hasSize(DEFAULT_BUCKET_NUM)
                    .allSatisfy(
                            split -> {
                                assertThat(split.getPartitionName()).isEqualTo(historicalName);
                                assertThat(split.getTableBucket().getPartitionId())
                                        .isEqualTo(historicalId);
                            });

            runPeriodicPartitionDiscovery(executor);

            assertThat(context.getSentSourceEvent()).isEmpty();
            assertThat(assignedSplits(context)).hasSize(DEFAULT_BUCKET_NUM);

            createPartitions(
                    FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                    defaultTablePath,
                    Collections.singletonList("newPartition"));
            runPeriodicPartitionDiscovery(executor);

            assertThat(assignedSplits(context)).hasSize(2 * DEFAULT_BUCKET_NUM);

            checkpoint = enumerator.snapshotState(1L);
            assertThat(checkpoint.getAssignedPartitions())
                    .containsEntry(historicalId, historicalName);
            assertThat(checkpoint.getAssignedBuckets())
                    .contains(new TableBucket(tableId, historicalId, 0));
        }

        Map<Long, String> partitionsAfterCheckpoint =
                createPartitions(
                        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                        defaultTablePath,
                        Arrays.asList("restoredPartition", "prunedPartition"));
        long restoredPartitionId =
                partitionsAfterCheckpoint.entrySet().stream()
                        .filter(entry -> entry.getValue().equals("restoredPartition"))
                        .mapToLong(Map.Entry::getKey)
                        .findFirst()
                        .getAsLong();

        FlinkSource<RowData> source =
                new FlinkSource<>(
                        clientConf,
                        defaultTablePath,
                        ReadMode.HIGH_WATERMARK,
                        primaryKey,
                        true,
                        tableInfo.getRowType(),
                        null,
                        null,
                        null,
                        OffsetsInitializer.earliest(),
                        new NoStoppingOffsetsInitializer(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        0L,
                        FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                        new RowDataDeserializationSchema(),
                        null,
                        true,
                        predicate,
                        null,
                        LeaseContext.DEFAULT,
                        false);
        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                SplitEnumerator<SourceSplitBase, SourceEnumeratorState> restored =
                        source.restoreEnumerator(context, checkpoint)) {
            restored.start();
            registerReader(context, restored, 0);
            context.runNextOneTimeCallable();
            context.runNextOneTimeCallable();

            assertThat(context.getSentSourceEvent()).isEmpty();
            assertThat(assignedSplits(context))
                    .hasSize(DEFAULT_BUCKET_NUM)
                    .allSatisfy(
                            split -> {
                                assertThat(split.getPartitionName()).isEqualTo("restoredPartition");
                                assertThat(split.getTableBucket().getPartitionId())
                                        .isEqualTo(restoredPartitionId);
                                assertThat(split.asLogSplit().getStartingOffset())
                                        .isEqualTo(EARLIEST_OFFSET);
                            });

            Map<Long, String> expectedPartitions =
                    new HashMap<>(checkpoint.getAssignedPartitions());
            expectedPartitions.put(restoredPartitionId, "restoredPartition");
            SourceEnumeratorState restoredState = restored.snapshotState(2L);

            assertThat(restoredState.getAssignedPartitions())
                    .containsExactlyInAnyOrderEntriesOf(expectedPartitions);
            assertThat(restoredState.getAssignedBuckets())
                    .hasSize(3 * DEFAULT_BUCKET_NUM)
                    .containsAll(checkpoint.getAssignedBuckets());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPrimaryKeyFullModeWithHistoricalPartitionPruning(boolean hasLakeSplits)
            throws Throwable {
        TableDescriptor descriptor =
                TableDescriptor.builder(DEFAULT_AUTO_PARTITIONED_PK_TABLE_DESCRIPTOR)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .build();
        long tableId = createPartitionedTable(defaultTablePath, descriptor);

        FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(
                defaultTablePath,
                ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue() + 1);

        TableInfo tableInfo = admin.getTableInfo(defaultTablePath).get();
        PartitionInfo active = admin.listPartitionInfos(defaultTablePath).get().get(0);
        PartitionInfo historical =
                admin.listPartitionInfos(defaultTablePath, true).get().stream()
                        .filter(
                                partition ->
                                        partition
                                                .getPartitionName()
                                                .equals(PartitionUtils.HISTORICAL_PARTITION_VALUE))
                        .findFirst()
                        .get();

        String expiredName = "expiredPartition";
        List<Object> matchingValues =
                hasLakeSplits
                        ? Arrays.asList(
                                BinaryString.fromString(active.getPartitionName()),
                                BinaryString.fromString(expiredName))
                        : Collections.singletonList(BinaryString.fromString(expiredName));
        Predicate predicate =
                new PredicateBuilder(PartitionUtils.partitionRowType(tableInfo))
                        .in(0, matchingValues);

        Map<TableBucket, Long> snapshotOffsets = new HashMap<>();
        for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
            snapshotOffsets.put(new TableBucket(tableId, active.getPartitionId(), bucket), 20L);
        }
        // Other historical buckets have no snapshot offset and must start from earliest.
        snapshotOffsets.put(new TableBucket(tableId, historical.getPartitionId(), 0), 50L);
        LakeTableHelper.registerLakeTableSnapshotV1(
                FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                tableId,
                new LakeTableSnapshot(1L, snapshotOffsets));
        PartitionInfo expired =
                new PartitionInfo(
                        -1L,
                        ResolvedPartitionSpec.fromPartitionValue(
                                tableInfo.getPartitionKeys().get(0), expiredName),
                        null,
                        DEFAULT_BUCKET_NUM);
        TestingLakeSource lakeSource =
                new TestingLakeSource(
                        DEFAULT_BUCKET_NUM,
                        hasLakeSplits ? Arrays.asList(active, expired) : Collections.emptyList());

        try (MockSplitEnumeratorContext<SourceSplitBase> context =
                        new MockSplitEnumeratorContext<>(1);
                FlinkSourceEnumerator enumerator =
                        new FlinkSourceEnumerator(
                                defaultTablePath,
                                clientConf,
                                true,
                                true,
                                context,
                                OffsetsInitializer.full(),
                                0L,
                                true,
                                predicate,
                                lakeSource,
                                LeaseContext.DEFAULT,
                                false)) {
            enumerator.start();
            registerReader(context, enumerator, 0);
            context.runNextOneTimeCallable();
            List<SourceSplitBase> splits = assignedSplits(context);

            assertThat(splits).hasSize((hasLakeSplits ? 2 : 1) * DEFAULT_BUCKET_NUM);
            assertThat(splits)
                    .allSatisfy(
                            split -> {
                                assertThat(split).isInstanceOf(LakeSnapshotAndFlussLogSplit.class);
                                LakeSnapshotAndFlussLogSplit hybrid =
                                        (LakeSnapshotAndFlussLogSplit) split;
                                boolean isHistorical =
                                        split.getPartitionName()
                                                .equals(PartitionUtils.HISTORICAL_PARTITION_VALUE);

                                assertThat(split.getTableBucket().getPartitionId())
                                        .isEqualTo(
                                                isHistorical
                                                        ? historical.getPartitionId()
                                                        : active.getPartitionId());
                                assertThat(hybrid.getStartingOffset())
                                        .isEqualTo(
                                                snapshotOffsets.getOrDefault(
                                                        split.getTableBucket(), EARLIEST_OFFSET));
                                assertThat(hybrid.isLakeSplitFinished()).isEqualTo(!hasLakeSplits);

                                if (hasLakeSplits) {
                                    assertThat(hybrid.getLakeSplits())
                                            .singleElement()
                                            .satisfies(
                                                    lakeSplit -> {
                                                        assertThat(lakeSplit.bucket())
                                                                .isEqualTo(
                                                                        split.getTableBucket()
                                                                                .getBucket());
                                                        assertThat(lakeSplit.partition())
                                                                .containsExactly(
                                                                        isHistorical
                                                                                ? expiredName
                                                                                : active
                                                                                        .getPartitionName());
                                                    });
                                } else {
                                    assertThat(hybrid.getLakeSplits()).isNull();
                                    assertThat(isHistorical).isTrue();
                                }
                            });
            assertThat(context.getSentSourceEvent()).isEmpty();
        }
    }

    private static void runPeriodicPartitionDiscovery(MockWorkExecutor executor) throws Throwable {
        executor.runPeriodicCallable(0);
        if (!executor.getOneTimeCallables().isEmpty()) {
            executor.runNextOneTimeCallable();
        }
    }

    private static void registerReader(
            MockSplitEnumeratorContext<SourceSplitBase> context,
            SplitEnumerator<SourceSplitBase, SourceEnumeratorState> enumerator,
            int readerId) {
        context.registerReader(new ReaderInfo(readerId, "localhost"));
        enumerator.addReader(readerId);
    }

    private static List<SourceSplitBase> assignedSplits(
            MockSplitEnumeratorContext<SourceSplitBase> context) {
        return context.getSplitsAssignmentSequence().stream()
                .flatMap(assignment -> assignment.assignment().get(0).stream())
                .collect(Collectors.toList());
    }
}
