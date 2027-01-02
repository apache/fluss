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

package org.apache.fluss.client.table;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.MultiTableWriter;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.BucketRescaleException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.TooManyBucketsException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.GetTableStatsRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData.PartitionZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.writer.MultiTableWriteRecord.forAppend;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeMetadataRequest;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end IT case verifying that reads and writes route by the per-partition bucket count after
 * an ALTER TABLE ... SET ('bucket.num' = N): old partitions keep their original bucket count while
 * partitions created after the ALTER use the new count, and data written to each partition is read
 * back correctly through its own bucket range.
 */
class PartitionBucketCountRescaleITCase extends ClientToServerITCaseBase {

    private static final int OLD_BUCKET_NUM = 2;
    private static final int NEW_BUCKET_NUM = 4;
    private static final int RECORDS_PER_PARTITION = 12;
    private static final List<String> OLD_NEW_PARTITIONS = Arrays.asList("old", "new");

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testExplicitBucketCountPreservesTableDefault() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "partition_counts");
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(logSchema())
                        .distributedBy(8)
                        .partitionedBy("c")
                        .build()
                        .withReplicationFactor(1),
                true);

        // ClientToServerITCaseBase caps the bucket count at 30.
        admin.createPartition(path, newPartitionSpec("c", "r1"), 30, false).get();
        assertThat(admin.getTableInfo(path).get().getBucketCountEpoch()).isOne();
        admin.createPartition(path, newPartitionSpec("c", "r2"), 16, false).get();
        assertThat(admin.getTableInfo(path).get().getBucketCountEpoch()).isOne();
        admin.createPartition(path, newPartitionSpec("c", "r3"), 4, false).get();
        assertThat(admin.getTableInfo(path).get().getBucketCountEpoch()).isOne();
        admin.createPartition(path, newPartitionSpec("c", "r4"), false).get();
        TableInfo before = admin.getTableInfo(path).get();
        assertThat(before.getBucketCountEpoch()).isOne();
        assertThat(before.getNumBuckets()).isEqualTo(8);
        List<PartitionInfo> partitions = admin.listPartitionInfos(path).get();
        assertThat(bucketCountByName(partitions))
                .containsEntry("r1", 30)
                .containsEntry("r2", 16)
                .containsEntry("r3", 4)
                .containsEntry("r4", 8);

        alterBucketNum(path, 12);
        admin.createPartition(path, newPartitionSpec("c", "r5"), false).get();
        TableInfo after = admin.getTableInfo(path).get();
        assertThat(after.getBucketCountEpoch()).isEqualTo(2L);
        assertThat(after.getNumBuckets()).isEqualTo(12);
        List<PartitionInfo> updated = admin.listPartitionInfos(path).get();
        assertThat(updated).hasSize(5).containsAll(partitions);
        assertThat(bucketCountByName(updated)).containsEntry("r5", 12);
    }

    @Test
    void testExplicitBucketCountCheckedBeforeIgnoringDuplicate() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "partition_duplicates");
        createPartitionedTable(path, logSchema());
        PartitionSpec spec = newPartitionSpec("c", "old");
        admin.createPartition(path, spec, OLD_BUCKET_NUM, false).get();
        List<PartitionInfo> original = admin.listPartitionInfos(path).get();
        assertThat(original)
                .extracting(PartitionInfo::getBucketCount)
                .containsExactly(OLD_BUCKET_NUM);
        admin.createPartition(path, spec, NEW_BUCKET_NUM, true).get();
        assertThatThrownBy(() -> admin.createPartition(path, spec, NEW_BUCKET_NUM, false).get())
                .hasCauseInstanceOf(PartitionAlreadyExistsException.class);
        for (int count : new int[] {-1, 0}) {
            assertThatThrownBy(() -> admin.createPartition(path, spec, count, true).get())
                    .hasCauseInstanceOf(InvalidRequestException.class);
        }
        assertThatThrownBy(() -> admin.createPartition(path, spec, 31, true).get())
                .hasCauseInstanceOf(TooManyBucketsException.class);
        assertThat(admin.listPartitionInfos(path).get()).isEqualTo(original);
        assertThat(admin.getTableInfo(path).get().getBucketCountEpoch()).isZero();
    }

    @Test
    void testLogRoutingWithExplicitBucketCounts() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "explicit_log");
        createPartitionedTable(path, logSchema(), "a");
        List<PartitionInfo> partitions = createHotAndColdPartitions(path);
        Map<String, Long> ids = partitionIdByName(partitions);
        try (Table table = conn.getTable(path)) {
            long tableId = table.getTableInfo().getTableId();
            int key = keyForBucketThree(table);
            AppendWriter writer = table.newAppend().createWriter();
            for (int version = 0; version < 2; version++) {
                writer.append(row(key, "v" + version, "hot"));
                writer.append(row(key, "v" + version, "cold"));
            }
            writer.flush();
            assertThat(pollRecordCountPerBucket(table, partitions, 4))
                    .containsEntry(new TableBucket(tableId, ids.get("hot"), 3), 2)
                    .containsEntry(new TableBucket(tableId, ids.get("cold"), 0), 2);

            // Bucket 0 exists in both layouts. A legacy client omitting the count and a
            // client still using the table default must both be rejected by its leader.
            long hotId = ids.get("hot");
            int leader =
                    FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(new TableBucket(tableId, hotId, 0));
            TabletServerGateway gateway =
                    FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
            for (Integer count : Arrays.asList(null, OLD_BUCKET_NUM)) {
                GetTableStatsRequest request = new GetTableStatsRequest().setTableId(tableId);
                request.addBucketsReq().setPartitionId(hotId).setBucketId(0);
                if (count != null) {
                    request.getBucketsReqAt(0).setRoutingBucketCount(count);
                }
                assertThat(gateway.getTableStats(request).get().getBucketsRespAt(0).getErrorCode())
                        .isEqualTo(Errors.INVALID_BUCKET_ROUTING.code());
            }
        }
    }

    @Test
    void testIndexedTableRoutingWithExplicitBucketCounts() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "explicit_indexed");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("c", DataTypes.STRING())
                        .column("name", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .index("idx_name", "name")
                        .build();
        createPartitionedTable(path, schema, "a");
        Map<String, Long> ids = partitionIdByName(createHotAndColdPartitions(path));
        try (Table table = conn.getTable(path)) {
            long tableId = table.getTableInfo().getTableId();
            int key = keyForBucketThree(table);
            UpsertWriter writer = table.newUpsert().createWriter();
            InternalRow updated = row(key, 1, "hot", "updated");
            InternalRow control = row(key, 1, "cold", "control");
            writer.upsert(row(key, 1, "hot", "first")).get();
            assertThat(writer.upsert(control).get().getBucket())
                    .isEqualTo(new TableBucket(tableId, ids.get("cold"), 0));
            assertThat(writer.upsert(updated).get().getBucket())
                    .isEqualTo(new TableBucket(tableId, ids.get("hot"), 3));

            Lookuper prefix = table.newLookup().lookupBy("a", "c").createLookuper();
            Lookuper index = table.newLookup().lookupBy("name").createLookuper();
            assertThatRow(lookupRow(prefix, row(key, "hot")))
                    .withSchema(schema.getRowType())
                    .isEqualTo(updated);
            assertThatRow(lookupRow(index, row("updated")))
                    .withSchema(schema.getRowType())
                    .isEqualTo(updated);
            assertThat(lookupRow(index, row("first"))).isNull();

            writer.delete(updated).get();
            assertThat(lookupRow(index, row("updated"))).isNull();
            assertThatRow(lookupRow(table.newLookup().createLookuper(), row(key, 1, "cold")))
                    .withSchema(schema.getRowType())
                    .isEqualTo(control);
        }
    }

    private List<PartitionInfo> createHotAndColdPartitions(TablePath path) throws Exception {
        admin.createPartition(path, newPartitionSpec("c", "hot"), 4, false).get();
        admin.createPartition(path, newPartitionSpec("c", "cold"), 1, false).get();
        List<PartitionInfo> partitions = admin.listPartitionInfos(path).get();
        assertThat(bucketCountByName(partitions)).containsEntry("hot", 4).containsEntry("cold", 1);
        long tableId = admin.getTableInfo(path).get().getTableId();
        for (PartitionInfo partition : partitions) {
            FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(
                    tableId, partition.getPartitionId());
        }
        return partitions;
    }

    private static int keyForBucketThree(Table table) {
        BucketCalculator calculator = BucketCalculator.forBucketKeyRow(table.getTableInfo());
        return IntStream.range(0, 100)
                .filter(k -> calculator.getBucketId(calculator.encodeKey(row(k)), 4) == 3)
                .findFirst()
                .orElseThrow(AssertionError::new);
    }

    @Test
    void testDefaultIndexBucketCountSurvivesMainTableRescale() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "index_rescale");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("year", DataTypes.STRING())
                        .primaryKey("id", "year")
                        .index("idx_name", "name")
                        .build();
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        TableAssignment buckets =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(0))
                        .add(1, BucketAssignment.of(1))
                        .build();
        long tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTableWithIndexes(
                                path,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                TableDescriptor.builder()
                                        .schema(schema)
                                        .distributedBy(2, "id")
                                        .partitionedBy("year")
                                        .build()
                                        .withReplicationFactor(1),
                                null,
                                Collections.singletonMap("idx_name", buckets),
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        IndexRegistration index = zkClient.getIndexRegistrations(path, schema).get("idx_name");
        assertThat(index.getBucketCount()).isEqualTo(2);
        waitAllReplicasReady(index.getIndexTableId(), 2);
        admin.createPartition(path, newPartitionSpec("year", "2023"), false).get();
        long oldPartition = FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(path, 1).get("2023");
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            Lookuper reader = table.newLookup().lookupBy("name").createLookuper();
            writer.upsert(row(1, "Alice", "2023")).get(30, TimeUnit.SECONDS);
            assertIndexedRow(reader, schema, 1, "Alice", "2023");
            admin.alterTable(
                            path,
                            Collections.singletonList(TableChange.modifyBucketCount(5)),
                            false)
                    .get();
            assertThat(admin.getTableInfo(path).get().getNumBuckets()).isEqualTo(5);
            assertThat(
                            zkClient.getIndexRegistrations(path, schema)
                                    .get("idx_name")
                                    .getBucketCount())
                    .isEqualTo(2);
            admin.createPartition(path, newPartitionSpec("year", "2024"), false).get();
            long newPartition =
                    FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(path, 2).get("2024");
            assertThat(admin.listPartitionInfos(path).get())
                    .extracting(PartitionInfo::getBucketCount)
                    .containsExactlyInAnyOrder(2, 5);
            writer.upsert(row(2, "Bob", "2024")).get(30, TimeUnit.SECONDS);
            assertIndexedRow(reader, schema, 2, "Bob", "2024");

            for (int server = 0; server < 3; server++) {
                FLUSS_CLUSTER_EXTENSION.restartTabletServer(server, new Configuration());
                for (int bucket = 0; bucket < 5; bucket++) {
                    FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(
                            new TableBucket(tableId, newPartition, bucket));
                    if (bucket < 2) {
                        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(
                                new TableBucket(tableId, oldPartition, bucket));
                    }
                }
                waitAllReplicasReady(index.getIndexTableId(), 2);
            }
        }
        try (Connection fresh = ConnectionFactory.createConnection(clientConf);
                Table table = fresh.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            Lookuper reader = table.newLookup().lookupBy("name").createLookuper();
            writer.upsert(row(1, "Alice-updated", "2023"));
            writer.upsert(row(2, "Bob-updated", "2024"));
            writer.flush();
            assertIndexedRow(reader, schema, 1, "Alice-updated", "2023");
            assertIndexedRow(reader, schema, 2, "Bob-updated", "2024");
        }
        assertThat(zkClient.getIndexRegistrations(path, schema).get("idx_name").getBucketCount())
                .isEqualTo(2);
    }

    private static void assertIndexedRow(
            Lookuper reader, Schema schema, int id, String name, String year) throws Exception {
        List<InternalRow> rows = reader.lookup(row(name)).get(30, TimeUnit.SECONDS).getRowList();
        assertThat(rows).hasSize(1);
        assertThatRow(rows.get(0)).withSchema(schema.getRowType()).isEqualTo(row(id, name, year));
    }

    @Test
    void testCoordinatorReloadsLegacyPartitionCountAtEpochZero() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "legacy_restart_counts");
        createPartitionedTable(path, logSchema());
        admin.createPartition(path, newPartitionSpec("c", "old"), false).get();
        TableInfo tableInfo = admin.getTableInfo(path).get();
        assertThat(tableInfo.getBucketCountEpoch()).isZero();
        PartitionInfo partition = admin.listPartitionInfos(path).get().get(0);
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();

        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        String registration =
                String.format(
                        "{\"version\":1,\"table_id\":%d,\"partition_id\":%d}",
                        tableInfo.getTableId(), partition.getPartitionId());
        zkClient.getCuratorClient()
                .setData()
                .forPath(
                        PartitionZNode.path(path, partition.getPartitionName()),
                        registration.getBytes(StandardCharsets.UTF_8));
        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();

        AccessContextEvent<Integer> event =
                new AccessContextEvent<>(
                        context ->
                                context.getPartitionBucketCount(
                                        new TablePartition(
                                                tableInfo.getTableId(),
                                                partition.getPartitionId())));
        FLUSS_CLUSTER_EXTENSION
                .getCoordinatorServer()
                .getCoordinatorEventProcessor()
                .getCoordinatorEventManager()
                .put(event);
        assertThat(event.getResultFuture().get(30, TimeUnit.SECONDS)).isEqualTo(OLD_BUCKET_NUM);

        MetadataResponse response =
                FLUSS_CLUSTER_EXTENSION
                        .newCoordinatorClient()
                        .metadata(
                                makeMetadataRequest(
                                        null,
                                        Collections.singleton(
                                                PhysicalTablePath.of(
                                                        path, partition.getPartitionName())),
                                        null))
                        .get(30, TimeUnit.SECONDS);
        assertThat(response.getPartitionMetadatasList())
                .singleElement()
                .satisfies(
                        metadata -> {
                            assertThat(metadata.getPartitionId())
                                    .isEqualTo(partition.getPartitionId());
                            assertThat(metadata.hasBucketCount()).isTrue();
                            assertThat(metadata.getBucketCount()).isEqualTo(OLD_BUCKET_NUM);
                        });
    }

    @Test
    void testCoordinatorReloadsRegisteredPartitionCountsAfterRescale() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "rescale_restart_counts");
        createPartitionedTable(path, logSchema());
        List<PartitionInfo> partitions = setupOldNewPartitions(path);
        long tableId = admin.getTableInfo(path).get().getTableId();
        // The ZooKeeper registration can be visible before the coordinator processes it.
        retry(Duration.ofSeconds(30), () -> assertCoordinatorPartitionCounts(tableId, partitions));
        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        assertCoordinatorPartitionCounts(tableId, partitions);
    }

    private static void assertCoordinatorPartitionCounts(
            long tableId, List<PartitionInfo> partitions) throws Exception {
        AccessContextEvent<Map<String, Integer>> event =
                new AccessContextEvent<>(
                        context -> {
                            Map<String, Integer> counts = new HashMap<>();
                            for (PartitionInfo partition : partitions) {
                                counts.put(
                                        partition.getPartitionName(),
                                        context.getPartitionBucketCount(
                                                new TablePartition(
                                                        tableId, partition.getPartitionId())));
                            }
                            return counts;
                        });
        FLUSS_CLUSTER_EXTENSION
                .getCoordinatorServer()
                .getCoordinatorEventProcessor()
                .getCoordinatorEventManager()
                .put(event);
        assertThat(event.getResultFuture().get(30, TimeUnit.SECONDS))
                .containsEntry("old", OLD_BUCKET_NUM)
                .containsEntry("new", NEW_BUCKET_NUM);
    }

    @Test
    void testLogTableReadWriteAcrossRescale() throws Exception {
        // Write records to partitions with different bucket counts (old partition keeps
        // OLD_BUCKET_NUM, new partition uses NEW_BUCKET_NUM). Routing by the wrong (table-level)
        // count would miss rows when reading back each partition's own bucket range.

        TablePath tablePath = tableNames.tablePath("test_db_1", "test_rescale_log_table");
        Schema schema = logSchema();
        createPartitionedTable(tablePath, schema);
        List<PartitionInfo> partitionInfos = setupOldNewPartitions(tablePath);
        Map<String, Long> idByName = partitionIdByName(partitionInfos);

        // append RECORDS_PER_PARTITION rows to each partition
        Table table = conn.getTable(tablePath);
        AppendWriter appendWriter = table.newAppend().createWriter();
        Map<Long, List<InternalRow>> expectedByPartitionId = new HashMap<>();
        for (String partitionName : OLD_NEW_PARTITIONS) {
            long partitionId = idByName.get(partitionName);
            for (int j = 0; j < RECORDS_PER_PARTITION; j++) {
                InternalRow r = row(j, "v" + j, partitionName);
                appendWriter.append(r);
                expectedByPartitionId.computeIfAbsent(partitionId, k -> new ArrayList<>()).add(r);
            }
        }
        appendWriter.flush();

        // read back by subscribing EACH partition's own bucket range [0, bucketCount)
        Map<Long, List<InternalRow>> actualByPartitionId =
                scanAllBucketsPerPartition(table, partitionInfos);

        assertRowsPerPartition(schema.getRowType(), actualByPartitionId, expectedByPartitionId);
    }

    @Test
    void testPkTableReadPathsAcrossRescale() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_rescale_pk_read_paths");
        Schema schema = pkSchema("a", "c");
        createPartitionedTable(tablePath, schema);
        List<PartitionInfo> partitionInfos = setupOldNewPartitions(tablePath);
        Map<String, Long> idByName = partitionIdByName(partitionInfos);
        Map<String, Integer> bucketCountByName = bucketCountByName(partitionInfos);

        Table table = conn.getTable(tablePath);
        long tableId = table.getTableInfo().getTableId();
        upsertRowsToOldAndNew(table);

        // 1. Lookup: write routing N must equal lookup routing N per partition, otherwise the
        // lookup would hit the wrong bucket and miss the row.
        Lookuper lookuper = table.newLookup().createLookuper();
        for (String partitionName : OLD_NEW_PARTITIONS) {
            for (int j = 0; j < RECORDS_PER_PARTITION; j++) {
                InternalRow expected = row(j, "v" + j, partitionName);
                InternalRow looked = lookuper.lookup(row(j, partitionName)).get().getSingletonRow();
                assertThatRow(looked).withSchema(schema.getRowType()).isEqualTo(expected);
            }
        }

        // 2. PK stream read: LogScanner subscribes by per-partition bucket count. Each partition's
        // total polled records must equal the writes; if routing used the wrong count, the
        // subscribed bucket range would miss rows.
        Map<TableBucket, Integer> perBucketCount =
                pollRecordCountPerBucket(table, partitionInfos, 2 * RECORDS_PER_PARTITION);
        Map<Long, Integer> streamCountsPerPartition = new HashMap<>();
        perBucketCount.forEach(
                (tb, c) -> streamCountsPerPartition.merge(tb.getPartitionId(), c, Integer::sum));
        for (String partitionName : OLD_NEW_PARTITIONS) {
            assertThat(streamCountsPerPartition.get(idByName.get(partitionName)))
                    .as("PK stream count for partition %s", partitionName)
                    .isEqualTo(RECORDS_PER_PARTITION);
        }

        // 3. Batch read: for each partition, trigger a KV snapshot on every bucket, then scan back
        // per (partition, bucket) with BatchScanner using the partition's own bucket count.
        for (String partitionName : OLD_NEW_PARTITIONS) {
            long partitionId = idByName.get(partitionName);
            int bucketCount = bucketCountByName.get(partitionName);
            int partitionSum = 0;
            for (int bucketId = 0; bucketId < bucketCount; bucketId++) {
                TableBucket tb = new TableBucket(tableId, partitionId, bucketId);
                long snapshotId =
                        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tb).getSnapshotID();
                try (BatchScanner batchScanner =
                        table.newScan().createBatchScanner(tb, snapshotId)) {
                    while (true) {
                        CloseableIterator<InternalRow> it =
                                batchScanner.pollBatch(Duration.ofSeconds(10));
                        if (it == null) {
                            break;
                        }
                        try {
                            while (it.hasNext()) {
                                it.next();
                                partitionSum++;
                            }
                        } finally {
                            it.close();
                        }
                    }
                }
            }
            assertThat(partitionSum)
                    .as("PK batch count for partition %s", partitionName)
                    .isEqualTo(RECORDS_PER_PARTITION);
        }

        // 4. count(*) must use each partition's own bucket count, not the table-level count
        // (which would enumerate out-of-range buckets for old partitions and skew the total).
        assertThat(admin.getTableStats(tablePath).get().getRowCount())
                .isEqualTo(2L * RECORDS_PER_PARTITION);
    }

    @Test
    void testSameValueBucketNumAlterIsNoOp() throws Exception {
        // SET ('bucket.num' = currentValue) does not change the bucket layout, so it must not
        // advance bucketCountEpoch: legacy-client routing and historical lookup both read
        // epoch > 0 as evidence that mixed bucket layouts may exist.
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_same_value_bucket_num_alter");
        createPartitionedTable(tablePath, logSchema());

        TableInfo before = admin.getTableInfo(tablePath).get();
        assertThat(before.getNumBuckets()).isEqualTo(OLD_BUCKET_NUM);

        alterBucketNum(tablePath, OLD_BUCKET_NUM);

        TableInfo sameValued = admin.getTableInfo(tablePath).get();
        assertThat(sameValued.getNumBuckets()).isEqualTo(OLD_BUCKET_NUM);
        assertThat(sameValued.getBucketCountEpoch()).isEqualTo(before.getBucketCountEpoch());

        // A real rescale does advance the epoch, which also proves the assertions above observe a
        // value that actually moves.
        alterBucketNum(tablePath, NEW_BUCKET_NUM);

        TableInfo rescaled = admin.getTableInfo(tablePath).get();
        assertThat(rescaled.getNumBuckets()).isEqualTo(NEW_BUCKET_NUM);
        assertThat(rescaled.getBucketCountEpoch()).isGreaterThan(before.getBucketCountEpoch());

        // Repeating the ALTER at the new count is a no-op too, so the comparison is against the
        // current bucket count rather than the one the table was created with.
        alterBucketNum(tablePath, NEW_BUCKET_NUM);

        TableInfo after = admin.getTableInfo(tablePath).get();
        assertThat(after.getNumBuckets()).isEqualTo(NEW_BUCKET_NUM);
        assertThat(after.getBucketCountEpoch()).isEqualTo(rescaled.getBucketCountEpoch());
    }

    @Test
    void testBucketCountChangeCannotBeMixedWithPropertyChange() throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_mixed_bucket_and_property_alter");
        createPartitionedTable(tablePath, logSchema());

        assertThatThrownBy(
                        () ->
                                admin.alterTable(
                                                tablePath,
                                                Arrays.asList(
                                                        TableChange.modifyBucketCount(
                                                                NEW_BUCKET_NUM),
                                                        TableChange.set("custom-key", "value")),
                                                false)
                                        .get())
                .cause()
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("table properties, table schema, or table distribution");
        assertThat(admin.getTableInfo(tablePath).get().getNumBuckets()).isEqualTo(OLD_BUCKET_NUM);
    }

    @Test
    void testDynamicallyCreatedPartitionUsesPostAlterBucketCount() throws Exception {
        // A partition created dynamically by the WRITER after an ALTER must use the new bucket
        // count and be readable through that range.
        clientConf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED, true);
        conn.close();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();

        TablePath tablePath = tableNames.tablePath("test_db_1", "test_rescale_dynamic_create");
        Schema schema = logSchema();
        createPartitionedTable(tablePath, schema);
        alterBucketNum(tablePath, NEW_BUCKET_NUM);

        // write to a partition that does not exist yet; the writer creates it dynamically
        Table table = conn.getTable(tablePath);
        AppendWriter appendWriter = table.newAppend().createWriter();
        Map<Long, List<InternalRow>> expectedByPartitionId = new HashMap<>();
        List<InternalRow> expectedRows = new ArrayList<>();
        for (int j = 0; j < RECORDS_PER_PARTITION; j++) {
            InternalRow r = row(j, "v" + j, "auto");
            appendWriter.append(r);
            expectedRows.add(r);
        }
        appendWriter.flush();

        // the dynamically created partition carries the post-ALTER bucket count
        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(tablePath).get();
        PartitionInfo autoPartition =
                partitionInfos.stream()
                        .filter(p -> "auto".equals(p.getPartitionName()))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("dynamic partition was not created"));
        assertThat(autoPartition.getBucketCount()).isEqualTo(NEW_BUCKET_NUM);
        expectedByPartitionId.put(autoPartition.getPartitionId(), expectedRows);

        // all rows are readable through the partition's own bucket range
        Map<Long, List<InternalRow>> actualByPartitionId =
                scanAllBucketsPerPartition(table, Collections.singletonList(autoPartition));
        assertRowsPerPartition(schema.getRowType(), actualByPartitionId, expectedByPartitionId);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, NEW_BUCKET_NUM})
    void testExplicitBucketUsesDynamicPartitionLayoutAfterAlter(int newCount) throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "explicit_bucket_dynamic_rescale");
        createPartitionedTable(path, logSchema());
        admin.createPartition(path, newPartitionSpec("c", "old"), false).get();
        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED, true);
        try (Connection writerConnection = ConnectionFactory.createConnection(writerConf);
                Table table = conn.getTable(path);
                MultiTableWriter writer =
                        writerConnection.getMultiTable().newMultiTableWrite().createWriter()) {
            TableInfo info = table.getTableInfo();
            int schemaId = info.getSchemaId();
            // Warm the writer's table state before another client changes the default.
            writer.write(forAppend(path, row(1, "old", "old"), schemaId, 1)).get();
            alterBucketNum(path, newCount);

            int newBucket = newCount - 1;
            writer.write(forAppend(path, row(2, "new", "auto"), schemaId, newBucket)).get();
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    forAppend(
                                                            path,
                                                            row(3, "invalid", "auto"),
                                                            schemaId,
                                                            newCount))
                                            .get())
                    .rootCause()
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("out of range");
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    forAppend(
                                                            path,
                                                            row(4, "invalid", "old"),
                                                            schemaId,
                                                            OLD_BUCKET_NUM))
                                            .get())
                    .rootCause()
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("out of range");

            List<PartitionInfo> partitions = admin.listPartitionInfos(path).get();
            Map<String, Long> ids = partitionIdByName(partitions);
            assertThat(bucketCountByName(partitions))
                    .containsEntry("old", OLD_BUCKET_NUM)
                    .containsEntry("auto", newCount);
            assertThat(pollRecordCountPerBucket(table, partitions, 2))
                    .containsEntry(new TableBucket(info.getTableId(), ids.get("old"), 1), 1)
                    .containsEntry(
                            new TableBucket(info.getTableId(), ids.get("auto"), newBucket), 1);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, NEW_BUCKET_NUM})
    void testStaleTableHandleWritesToDynamicallyCreatedPartitionAfterAlter(int newBucketCount)
            throws Exception {
        // Old writers hold a stale table-level bucket count; new partitions must route by
        // their actual (post-ALTER) count, otherwise lookups miss.
        clientConf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED, true);
        conn.close();
        conn = ConnectionFactory.createConnection(clientConf);
        admin = conn.getAdmin();

        TablePath tablePath = tableNames.tablePath("test_db_1", "test_rescale_stale_handle");
        Schema schema = pkSchema("a", "c");
        createPartitionedTable(tablePath, schema);

        // open the handle BEFORE the ALTER, then rescale on the server side
        Table staleTable = conn.getTable(tablePath);
        UpsertWriter upsertWriter = staleTable.newUpsert().createWriter();
        alterBucketNum(tablePath, newBucketCount);

        // Retry failed records with the same writer before sending the next version, so
        // application-level retries preserve each key's update order.
        for (int version = 1; version <= 2; version++) {
            List<CompletableFuture<UpsertResult>> futures = new ArrayList<>();
            for (int key = 0; key < RECORDS_PER_PARTITION; key++) {
                futures.add(upsertWriter.upsert(row(key, "v" + version, "auto")));
            }
            upsertWriter.flush();
            for (int key = 0; key < RECORDS_PER_PARTITION; key++) {
                try {
                    futures.get(key).get();
                } catch (ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(BucketRescaleException.class);
                    upsertWriter.upsert(row(key, "v" + version, "auto")).get();
                }
            }
        }

        // the dynamically created partition carries the post-ALTER bucket count
        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(tablePath).get();
        assertThat(bucketCountByName(partitionInfos)).containsEntry("auto", newBucketCount);

        // Every key retains its latest version after application-level retries.
        Lookuper lookuper = staleTable.newLookup().createLookuper();
        for (int j = 0; j < RECORDS_PER_PARTITION; j++) {
            InternalRow expected = row(j, "v2", "auto");
            InternalRow looked = lookuper.lookup(row(j, "auto")).get().getSingletonRow();
            assertThatRow(looked).withSchema(schema.getRowType()).isEqualTo(expected);
        }
    }

    @Test
    void testPrefixLookupAcrossPartitionsWithDifferentBucketCounts() throws Exception {
        // Prefix lookup must resolve the bucket with the correct per-partition count; a mismatch
        // would query the wrong bucket and miss rows.
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_rescale_prefix_lookup");
        Schema schema = pkSchema("a", "b", "c");
        createPartitionedTable(tablePath, schema, "a");
        setupOldNewPartitions(tablePath);

        int aCardinality = 8;
        int bPerA = 3;
        Table table = conn.getTable(tablePath);
        UpsertWriter upsertWriter = table.newUpsert().createWriter();
        for (String partitionName : OLD_NEW_PARTITIONS) {
            for (int a = 0; a < aCardinality; a++) {
                for (int k = 0; k < bPerA; k++) {
                    upsertWriter.upsert(row(a, "b" + k, partitionName));
                }
            }
        }
        upsertWriter.flush();

        Lookuper prefixLookuper =
                table.newLookup().lookupBy(Arrays.asList("a", "c")).createLookuper();
        for (String partitionName : OLD_NEW_PARTITIONS) {
            for (int a = 0; a < aCardinality; a++) {
                List<InternalRow> rows =
                        prefixLookuper.lookup(row(a, partitionName)).get().getRowList();
                assertThat(rows)
                        .as("prefix (a=%d, c=%s) should return %d rows", a, partitionName, bPerA)
                        .hasSize(bPerA);
            }
        }
    }

    // ==================== helpers ====================

    private static Schema logSchema() {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .column("b", DataTypes.STRING())
                .column("c", DataTypes.STRING())
                .build();
    }

    private static Schema pkSchema(String... primaryKeys) {
        return Schema.newBuilder()
                .column("a", DataTypes.INT())
                .column("b", DataTypes.STRING())
                .column("c", DataTypes.STRING())
                .primaryKey(primaryKeys)
                .build();
    }

    /** Creates a table partitioned by "c" with OLD_BUCKET_NUM buckets and given bucket keys. */
    private void createPartitionedTable(TablePath tablePath, Schema schema, String... bucketKeys)
            throws Exception {
        createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(OLD_BUCKET_NUM, bucketKeys)
                        .partitionedBy("c")
                        .build(),
                true);
    }

    /**
     * Creates the "old" partition, ALTERs bucket.num to NEW_BUCKET_NUM, creates the "new"
     * partition, and asserts the reported per-partition bucket counts.
     */
    private List<PartitionInfo> setupOldNewPartitions(TablePath tablePath) throws Exception {
        // old partition (created before ALTER -> OLD_BUCKET_NUM buckets)
        admin.createPartition(tablePath, newPartitionSpec("c", "old"), false).get();
        alterBucketNum(tablePath, NEW_BUCKET_NUM);
        // new partition (created after ALTER -> NEW_BUCKET_NUM buckets)
        admin.createPartition(tablePath, newPartitionSpec("c", "new"), false).get();

        List<PartitionInfo> partitionInfos = admin.listPartitionInfos(tablePath).get();
        assertThat(bucketCountByName(partitionInfos))
                .containsEntry("old", OLD_BUCKET_NUM)
                .containsEntry("new", NEW_BUCKET_NUM);
        return partitionInfos;
    }

    /** Upserts RECORDS_PER_PARTITION rows (j, "v"+j, partition) into "old" and "new". */
    private static void upsertRowsToOldAndNew(Table table) throws Exception {
        UpsertWriter upsertWriter = table.newUpsert().createWriter();
        for (String partitionName : OLD_NEW_PARTITIONS) {
            for (int j = 0; j < RECORDS_PER_PARTITION; j++) {
                upsertWriter.upsert(row(j, "v" + j, partitionName));
            }
        }
        upsertWriter.flush();
    }

    private void alterBucketNum(TablePath tablePath, int newBucketNum) throws Exception {
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(TableChange.modifyBucketCount(newBucketNum)),
                        false)
                .get();
    }

    private static Map<String, Integer> bucketCountByName(List<PartitionInfo> partitionInfos) {
        Map<String, Integer> map = new HashMap<>();
        for (PartitionInfo p : partitionInfos) {
            map.put(p.getPartitionName(), p.getBucketCount());
        }
        return map;
    }

    private static Map<String, Long> partitionIdByName(List<PartitionInfo> partitionInfos) {
        Map<String, Long> map = new HashMap<>();
        for (PartitionInfo p : partitionInfos) {
            map.put(p.getPartitionName(), p.getPartitionId());
        }
        return map;
    }

    private static void subscribeAllBuckets(
            LogScanner logScanner, List<PartitionInfo> partitionInfos) {
        for (PartitionInfo partitionInfo : partitionInfos) {
            for (int bucketId = 0; bucketId < partitionInfo.getBucketCount(); bucketId++) {
                logScanner.subscribeFromBeginning(partitionInfo.getPartitionId(), bucketId);
            }
        }
    }

    /**
     * Subscribes every bucket of every partition using that partition's own bucket count and polls
     * until {@code expectedTotal} records arrive, returning the record count per bucket. If write
     * routing used the wrong (table-level) bucket count for a partition, the scan of its real
     * bucket range would miss rows and the expected count would never be reached.
     */
    private static Map<TableBucket, Integer> pollRecordCountPerBucket(
            Table table, List<PartitionInfo> partitionInfos, int expectedTotal) throws Exception {
        Map<TableBucket, Integer> perBucketCount = new HashMap<>();
        int scanned = 0;
        try (LogScanner logScanner = table.newScan().createLogScanner()) {
            subscribeAllBuckets(logScanner, partitionInfos);
            long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
            while (scanned < expectedTotal && System.currentTimeMillis() < deadline) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (TableBucket scanBucket : scanRecords.buckets()) {
                    int c = 0;
                    for (ScanRecord ignored : scanRecords.records(scanBucket)) {
                        c++;
                    }
                    perBucketCount.merge(scanBucket, c, Integer::sum);
                    scanned += c;
                }
            }
        }
        assertThat(scanned).isEqualTo(expectedTotal);
        return perBucketCount;
    }

    /**
     * Subscribes every bucket of every partition using that partition's own bucket count and
     * collects all rows grouped by partition id. If write routing used the wrong (table-level)
     * bucket count for a partition, the scan of its real bucket range would miss rows and the
     * expected count would never be reached.
     */
    private static Map<Long, List<InternalRow>> scanAllBucketsPerPartition(
            Table table, List<PartitionInfo> partitionInfos) throws Exception {
        int totalExpected = partitionInfos.size() * RECORDS_PER_PARTITION;
        Map<Long, List<InternalRow>> actual = new HashMap<>();
        int scanned = 0;
        try (LogScanner logScanner = table.newScan().createLogScanner()) {
            subscribeAllBuckets(logScanner, partitionInfos);
            long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
            while (scanned < totalExpected && System.currentTimeMillis() < deadline) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (TableBucket scanBucket : scanRecords.buckets()) {
                    for (ScanRecord record : scanRecords.records(scanBucket)) {
                        actual.computeIfAbsent(scanBucket.getPartitionId(), k -> new ArrayList<>())
                                .add(record.getRow());
                    }
                }
                scanned += scanRecords.count();
            }
        }
        assertThat(scanned).isEqualTo(totalExpected);
        return actual;
    }

    private static void assertRowsPerPartition(
            RowType rowType,
            Map<Long, List<InternalRow>> actual,
            Map<Long, List<InternalRow>> expected) {
        assertThat(actual.keySet()).isEqualTo(expected.keySet());
        for (Map.Entry<Long, List<InternalRow>> entry : expected.entrySet()) {
            List<InternalRow> actualRows = actual.get(entry.getKey());
            List<InternalRow> expectedRows = entry.getValue();
            // rows from different buckets of the same partition may interleave, so compare as a
            // multiset: same size and same elements regardless of order.
            assertThat(actualRows).hasSameSizeAs(expectedRows);
            for (InternalRow expectedRow : expectedRows) {
                boolean found =
                        actualRows.stream()
                                .anyMatch(
                                        a -> {
                                            try {
                                                assertThatRow(a)
                                                        .withSchema(rowType)
                                                        .isEqualTo(expectedRow);
                                                return true;
                                            } catch (AssertionError e) {
                                                return false;
                                            }
                                        });
                assertThat(found)
                        .as("expected row %s present in partition rows", expectedRow)
                        .isTrue();
            }
        }
    }
}
