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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.admin.KvSnapshotLease;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLogSplit;
import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareLogSplitScanner;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.write.HashBucketAssigner;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SortedRecordReader;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.coordinator.lease.KvSnapshotLeaseHandler;
import org.apache.fluss.server.coordinator.lease.KvSnapshotLeaseMetadataManager;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.lease.KvSnapshotTableLease;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.fluss.client.table.scanner.batch.BatchScanUtils.collectRows;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT Case for {@link BatchScanner}. */
class BatchScannerITCase extends ClientToServerITCaseBase {

    private static final int DEFAULT_BUCKET_NUM = 3;

    private static final Schema DEFAULT_SCHEMA =
            Schema.newBuilder()
                    .primaryKey("id")
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .build();

    private static final TableDescriptor DEFAULT_TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(DEFAULT_SCHEMA)
                    .distributedBy(DEFAULT_BUCKET_NUM, "id")
                    .build();

    private static final CompactedKeyEncoder DEFAULT_KEY_ENCODER =
            new CompactedKeyEncoder(
                    DEFAULT_SCHEMA.getRowType(), DEFAULT_SCHEMA.getPrimaryKeyIndexes());

    private static final HashBucketAssigner DEFAULT_BUCKET_ASSIGNER = new HashBucketAssigner();

    private static final String DEFAULT_DB = "test-snapshot-scan-db";

    private final TestTableNames tableNames = new TestTableNames();

    private RemoteFileDownloader remoteFileDownloader;

    @BeforeEach
    protected void setup() throws Exception {
        super.setup();
        remoteFileDownloader = new RemoteFileDownloader(1);
    }

    @AfterEach
    protected void teardown() throws Exception {
        if (remoteFileDownloader != null) {
            remoteFileDownloader.close();
            remoteFileDownloader = null;
        }
        super.teardown();
    }

    @ParameterizedTest
    @EnumSource(ScannerType.class)
    void testDroppedPartition(ScannerType type) throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_dropped_partition");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("dt", DataTypes.STRING())
                                                .primaryKey("id", "dt")
                                                .build())
                                .distributedBy(1, "id")
                                .partitionedBy("dt")
                                .build(),
                        false);
        admin.createPartition(tablePath, newPartitionSpec("dt", "p1"), false).get();
        long partitionId = admin.listPartitionInfos(tablePath).get().get(0).getPartitionId();
        TableBucket bucket = new TableBucket(tableId, partitionId, 0);
        try (Table table = conn.getTable(tablePath);
                BatchScanner scanner = createScanner(type, table, bucket)) {
            admin.dropPartition(tablePath, newPartitionSpec("dt", "p1"), false).get();
            assertThatThrownBy(
                            () -> {
                                long start = System.nanoTime();
                                while (System.nanoTime() - start
                                        < Duration.ofSeconds(10).toNanos()) {
                                    try (CloseableIterator<InternalRow> batch =
                                            scanner.pollBatch(Duration.ofMillis(200))) {
                                        assertThat(batch).isNotNull();
                                    }
                                }
                            })
                    .isInstanceOf(PartitionNotExistException.class);
        }
        // A fresh connection may fetch metadata from any tablet server. The drop future
        // can complete before all of them have invalidated their partition mappings.
        retry(
                Duration.ofSeconds(30),
                () ->
                        FLUSS_CLUSTER_EXTENSION
                                .getTabletServers()
                                .forEach(
                                        server ->
                                                assertThat(
                                                                server.getMetadataCache()
                                                                        .getPhysicalTablePath(
                                                                                partitionId))
                                                        .isEmpty()));
        try (Connection fresh = ConnectionFactory.createConnection(clientConf);
                Table table = fresh.getTable(tablePath)) {
            assertThatThrownBy(
                            () -> {
                                try (BatchScanner unexpected = createScanner(type, table, bucket)) {
                                    throw new AssertionError("Subscribed to a dropped partition");
                                }
                            })
                    .isInstanceOf(PartitionNotExistException.class);
        }
    }

    private static class EmptySortedLakeSource extends TestingLakeSource {
        @Override
        public SortedRecordReader createRecordReader(ReaderContext<LakeSplit> context) {
            return new SortedRecordReader() {
                @Override
                public Comparator<InternalRow> order() {
                    return Comparator.comparingInt(row -> row.getInt(0));
                }

                @Override
                public CloseableIterator<LogRecord> read() {
                    return CloseableIterator.emptyIterator();
                }
            };
        }
    }

    private enum ScannerType {
        KV,
        LAKE,
        DELETION_VECTOR
    }

    private static BatchScanner createScanner(ScannerType type, Table table, TableBucket bucket)
            throws Exception {
        switch (type) {
            case KV:
                return new KvSnapshotAndLogBatchScanner(table, bucket, -1, 0, 1, null);
            case LAKE:
                return new LakeSnapshotAndLogSplitScanner(
                        table, new EmptySortedLakeSource(), null, bucket, 0, 1, null);
            case DELETION_VECTOR:
                return new DeletionVectorAwareLogSplitScanner(
                        table, new DeletionVectorAwareLogSplit(bucket, 0, 1, null), null);
            default:
                throw new IllegalArgumentException("Unknown scanner type " + type);
        }
    }

    @Test
    void testScanSnapshot() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-table-snapshot");
        long tableId = createTable(tablePath, DEFAULT_TABLE_DESCRIPTOR, true);

        // scan the snapshot
        Map<TableBucket, List<InternalRow>> expectedRowByBuckets = putRows(tableId, tablePath, 10);

        // wait snapshot finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        // test read snapshot
        testSnapshotRead(tablePath, expectedRowByBuckets);

        // test again;
        expectedRowByBuckets = putRows(tableId, tablePath, 20);

        // wait snapshot finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        // test read snapshot
        testSnapshotRead(tablePath, expectedRowByBuckets);
    }

    @Test
    void testScanTaggedSnapshot() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-tagged-table-snapshot");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DEFAULT_SCHEMA)
                        .distributedBy(DEFAULT_BUCKET_NUM, "id")
                        .property(ConfigOptions.TABLE_KV_TTL.key(), "1 h")
                        .build();
        long tableId = createTable(tablePath, tableDescriptor, true);

        Map<TableBucket, List<InternalRow>> expectedRowByBuckets = putRows(tableId, tablePath, 10);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        testSnapshotRead(tablePath, expectedRowByBuckets);
    }

    @Test
    void testScanSnapshotDuringSchemaChange() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-table-snapshot-schema-change");
        long tableId = createTable(tablePath, DEFAULT_TABLE_DESCRIPTOR, true);

        // put into values with old schema.
        Map<TableBucket, List<InternalRow>> oldSchemaRowByBuckets = putRows(tableId, tablePath, 10);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(oldSchemaRowByBuckets.keySet());

        // add a new column and rename an existing column
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "new_column",
                                        DataTypes.BIGINT().copy(true),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();

        Schema newSchema =
                Schema.newBuilder()
                        .primaryKey("id")
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("new_column", DataTypes.BIGINT())
                        .build();
        // put into values with new schema.
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 10; i < 20; i++) {
            InternalRow row =
                    compactedRow(newSchema.getRowType(), new Object[] {i, "v" + i, (long) i});
            rows.add(row);
        }
        Map<TableBucket, List<InternalRow>> newSchemaByBuckets = putRows(tableId, tablePath, rows);

        Map<TableBucket, List<InternalRow>> expectedRowByBuckets = new HashMap<>();
        for (TableBucket tableBucket : oldSchemaRowByBuckets.keySet()) {
            List<InternalRow> expectedRows =
                    expectedRowByBuckets.computeIfAbsent(tableBucket, k -> new ArrayList<>());
            oldSchemaRowByBuckets
                    .get(tableBucket)
                    .forEach(
                            row ->
                                    expectedRows.add(
                                            ProjectedRow.from(DEFAULT_SCHEMA, newSchema)
                                                    .replaceRow(row)));
        }
        for (TableBucket tableBucket : newSchemaByBuckets.keySet()) {
            expectedRowByBuckets
                    .computeIfAbsent(tableBucket, k -> new ArrayList<>())
                    .addAll(newSchemaByBuckets.get(tableBucket));
        }

        // wait snapshot finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        // test read snapshot with new Schema
        testSnapshotRead(tablePath, expectedRowByBuckets);
    }

    @Test
    public void testKvSnapshotLease() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-kv-snapshot-lease");
        long tableId = createTable(tablePath, DEFAULT_TABLE_DESCRIPTOR, true);

        String kvSnapshotLeaseId1 = "test-lease";
        String kvSnapshotLeaseId2 = "test-lease2";

        // scan the snapshot
        Map<TableBucket, List<InternalRow>> expectedRowByBuckets = putRows(tableId, tablePath, 10);

        // wait snapshot finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        String remoteDataDir = FLUSS_CLUSTER_EXTENSION.getRemoteDataDir();
        KvSnapshotLeaseMetadataManager metadataManager =
                new KvSnapshotLeaseMetadataManager(zkClient, remoteDataDir);

        assertThat(zkClient.getKvSnapshotLeasesList()).isEmpty();

        // test register kv snapshot lease for snapshot 0.
        Map<TableBucket, Long> consumeBuckets = new HashMap<>();
        KvSnapshots kvSnapshots = admin.getLatestKvSnapshots(tablePath).get();
        for (int bucketId : kvSnapshots.getBucketIds()) {
            TableBucket tableBucket = new TableBucket(kvSnapshots.getTableId(), bucketId);
            consumeBuckets.put(tableBucket, kvSnapshots.getSnapshotId(bucketId).getAsLong());
        }

        KvSnapshotLease kvSnapshotLease1 =
                admin.createKvSnapshotLease(kvSnapshotLeaseId1, Duration.ofDays(1).toMillis());
        kvSnapshotLease1.acquireSnapshots(consumeBuckets).get();
        checkKvSnapshotLeaseEquals(
                metadataManager, kvSnapshotLeaseId1, tableId, new Long[] {0L, 0L, 0L});

        expectedRowByBuckets = putRows(tableId, tablePath, 10);
        // wait snapshot2 finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        // test register kv snapshot lease for snapshot 1.
        consumeBuckets = new HashMap<>();
        kvSnapshots = admin.getLatestKvSnapshots(tablePath).get();
        for (int bucketId : kvSnapshots.getBucketIds()) {
            TableBucket tableBucket = new TableBucket(kvSnapshots.getTableId(), bucketId);
            consumeBuckets.put(tableBucket, kvSnapshots.getSnapshotId(bucketId).getAsLong());
        }

        KvSnapshotLease kvSnapshotLease2 =
                admin.createKvSnapshotLease(kvSnapshotLeaseId2, Duration.ofDays(1).toMillis());
        kvSnapshotLease2.acquireSnapshots(consumeBuckets).get();
        checkKvSnapshotLeaseEquals(
                metadataManager, kvSnapshotLeaseId2, tableId, new Long[] {1L, 1L, 1L});
        // check even snapshot1 is generated, snapshot0 also retained as lease exists.
        for (TableBucket tb : expectedRowByBuckets.keySet()) {
            assertThat(zkClient.getTableBucketSnapshot(tb, 0L).isPresent()).isTrue();
            assertThat(zkClient.getTableBucketSnapshot(tb, 1L).isPresent()).isTrue();
        }

        expectedRowByBuckets = putRows(tableId, tablePath, 10);
        // wait snapshot3 finish
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(expectedRowByBuckets.keySet());

        // release lease1.
        kvSnapshotLease1.releaseSnapshots(Collections.singleton(new TableBucket(tableId, 0))).get();
        checkKvSnapshotLeaseEquals(
                metadataManager, kvSnapshotLeaseId1, tableId, new Long[] {-1L, 0L, 0L});

        // release lease2.
        kvSnapshotLease2.releaseSnapshots(consumeBuckets.keySet()).get();
        assertThat(zkClient.getKvSnapshotLeasesList()).doesNotContain(kvSnapshotLeaseId2);

        // release all kv snapshot lease of lease1
        kvSnapshotLease1.dropLease().get();
        assertThat(zkClient.getKvSnapshotLeasesList()).isEmpty();

        expectedRowByBuckets = putRows(tableId, tablePath, 10);
        Set<TableBucket> tableBuckets = expectedRowByBuckets.keySet();
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(tableBuckets);
        // Publishing the new snapshot precedes cleanup of snapshots whose leases were dropped.
        retry(
                Duration.ofSeconds(30),
                () -> {
                    for (TableBucket tb : tableBuckets) {
                        assertThat(zkClient.getTableBucketSnapshot(tb, 0L).isPresent()).isFalse();
                        assertThat(zkClient.getTableBucketSnapshot(tb, 1L).isPresent()).isFalse();
                    }
                });

        // drop no exist lease, no exception.
        admin.createKvSnapshotLease("no-exist-lease", Duration.ofDays(1).toMillis())
                .dropLease()
                .get();
    }

    private Map<TableBucket, List<InternalRow>> putRows(
            long tableId, TablePath tablePath, int rowNumber) throws Exception {
        List<InternalRow> rows = new ArrayList<>();
        for (int i = 0; i < rowNumber; i++) {
            InternalRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {i, "v" + i});
            rows.add(row);
        }
        return putRows(tableId, tablePath, rows);
    }

    private Map<TableBucket, List<InternalRow>> putRows(
            long tableId, TablePath tablePath, List<InternalRow> rows) throws Exception {
        Map<TableBucket, List<InternalRow>> rowsByBuckets = new HashMap<>();
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (InternalRow row : rows) {
                upsertWriter.upsert(row);
                TableBucket tableBucket = new TableBucket(tableId, getBucketId(row));
                rowsByBuckets.computeIfAbsent(tableBucket, k -> new ArrayList<>()).add(row);
            }
            upsertWriter.flush();
        }
        return rowsByBuckets;
    }

    private void testSnapshotRead(
            TablePath tablePath, Map<TableBucket, List<InternalRow>> bucketRows) throws Exception {
        Table table = conn.getTable(tablePath);
        KvSnapshots kvSnapshots = admin.getLatestKvSnapshots(tablePath).get();
        for (int bucketId : kvSnapshots.getBucketIds()) {
            TableBucket tableBucket =
                    new TableBucket(
                            kvSnapshots.getTableId(), kvSnapshots.getPartitionId(), bucketId);
            assertThat(kvSnapshots.getSnapshotId(bucketId).isPresent()).isTrue();
            BatchScanner scanner =
                    table.newScan()
                            .createBatchScanner(
                                    tableBucket, kvSnapshots.getSnapshotId(bucketId).getAsLong());
            List<InternalRow> actualRows = BatchScanUtils.collectRows(scanner);
            List<InternalRow> expectedRows = bucketRows.get(tableBucket);
            assertThat(actualRows).containsExactlyInAnyOrderElementsOf(expectedRows);
            scanner.close();
        }
        table.close();
    }

    @Test
    void testTableLevelScanRespectsLimit() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-table-level-scan-limit");
        long tableId = createTable(tablePath, DEFAULT_TABLE_DESCRIPTOR, true);

        // insert 3 rows per bucket (9 total across 3 buckets)
        putRows(tableId, tablePath, 9);

        int limit = 5;
        try (Table table = conn.getTable(tablePath);
                BatchScanner scanner = table.newScan().limit(limit).createBatchScanner()) {
            List<InternalRow> actual = collectRows(scanner);
            // collectLimitedRows stops once >= limit rows are collected
            assertThat(actual.size()).isEqualTo(limit);
        }
    }

    // -------- Utils method

    private static int getBucketId(InternalRow row) {
        KeyEncoder bucketKeyEncoder =
                KeyEncoder.ofBucketKeyEncoder(
                        DEFAULT_SCHEMA.getRowType(),
                        DEFAULT_SCHEMA.getPrimaryKeyColumnNames(),
                        DataLakeFormat.PAIMON);
        BucketingFunction function = BucketingFunction.of(DataLakeFormat.PAIMON);
        byte[] key = bucketKeyEncoder.encodeKey(row);
        return function.bucketing(key, DEFAULT_BUCKET_NUM);
    }

    private void checkKvSnapshotLeaseEquals(
            KvSnapshotLeaseMetadataManager metadataManager,
            String leaseId,
            long tableId,
            Long[] expectedBucketIndex)
            throws Exception {
        assertThat(metadataManager.getLeasesList()).contains(leaseId);
        Optional<KvSnapshotLeaseHandler> leaseOpt = metadataManager.getLease(leaseId);
        assertThat(leaseOpt).isPresent();
        KvSnapshotLeaseHandler actualLease = leaseOpt.get();
        Map<Long, KvSnapshotTableLease> tableIdToTableLease = actualLease.getTableIdToTableLease();
        KvSnapshotTableLease tableLease = tableIdToTableLease.get(tableId);
        assertThat(tableLease).isNotNull();
        assertThat(tableLease.getBucketSnapshots()).isEqualTo(expectedBucketIndex);
    }
}
