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

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.TestData;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.KvSnapshotHandle;
import org.apache.fluss.server.metadata.ServerSchemaCache;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.apache.commons.lang3.RandomStringUtils.randomAlphanumeric;
import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newFetchLogRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeCommitKvSnapshotRequest;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ITCase for {@link LogScannerImpl}. */
public class LogScannerITCase extends ClientToServerITCaseBase {

    private final TestTableNames tableNames = new TestTableNames();
    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);

    private TableBucket createSyncIndexTable(TablePath path) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .index(
                                "by_v",
                                IndexType.SECONDARY,
                                Collections.singletonList("v"),
                                IndexVisibility.SYNC,
                                1)
                        .build();
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        long tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTableWithIndexes(
                                path,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                TableDescriptor.builder()
                                        .schema(schema)
                                        .distributedBy(1)
                                        .build()
                                        .withReplicationFactor(1),
                                TableAssignment.builder().add(0, BucketAssignment.of(0)).build(),
                                Collections.singletonMap(
                                        "by_v",
                                        TableAssignment.builder()
                                                .add(0, BucketAssignment.of(1))
                                                .build()),
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        TableBucket bucket = new TableBucket(tableId, 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
        long indexId =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getIndexRegistrations(path, schema)
                        .get("by_v")
                        .getIndexTableId();
        TableBucket indexBucket = new TableBucket(indexId, 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(indexBucket);
        return indexBucket;
    }

    @Test
    void testFirstReaderStartsAtZeroAndReportsMissingHistory() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "sync_empty");
        createSyncIndexTable(path);
        KvSnapshots ordinary = admin.getLatestKvSnapshots(path).get();
        assertThat(ordinary.getSnapshotId(0)).isEmpty();
        assertThat(ordinary.getLogOffset(0)).isEmpty();
        ReadMode mode = ReadMode.SYNC_INDEX_WATERMARK;
        KvSnapshots sync = admin.getLatestKvSnapshots(path, null, mode).get();
        assertThat(sync.getSnapshotId(0)).isEmpty();
        assertThat(sync.getLogOffset(0)).hasValue(0L);
        try (Table table = conn.getTable(path);
                LogScanner scanner = table.newScan().createLogScanner(mode)) {
            TableBucket emptyBucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            scanner.subscribe(0, sync.getLogOffset(0).getAsLong());
            assertThat(scanner.poll(Duration.ofMillis(250))).isEmpty();
            FLUSS_CLUSTER_EXTENSION
                    .waitAndGetLeaderReplica(emptyBucket)
                    .truncateFullyAndStartAt(50L);
            assertThatThrownBy(() -> scanner.poll(Duration.ofSeconds(10)))
                    .hasMessageContaining("fetching offset 0 is out of range");
        }
    }

    @Test
    void testSyncIndexWatermarkRecovery() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "sync_read");
        TableBucket indexBucket = createSyncIndexTable(path);
        ReadMode mode = ReadMode.SYNC_INDEX_WATERMARK;
        try (Table table = conn.getTable(path);
                Connection writes = ConnectionFactory.createConnection(clientConf);
                Table writeTable = writes.getTable(path);
                LogScanner gated = table.newScan().createLogScanner(mode);
                LogScanner checkpointed = table.newScan().createLogScanner(mode);
                LogScanner ordinary = table.newScan().createLogScanner()) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            UpsertWriter writer = writeTable.newUpsert().createWriter();
            List<CompletableFuture<UpsertResult>> pending = new ArrayList<>();
            CompletableFuture<ScanRecords> gatedPoll;
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(1);
            try {
                pending.add(writer.upsert(row(1, 10)));
                pending.add(writer.upsert(row(2, 20)));
                ordinary.subscribe(0, 0L);
                assertThat(pollRecords(ordinary, bucket, 2))
                        .extracting(ScanRecord::logOffset)
                        .containsExactly(0L, 1L);
                FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(bucket);
                KvSnapshots startup = admin.getLatestKvSnapshots(path, null, mode).get();
                assertThat(startup.getSnapshotId(0)).isEmpty();
                assertThat(startup.getLogOffset(0)).hasValue(0L);
                gated.subscribe(0, startup.getLogOffset(0).getAsLong());
                gatedPoll = CompletableFuture.supplyAsync(() -> gated.poll(Duration.ofSeconds(30)));
                waitUntil(
                        () ->
                                FLUSS_CLUSTER_EXTENSION
                                                .getTabletServerById(0)
                                                .getReplicaManager()
                                                .getDelayedFetchLogManager()
                                                .numDelayed()
                                        > 0,
                        Duration.ofSeconds(10),
                        "wait for delayed watermark fetch");
                checkpointed.subscribe(0, 1L);
                assertThat(checkpointed.poll(Duration.ofMillis(200)).isEmpty()).isTrue();
                assertThat(gatedPoll).isNotDone();
                pending.forEach(write -> assertThat(write).isNotDone());
            } finally {
                resumeIndexAndAwaitWrites(indexBucket, pending);
            }
            List<ScanRecord> released =
                    new ArrayList<>(gatedPoll.get(30, TimeUnit.SECONDS).records(bucket));
            assertThat(released).extracting(ScanRecord::logOffset).startsWith(0L);
            released.addAll(pollRecords(gated, bucket, 2 - released.size()));
            assertThat(released).extracting(ScanRecord::logOffset).containsExactly(0L, 1L);
            assertThat(pollRecords(checkpointed, bucket, 1))
                    .extracting(ScanRecord::logOffset)
                    .containsExactly(1L);
            writer.upsert(row(3, 30)).get();
            assertThat(pollRecords(gated, bucket, 1))
                    .extracting(ScanRecord::logOffset)
                    .containsExactly(2L);
            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(bucket);
            KvSnapshots restored = admin.getLatestKvSnapshots(path, null, mode).get();
            assertThat(restored.getSnapshotId(0)).isPresent();
            assertThat(restored.getLogOffset(0)).hasValue(3L);
            writer.upsert(row(4, 40)).get();
            try (LogScanner resumed = table.newScan().createLogScanner(mode)) {
                resumed.subscribe(0, restored.getLogOffset(0).getAsLong());
                assertThat(pollRecords(resumed, bucket, 1))
                        .extracting(ScanRecord::logOffset)
                        .containsExactly(3L);
            }
        }
    }

    private static void resumeIndexAndAwaitWrites(
            TableBucket indexBucket, List<CompletableFuture<UpsertResult>> pending)
            throws Exception {
        FLUSS_CLUSTER_EXTENSION.startTabletServer(1);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(indexBucket);
        CompletableFuture.allOf(pending.toArray(new CompletableFuture<?>[0]))
                .get(30, TimeUnit.SECONDS);
    }

    @Test
    void testSyncIndexSnapshotRetentionAcrossCoordinatorRestart() throws Exception {
        TablePath path = tableNames.tablePath("test_db_1", "sync_retention");
        TableBucket indexBucket = createSyncIndexTable(path);
        ZooKeeperClient zkClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        try (Table table = conn.getTable(path);
                Connection writes = ConnectionFactory.createConnection(clientConf);
                Table writeTable = writes.getTable(path)) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), 0);
            Replica replica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
            UpsertWriter writer = writeTable.newUpsert().createWriter();
            writer.upsert(row(0, 10)).get(30, TimeUnit.SECONDS);
            CompletedSnapshot anchor = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(bucket);
            long anchorId = anchor.getSnapshotID();
            long anchorOffset = anchor.getLogOffset();
            assertThat(anchorOffset).isEqualTo(1L);
            List<CompletableFuture<UpsertResult>> pending = new ArrayList<>();
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(1);
            try {
                CompletedSnapshot latest = anchor;
                for (int id = 1; id <= 3; id++) {
                    pending.add(writer.upsert(row(id, (id + 1) * 10)));
                    long offset = anchorOffset + id;
                    waitUntil(
                            () -> replica.getLogHighWatermark() == offset,
                            Duration.ofSeconds(30),
                            "main WAL committed before snapshot");
                    latest = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(bucket);
                    assertThat(latest.getLogOffset()).isEqualTo(offset);
                }
                pending.forEach(write -> assertThat(write).isNotDone());
                long latestId = latest.getSnapshotID();
                assertSnapshotSelection(admin, path, latestId, anchorId, anchorOffset);
                assertThat(zkClient.listBucketSnapshotIds(bucket))
                        .hasSize(3)
                        .contains(anchorId, latestId);
                waitUntil(
                        () -> replica.getLogTablet().getMinRetainOffset() == anchorOffset,
                        Duration.ofSeconds(30),
                        "retain WAL from the pinned snapshot");
                try (BatchScanner scanner = table.newScan().createBatchScanner(bucket, anchorId);
                        CloseableIterator<InternalRow> rows =
                                scanner.pollBatch(Duration.ofSeconds(10))) {
                    assertThatRow(rows.next())
                            .withSchema(table.getTableInfo().getRowType())
                            .isEqualTo(row(0, 10));
                    assertThat(rows.hasNext()).isFalse();
                }
                long staleId = latestId + 1;
                CompletedSnapshot stale =
                        new CompletedSnapshot(
                                bucket,
                                staleId,
                                new FsPath(
                                        FLUSS_CLUSTER_EXTENSION.getRemoteDataDir()
                                                + "/test-snapshots/"
                                                + bucket.getTableId()
                                                + "/"
                                                + staleId),
                                KvSnapshotHandle.create(
                                        Collections.emptyList(), Collections.emptyList(), 0L),
                                latest.getLogOffset(),
                                null,
                                null);
                assertThatThrownBy(
                                () ->
                                        FLUSS_CLUSTER_EXTENSION
                                                .newCoordinatorClient()
                                                .commitKvSnapshot(
                                                        makeCommitKvSnapshotRequest(
                                                                        stale,
                                                                        replica
                                                                                .getCoordinatorEpoch(),
                                                                        replica.getLeaderEpoch(),
                                                                        anchorId)
                                                                .setSyncIndexAckedOffset(
                                                                        stale.getLogOffset()))
                                                .get(10, TimeUnit.SECONDS))
                        .hasStackTraceContaining("BadVersionException");
                assertThat(zkClient.getTableBucketSnapshot(bucket, staleId)).isEmpty();
                try {
                    restartCoordinatorServer(zkClient);
                } finally {
                    if (FLUSS_CLUSTER_EXTENSION.getCoordinatorServer() == null) {
                        FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
                    }
                }
                FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
                try (Connection fresh =
                                ConnectionFactory.createConnection(
                                        FLUSS_CLUSTER_EXTENSION.getClientConfig());
                        Admin restarted = fresh.getAdmin()) {
                    assertSnapshotSelection(restarted, path, latestId, anchorId, anchorOffset);
                }
            } finally {
                resumeIndexAndAwaitWrites(indexBucket, pending);
            }
        }
    }

    private static void assertSnapshotSelection(
            Admin reader, TablePath path, long latestId, long anchorId, long anchorOffset)
            throws Exception {
        KvSnapshots ordinary = reader.getLatestKvSnapshots(path).get(10, TimeUnit.SECONDS);
        assertThat(ordinary.getSnapshotId(0)).hasValue(latestId);
        assertThat(ordinary.getLogOffset(0)).hasValue(4L);
        KvSnapshots sync =
                reader.getLatestKvSnapshots(path, null, ReadMode.SYNC_INDEX_WATERMARK)
                        .get(10, TimeUnit.SECONDS);
        assertThat(sync.getSnapshotId(0)).hasValue(anchorId);
        assertThat(sync.getLogOffset(0)).hasValue(anchorOffset);
    }

    private static List<ScanRecord> pollRecords(
            LogScanner scanner, TableBucket bucket, int expectedCount) {
        List<ScanRecord> records = new ArrayList<>();
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (records.size() < expectedCount && System.nanoTime() < deadlineNanos) {
            records.addAll(scanner.poll(Duration.ofSeconds(1)).records(bucket));
        }
        return records;
    }

    @Test
    void testPoll() throws Exception {
        createTable(data1TablePath, DATA1_TABLE_DESCRIPTOR, false);

        // append a batch of data.
        int recordSize = 10;
        List<GenericRow> expectedRows = new ArrayList<>();
        try (Table table = conn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < recordSize; i++) {
                GenericRow row = row(i, "a");
                expectedRows.add(row);
                appendWriter.append(row).get();
            }

            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            List<GenericRow> rowList = new ArrayList<>();
            while (rowList.size() < recordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(recordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);
        }
    }

    @Test
    void testPollReturnsProgressOnlyRecords() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_log_scanner_progress_only");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .build();
        long tableId = createTable(tablePath, descriptor, false);
        waitAllReplicasReady(tableId, 1);

        TableBucket tableBucket = new TableBucket(tableId, 0);
        try (Table table = conn.getTable(tablePath)) {
            appendRows(table, 1, 5);

            try (LogScanner logScanner =
                    table.newScan()
                            .filter(
                                    new PredicateBuilder(DATA1_SCHEMA.getRowType())
                                            .greaterThan(0, 5))
                            .createLogScanner()) {
                logScanner.subscribeFromBeginning(0);

                ScanRecords scanRecords = pollUntilProgressOnly(logScanner, tableBucket);
                assertThat(scanRecords.consumedUpToOffset(tableBucket)).isGreaterThan(0L);
            }
        }
    }

    @Test
    void testPollWhileCreateTableNotReady() throws Exception {
        // create one table with 30 buckets.
        int bucketNumber = 30;
        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(bucketNumber).build();
        createTable(data1TablePath, tableDescriptor, false);

        // append a batch of data.
        int recordSize = 10;
        List<GenericRow> expectedRows = new ArrayList<>();
        try (Table table = conn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < recordSize; i++) {
                GenericRow row = row(i, "a");
                expectedRows.add(row);
                appendWriter.append(row).get();
            }

            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            List<GenericRow> rowList = new ArrayList<>();
            while (rowList.size() < recordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(recordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);
        }
    }

    @Test
    void testLogScannerMultiThreadAccess() throws Exception {
        createTable(data1TablePath, DATA1_TABLE_DESCRIPTOR, false);

        // append a batch of data.
        int recordSize = 10;
        List<GenericRow> expectedRows = new ArrayList<>();
        try (Table table = conn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < recordSize; i++) {
                GenericRow row = row(i, "a");
                expectedRows.add(row);
                appendWriter.append(row).get();
            }

            LogScanner logScanner = table.newScan().createLogScanner();
            ExecutorService executor = Executors.newSingleThreadExecutor();
            // subscribe in thread1
            executor.submit(() -> logScanner.subscribe(0, LogScanner.EARLIEST_OFFSET)).get();
            // subscribe again in main thread
            logScanner.subscribe(1, LogScanner.EARLIEST_OFFSET);
            // subscribe again in thread1
            executor.submit(() -> logScanner.subscribeFromBeginning(2)).get();

            // should be able to poll data from all buckets
            List<GenericRow> rowList = new ArrayList<>();
            while (rowList.size() < recordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(recordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);
            logScanner.close();
        }
    }

    @Test
    void testLogHeavyWriteAndScan() throws Exception {
        final String db = "db";
        final String tbl = "log_heavy_table";
        // create table
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("small_str", DataTypes.STRING())
                                        .column("bi", DataTypes.BIGINT())
                                        .column("long_str", DataTypes.STRING())
                                        .build())
                        .distributedBy(1) // 1 bucket for benchmark
                        .build();
        createTable(TablePath.of(db, tbl), descriptor, false);

        // produce logs
        // In the default configuration, every 15 records append will full a batch.
        // Besides, we inject a force flush every 100 records to have non-full batches.
        // This can reproduce the corner case bug.
        long recordSize = 1_000;
        RowType rowType = descriptor.getSchema().getRowType();
        try (Table table = conn.getTable(TablePath.of(db, tbl))) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (long i = 0; i < recordSize; i++) {
                final Object[] columns =
                        new Object[] {randomAlphanumeric(10), i, randomAlphanumeric(1000)};
                appendWriter.append(row(columns));
                if (i % 100 == 0) {
                    appendWriter.flush();
                }
            }
            appendWriter.flush();

            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            long scanned = 0;
            long total = 0;
            while (scanned < recordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    assertThat(scanRecord.getRow().getString(0).getSizeInBytes()).isEqualTo(10);
                    assertThat(scanRecord.getRow().getLong(1)).isEqualTo(scanned);
                    assertThat(scanRecord.getRow().getString(2).getSizeInBytes()).isEqualTo(1000);
                    scanned++;
                }
                total += scanRecords.count();
            }
            assertThat(scanned).isEqualTo(recordSize).isEqualTo(total);
            logScanner.close();
        }
    }

    @Test
    void testKvHeavyWriteAndScan() throws Exception {
        final String db = "db";
        final String tbl = "kv_heavy_table";
        // create table
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("small_str", DataTypes.STRING())
                                        .column("bi", DataTypes.BIGINT())
                                        .column("long_str", DataTypes.STRING())
                                        .primaryKey("bi")
                                        .build())
                        .distributedBy(1) // 1 bucket for benchmark
                        .build();
        createTable(TablePath.of(db, tbl), descriptor, false);

        // produce logs
        // In the default configuration, every 15 records append will full a batch.
        // Besides, we inject a force flush every 100 records to have non-full batches.
        // This can reproduce the corner case bug.
        long recordSize = 1_000;
        RowType rowType = descriptor.getSchema().getRowType();
        try (Table table = conn.getTable(TablePath.of(db, tbl))) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (long i = 0; i < recordSize; i++) {
                final Object[] columns =
                        new Object[] {randomAlphanumeric(10), i, randomAlphanumeric(1000)};
                upsertWriter.upsert(row(columns));
                if (i % 100 == 0) {
                    upsertWriter.flush();
                }
            }
            upsertWriter.flush();

            LogScanner logScanner = createLogScanner(table);
            subscribeFromBeginning(logScanner, table);
            long scanned = 0;
            long total = 0;
            while (scanned < recordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.INSERT);
                    assertThat(scanRecord.getRow().getString(0).getSizeInBytes()).isEqualTo(10);
                    assertThat(scanRecord.getRow().getLong(1)).isEqualTo(scanned);
                    assertThat(scanRecord.getRow().getString(2).getSizeInBytes()).isEqualTo(1000);
                    scanned++;
                }
                total += scanRecords.count();
            }
            assertThat(scanned).isEqualTo(recordSize).isEqualTo(total);
            logScanner.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testScanFromStartTimestamp(boolean isPartitioned) throws Exception {
        TablePath tablePath =
                tableNames.tablePath(
                        "test_db_1",
                        "test_scan_from_timestamp" + (isPartitioned ? "_partitioned" : ""));
        long tableId =
                createTable(
                        tablePath,
                        isPartitioned ? DATA1_PARTITIONED_TABLE_DESCRIPTOR : DATA1_TABLE_DESCRIPTOR,
                        false);

        String partitionName = null;
        Long partitionId = null;
        if (!isPartitioned) {
            FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        } else {
            Map<String, Long> partitionNameAndIds =
                    FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath);
            // just pick one partition
            Map.Entry<String, Long> partitionNameAndIdEntry =
                    partitionNameAndIds.entrySet().iterator().next();
            partitionName = partitionNameAndIdEntry.getKey();
            partitionId = partitionNameAndIds.get(partitionName);
            FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        }

        long firstStartTimestamp = System.currentTimeMillis();
        int batchRecordSize = 10;
        List<GenericRow> expectedRows = new ArrayList<>();
        try (Table table = conn.getTable(tablePath)) {
            // 1. first write one batch of data.
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < batchRecordSize; i++) {
                GenericRow row = row(i, partitionName == null ? "a" : partitionName);
                expectedRows.add(row);
                appendWriter.append(row).get();
            }

            // sleep a while to avoid secondStartTimestamp is same with firstStartTimestamp
            Thread.sleep(10);

            // record second batch start timestamp, we move this before first scan to make it
            // as early as possible to avoid potential time backwards
            // as early as possible to avoid potential time backwards
            long secondStartTimestamp = System.currentTimeMillis();

            LogScanner logScanner = createLogScanner(table);
            // try to fetch from firstStartTimestamp, which smaller than the first batch commit
            // timestamp.
            subscribeFromTimestamp(
                    tablePath,
                    partitionName,
                    partitionId,
                    table,
                    logScanner,
                    admin,
                    firstStartTimestamp);
            List<GenericRow> rowList = new ArrayList<>();
            while (rowList.size() < batchRecordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(batchRecordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);

            // 2. write the second batch.
            List<GenericRow> nextExpectedRows = new ArrayList<>();
            for (int i = 0; i < batchRecordSize; i++) {
                GenericRow row = row(i, partitionName == null ? "a" : partitionName);
                nextExpectedRows.add(row);
                appendWriter.append(row).get();
            }

            // try to fetch from secondStartTimestamp, which larger than the second batch commit
            // timestamp, return the data of second batch.
            subscribeFromTimestamp(
                    tablePath,
                    partitionName,
                    partitionId,
                    table,
                    logScanner,
                    admin,
                    secondStartTimestamp);
            rowList = new ArrayList<>();
            while (rowList.size() < batchRecordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(batchRecordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(nextExpectedRows);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testScanFromLatestOffsets(boolean isPartitioned) throws Exception {
        TablePath tablePath =
                tableNames.tablePath(
                        "test_db_1",
                        "test_scan_from_latest_offsets" + (isPartitioned ? "_partitioned" : ""));
        long tableId =
                createTable(
                        tablePath,
                        isPartitioned ? DATA1_PARTITIONED_TABLE_DESCRIPTOR : DATA1_TABLE_DESCRIPTOR,
                        false);
        String partitionName = null;
        Long partitionId = null;
        if (!isPartitioned) {
            FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        } else {
            Map<String, Long> partitionNameAndIds =
                    FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tablePath);
            // just pick one partition
            partitionName = partitionNameAndIds.keySet().iterator().next();
            partitionId = partitionNameAndIds.get(partitionName);
            FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        }

        int batchRecordSize = 10;
        try (Table table = conn.getTable(tablePath)) {
            // 1. first write one batch of data.
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < batchRecordSize; i++) {
                appendWriter.append(row(i, partitionName == null ? "a" : partitionName)).get();
            }

            LogScanner logScanner = createLogScanner(table);
            // try to fetch from the latest offsets. For the first batch, it cannot get any data.
            subscribeFromLatestOffset(
                    tablePath, partitionName, partitionId, table, logScanner, admin);
            assertThat(logScanner.poll(Duration.ofSeconds(1)).isEmpty()).isTrue();

            // 2. write the second batch.
            List<GenericRow> expectedRows = new ArrayList<>();
            for (int i = 0; i < batchRecordSize; i++) {
                GenericRow row = row(i, partitionName == null ? "a" : partitionName);
                expectedRows.add(row);
                appendWriter.append(row).get();
            }

            List<InternalRow> rowList = new ArrayList<>();
            while (rowList.size() < batchRecordSize) {
                ScanRecords scanRecords = logScanner.poll(Duration.ofSeconds(1));
                for (ScanRecord scanRecord : scanRecords) {
                    assertThat(scanRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                    InternalRow row = scanRecord.getRow();
                    rowList.add(row(row.getInt(0), row.getString(1)));
                }
            }
            assertThat(rowList).hasSize(batchRecordSize);
            assertThat(rowList).containsExactlyInAnyOrderElementsOf(expectedRows);
        }
    }

    @Test
    void testSubscribeOutOfRangeLog() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db_1", "test_subscribe_out_of_range_log");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .build())
                        .distributedBy(1)
                        .build();
        createTable(tablePath, tableDescriptor, false);
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int n = 0; n < 10; n++) {
                appendWriter.append(row(1, "a"));
            }
            appendWriter.flush();

            try (LogScanner logScanner = table.newScan().createLogScanner()) {
                logScanner.subscribe(0, Long.MIN_VALUE);

                assertThatThrownBy(() -> logScanner.poll(Duration.ofSeconds(1)))
                        .isInstanceOf(FetchException.class)
                        .hasMessageContaining(
                                String.format(
                                        "The fetching offset %s is out of range", Long.MIN_VALUE));
            }
        }
    }

    @Test
    void testPollArrowBatchesWithSchemaEvolution() throws Exception {
        TablePath tablePath =
                tableNames.tablePath("test_db_1", "test_arrow_batches_with_schema_evolution");
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .build();
        createTable(tablePath, tableDescriptor, false);

        // write 3 rows with the original schema (a: INT, b: STRING)
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < 3; i++) {
                appendWriter.append(row(i, "value-" + i));
            }
            appendWriter.flush();
        }

        // add column c: STRING
        admin.alterTable(
                        tablePath,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "c",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();

        // write 3 more rows with the evolved schema (a: INT, b: STRING, c: STRING)
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 3; i < 6; i++) {
                appendWriter.append(row(i, "value-" + i, "extra-" + i));
            }
            appendWriter.flush();

            int totalRecords = 6;
            // subscribe from beginning and verify all 6 records
            try (LogScannerImpl scanner = (LogScannerImpl) table.newScan().createLogScanner()) {
                scanner.subscribeFromBeginning(0);
                pollAndVerifyArrowBatches(scanner, totalRecords, 0);
            }

            // subscribe from the middle of the first batch (offset 1)
            // to ensure records before the subscribe offset are not returned
            int subscribeOffset = 1;
            try (LogScannerImpl scanner2 = (LogScannerImpl) table.newScan().createLogScanner()) {
                scanner2.subscribe(0, subscribeOffset);
                pollAndVerifyArrowBatches(
                        scanner2, totalRecords - subscribeOffset, subscribeOffset);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectedHistoricalReadBeforeSchemaNotification(boolean arrowBatches)
            throws Exception {
        TablePath path =
                tableNames.tablePath("test_db_1", "delayed_schema_notification_" + arrowBatches);
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        false);
        TableInfo oldTableInfo = admin.getTableInfo(path).get();
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            writer.append(row(17, "old"));
            writer.flush();
        }
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(new TableBucket(tableId, 0));
        ServerSchemaCache leaderCache =
                FLUSS_CLUSTER_EXTENSION
                        .getTabletServerById(leader)
                        .getMetadataCache()
                        .getServerSchemaCache();
        CountDownLatch eventThreadBlocked = new CountDownLatch(1);
        CountDownLatch releaseEventThread = new CountDownLatch(1);
        AccessContextEvent<Void> blockEvent =
                new AccessContextEvent<>(
                        context -> {
                            eventThreadBlocked.countDown();
                            try {
                                if (!releaseEventThread.await(60, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException(
                                            "Timed out holding schema notifications");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(e);
                            }
                            return null;
                        });
        FLUSS_CLUSTER_EXTENSION
                .getCoordinatorServer()
                .getCoordinatorEventProcessor()
                .getCoordinatorEventManager()
                .put(blockEvent);
        try {
            assertThat(eventThreadBlocked.await(30, TimeUnit.SECONDS)).isTrue();
            admin.alterTable(
                            path,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "c",
                                            DataTypes.STRING(),
                                            null,
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get();
            TableInfo newTableInfo = admin.getTableInfo(path).get();
            assertThat(leaderCache.getLatestSchemaByTableId().get(tableId).getSchemaId())
                    .isEqualTo(oldTableInfo.getSchemaId());
            // No rows are written after ALTER. The reader must refresh before the held
            // notification.
            try (Table table = conn.getTable(path);
                    LogScannerImpl scanner =
                            (LogScannerImpl)
                                    table.newScan().project(new int[] {0, 2}).createLogScanner()) {
                scanner.subscribeFromBeginning(0);
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                int count = 0;
                while (count == 0) {
                    assertThat(System.nanoTime())
                            .as("Projected historical read must make progress")
                            .isLessThan(deadline);
                    if (arrowBatches) {
                        try (ArrowScanRecords records =
                                scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                            for (ArrowBatchData batch : records) {
                                try (ArrowBatchData b = batch) {
                                    assertThat(b.getBaseLogOffset()).isZero();
                                    assertThat(b.getRecordCount()).isEqualTo(1);
                                    assertThat(
                                                    ((IntVector)
                                                                    b.getVectorSchemaRoot()
                                                                            .getVector(0))
                                                            .get(0))
                                            .isEqualTo(17);
                                    assertThat(b.getVectorSchemaRoot().getVector(1).isNull(0))
                                            .isTrue();
                                    count += b.getRecordCount();
                                }
                            }
                        }
                    } else {
                        for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                            assertThat(record.logOffset()).isZero();
                            assertThat(record.getRow().getInt(0)).isEqualTo(17);
                            assertThat(record.getRow().isNullAt(1)).isTrue();
                            count++;
                        }
                    }
                }
                assertThat(count).isEqualTo(1);
                assertThat(FLUSS_CLUSTER_EXTENSION.getTabletServers())
                        .anySatisfy(
                                server ->
                                        assertThat(
                                                        server.getMetadataCache()
                                                                .getServerSchemaCache()
                                                                .getLatestSchemaByTableId()
                                                                .get(tableId)
                                                                .getSchemaId())
                                                .isEqualTo(newTableInfo.getSchemaId()));
            }
            // Bypass client-side projection validation to check a truly invalid server request.
            FetchLogResponse response =
                    FLUSS_CLUSTER_EXTENSION
                            .newTabletServerClientForNode(leader)
                            .fetchLog(newFetchLogRequest(-1, tableId, 0, 0L, new int[] {0, 3}))
                            .get();
            assertThat(
                            response.getTablesRespsList()
                                    .get(0)
                                    .getBucketsRespsList()
                                    .get(0)
                                    .getErrorCode())
                    .isEqualTo(Errors.INVALID_COLUMN_PROJECTION.code());
        } finally {
            releaseEventThread.countDown();
            blockEvent.getResultFuture().get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectedScanAcrossSchemaEvolution(boolean arrowBatches) throws Exception {
        TablePath path =
                tableNames.tablePath("test_db_1", "projected_schema_evolution_" + arrowBatches);
        createTable(
                path,
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .build(),
                false);
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < 3; i++) {
                writer.append(row(i, "value-" + i));
            }
            writer.flush();
        }
        admin.alterTable(
                        path,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "c",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 3; i < 6; i++) {
                writer.append(row(i, "value-" + i, "extra-" + i));
            }
            writer.flush();
            // Include reordered columns, a nonzero source index, and an all-missing projection.
            for (int[] projection : new int[][] {{0, 2}, {2, 0}, {1, 2}, {2}}) {
                for (int startOffset : new int[] {0, 1}) {
                    try (LogScannerImpl scanner =
                            (LogScannerImpl)
                                    table.newScan().project(projection).createLogScanner()) {
                        scanner.subscribe(0, startOffset);
                        long nextOffset = startOffset;
                        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                        while (nextOffset < 6) {
                            assertThat(System.nanoTime())
                                    .as("Projected scan must advance")
                                    .isLessThan(deadline);
                            if (arrowBatches) {
                                try (ArrowScanRecords records =
                                        scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                                    for (ArrowBatchData batch : records) {
                                        try (ArrowBatchData b = batch) {
                                            assertThat(b.getVectorSchemaRoot().getFieldVectors())
                                                    .hasSize(projection.length);
                                            for (int r = 0; r < b.getRecordCount(); r++) {
                                                assertThat(b.getBaseLogOffset() + r)
                                                        .isEqualTo(nextOffset);
                                                for (int c = 0; c < projection.length; c++) {
                                                    Object value =
                                                            b.getVectorSchemaRoot()
                                                                    .getVector(c)
                                                                    .getObject(r);
                                                    assertThat(
                                                                    value == null
                                                                            ? null
                                                                            : value.toString())
                                                            .isEqualTo(
                                                                    projectedValue(
                                                                            projection[c],
                                                                            nextOffset));
                                                }
                                                nextOffset++;
                                            }
                                        }
                                    }
                                }
                            } else {
                                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                                    assertThat(record.logOffset()).isEqualTo(nextOffset);
                                    InternalRow value = record.getRow();
                                    assertThat(value.getFieldCount()).isEqualTo(projection.length);
                                    for (int c = 0; c < projection.length; c++) {
                                        String actual =
                                                value.isNullAt(c)
                                                        ? null
                                                        : projection[c] == 0
                                                                ? Integer.toString(value.getInt(c))
                                                                : value.getString(c).toString();
                                        assertThat(actual)
                                                .isEqualTo(
                                                        projectedValue(projection[c], nextOffset));
                                    }
                                    nextOffset++;
                                }
                            }
                        }
                        assertThat(nextOffset).isEqualTo(6);
                    }
                }
            }
        }
    }

    private static String projectedValue(int column, long offset) {
        if (column == 0) {
            return Long.toString(offset);
        }
        return column == 1 ? "value-" + offset : offset < 3 ? null : "extra-" + offset;
    }

    private void pollAndVerifyArrowBatches(
            LogScannerImpl scanner, int expectedRecords, int minExpectedOffset) {
        int count = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (count < expectedRecords) {
            assertThat(System.nanoTime())
                    .as("Timed out waiting for %s records, got %s", expectedRecords, count)
                    .isLessThan(deadline);
            try (ArrowScanRecords records = scanner.pollRecordBatch(Duration.ofSeconds(1))) {
                for (ArrowBatchData batch : records) {
                    try (ArrowBatchData b = batch) {
                        IntVector intVector = (IntVector) b.getVectorSchemaRoot().getVector(0);
                        VarCharVector stringVector =
                                (VarCharVector) b.getVectorSchemaRoot().getVector(1);
                        VarCharVector extraVector =
                                (VarCharVector) b.getVectorSchemaRoot().getVector(2);
                        for (int rowId = 0; rowId < b.getRecordCount(); rowId++) {
                            int expectedValue = (int) (b.getBaseLogOffset() + rowId);
                            assertThat(expectedValue).isGreaterThanOrEqualTo(minExpectedOffset);
                            assertThat(intVector.get(rowId)).isEqualTo(expectedValue);
                            assertThat(stringVector.getObject(rowId).toString())
                                    .isEqualTo("value-" + expectedValue);
                            if (expectedValue < 3) {
                                assertThat(extraVector.isNull(rowId)).isTrue();
                            } else {
                                assertThat(extraVector.getObject(rowId).toString())
                                        .isEqualTo("extra-" + expectedValue);
                            }
                            count++;
                        }
                    }
                }
            }
        }
        assertThat(count).isEqualTo(expectedRecords);
    }

    private static ScanRecords pollUntilProgressOnly(
            LogScanner logScanner, TableBucket tableBucket) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        ScanRecords scanRecords = ScanRecords.EMPTY;
        while (System.nanoTime() < deadline) {
            scanRecords = logScanner.poll(Duration.ofSeconds(1));
            if (scanRecords.isEmpty()
                    && scanRecords.hasProgress()
                    && scanRecords.buckets().contains(tableBucket)) {
                assertThat(scanRecords.count()).isEqualTo(0);
                assertThat(scanRecords.records(tableBucket)).isEmpty();
                return scanRecords;
            }
        }
        assertThat(scanRecords.hasProgress())
                .as("Timed out waiting for progress-only poll")
                .isTrue();
        return scanRecords;
    }

    private static void appendRows(Table table, int fromInclusive, int toInclusive)
            throws Exception {
        AppendWriter writer = table.newAppend().createWriter();
        for (int i = fromInclusive; i <= toInclusive; i++) {
            writer.append(row(i, "value-" + i)).get();
        }
        writer.flush();
    }
}
