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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.MultiTable;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.MultiTableRecord;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.MultiTableLogScanner;
import org.apache.fluss.client.table.scanner.log.MultiTableRecords;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.write.WriteRecord;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ITCase for {@link MultiTableWriter} / {@link MultiTableWriterImpl}. */
class MultiTableWriterITCase extends ClientToServerITCaseBase {

    private static final Schema LOG_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .build();

    private static final Schema LOG_SCHEMA_2 =
            Schema.newBuilder()
                    .column("key", DataTypes.INT())
                    .column("value", DataTypes.STRING())
                    .column("score", DataTypes.BIGINT())
                    .build();

    private static final Schema PK_SCHEMA =
            Schema.newBuilder()
                    .primaryKey("id")
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    // ---------------------------------------------------------------- log

    @Test
    void testWriteSingleLogTable() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_single_log");
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build();
        long tableId = createTable(tp, descriptor, false);
        waitAllReplicasReady(tableId, 1);
        int sid = currentSchemaId(tp);

        int recordCount = 5;
        List<GenericRow> expected = new ArrayList<>();
        MultiTable multiTable = conn.getMultiTable();
        try (MultiTableWriter writer = multiTable.newMultiTableWrite().createWriter()) {
            for (int i = 0; i < recordCount; i++) {
                GenericRow r = row(i, "v-" + i);
                expected.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp, r, sid)).get();
            }
            writer.flush();
        }

        // Verify through a log scanner bound to the table.
        List<GenericRow> actual = pollAllAppendRows(tp, recordCount);
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    @ParameterizedTest
    @EnumSource(LogFormat.class)
    void testWriteLogTableToExplicitBuckets(LogFormat format) throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_explicit_bucket");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder()
                                .schema(LOG_SCHEMA)
                                .distributedBy(2)
                                .logFormat(format)
                                .build(),
                        false);
        waitAllReplicasReady(tableId, 2);
        int sid = currentSchemaId(tp);

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "bucket-1"), sid, 1)).get();
            writer.write(MultiTableWriteRecord.forAppend(tp, row(2, "bucket-0"), sid, 0)).get();
            CompletableFuture<WriteResult> rejected =
                    writer.write(
                            MultiTableWriteRecord.forAppend(tp, row(3, "out-of-range"), sid, 2));
            assertThatThrownBy(rejected::get)
                    .isInstanceOf(ExecutionException.class)
                    .rootCause()
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("bucket");
        }

        Map<Integer, List<GenericRow>> rowsByBucket = pollAppendRowsByBucket(tp, 2);
        assertThat(rowsByBucket.get(1)).containsExactly(row(1, "bucket-1"));
        assertThat(rowsByBucket.get(0)).containsExactly(row(2, "bucket-0"));
    }

    @Test
    void testCopyLogTableToMatchingBuckets() throws Exception {
        TablePath source = tableNames.tablePath("test_db", "mt_w_bucket_copy_source");
        TablePath target = tableNames.tablePath("test_db", "mt_w_bucket_copy_target");
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(3).build();
        waitAllReplicasReady(createTable(source, descriptor, false), 3);
        waitAllReplicasReady(createTable(target, descriptor, true), 3);
        int sourceSchemaId = currentSchemaId(source);
        int targetSchemaId = currentSchemaId(target);
        Map<Integer, List<GenericRow>> expected = new HashMap<>();

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter();
                Table table = conn.getTable(source);
                LogScanner scanner = table.newScan().createLogScanner()) {
            for (int bucket = 0; bucket < 3; bucket++) {
                List<GenericRow> rows = new ArrayList<>();
                for (int i = 0; i < 2; i++) {
                    GenericRow record = row(bucket * 2 + i, "source-" + bucket + "-" + i);
                    rows.add(record);
                    writer.write(
                                    MultiTableWriteRecord.forAppend(
                                            source, record, sourceSchemaId, bucket))
                            .get();
                }
                expected.put(bucket, rows);
            }

            subscribeFromBeginning(scanner, table);
            long deadline = System.currentTimeMillis() + 30_000;
            int copied = 0;
            while (copied < 6 && System.currentTimeMillis() < deadline) {
                ScanRecords records = scanner.poll(Duration.ofSeconds(1));
                for (TableBucket bucket : records.buckets()) {
                    for (ScanRecord record : records.records(bucket)) {
                        writer.write(
                                        MultiTableWriteRecord.forAppend(
                                                target,
                                                copyRow(record.getRow(), 2),
                                                targetSchemaId,
                                                bucket.getBucket()))
                                .get();
                        copied++;
                    }
                }
            }
            assertThat(copied).isEqualTo(6);
        }
        assertThat(pollAppendRowsByBucket(target, 6)).isEqualTo(expected);
    }

    @Test
    void testWriteMultipleLogTables() throws Exception {
        TablePath tp1 = tableNames.tablePath("test_db", "mt_w_multi_log1");
        TablePath tp2 = tableNames.tablePath("test_db", "mt_w_multi_log2");
        long id1 =
                createTable(
                        tp1,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        long id2 =
                createTable(
                        tp2,
                        TableDescriptor.builder().schema(LOG_SCHEMA_2).distributedBy(1).build(),
                        true);
        waitAllReplicasReady(id1, 1);
        waitAllReplicasReady(id2, 1);
        int sid1 = currentSchemaId(tp1);
        int sid2 = currentSchemaId(tp2);

        int n1 = 3;
        int n2 = 4;
        List<GenericRow> expected1 = new ArrayList<>();
        List<GenericRow> expected2 = new ArrayList<>();

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            for (int i = 0; i < n1; i++) {
                GenericRow r = row(i, "t1-" + i);
                expected1.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp1, r, sid1)).get();
            }
            for (int i = 0; i < n2; i++) {
                GenericRow r = row(100 + i, "t2-" + i, (long) (i * 10));
                expected2.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp2, r, sid2)).get();
            }
            writer.flush();
        }

        assertThat(pollAllAppendRows(tp1, n1)).containsExactlyInAnyOrderElementsOf(expected1);
        assertThat(pollAllAppendRows(tp2, n2)).containsExactlyInAnyOrderElementsOf(expected2);
    }

    // ---------------------------------------------------------------- pk

    @Test
    void testWriteSinglePkTableUpsertAndDelete() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_pk");
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(PK_SCHEMA).distributedBy(1).build();
        long tableId = createTable(tp, descriptor, false);
        waitAllReplicasReady(tableId, 1);
        int sid = currentSchemaId(tp);

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            writer.write(MultiTableWriteRecord.forUpsert(tp, row(1, "a"), sid)).get();
            writer.write(MultiTableWriteRecord.forUpsert(tp, row(1, "a-updated"), sid)).get();

            writer.flush();
        }

        // Verify: pk=1 resolves to ("a-updated").
        try (Table table = conn.getTable(tp)) {
            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow found = lookupRow(lookuper, row(1));
            assertThat(found).isNotNull();
            assertThat(found.getInt(0)).isEqualTo(1);
            assertThat(found.getString(1).toString()).isEqualTo("a-updated");
        }

        // DELETE: pk=1 disappears.
        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            writer.write(MultiTableWriteRecord.forDelete(tp, row(1, "a-updated"), sid)).get();
            writer.flush();
        }
        try (Table table = conn.getTable(tp)) {
            Lookuper lookuper = table.newLookup().createLookuper();
            assertThat(lookupRow(lookuper, row(1))).isNull();
        }
    }

    @Test
    void testMutationTypeAfterConditionalDelete() {
        TablePath path = TablePath.of("db", "orders");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT().copy(false))
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup("ts", "v")
                        .build();
        TableInfo info =
                TableInfo.of(
                        path,
                        1L,
                        1,
                        TableDescriptor.builder().schema(schema).distributedBy(1).build(),
                        "file://r",
                        0L,
                        0L);
        MultiTableWriterImpl.PrimaryTableWriteState state =
                new MultiTableWriterImpl.PrimaryTableWriteState(path, info);
        assertThat(state.buildUpsertRecord(row(1, 10, 42)).hasMutationType()).isFalse();
        assertThatThrownBy(() -> state.buildDeleteRecord(row(1, null, null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Sequence column 'ts'");
        assertThat(state.buildUpsertRecord(row(1, 11, 42)).hasMutationType()).isFalse();
        state.buildDeleteRecord(row(1, 12, null));
        WriteRecord upsert = state.buildUpsertRecord(row(1, 13, 42));
        assertThat(upsert.hasMutationType()).isTrue();
        assertThat(upsert.getMutationType()).isEqualTo(MutationType.UPSERT);
    }

    @Test
    void testSequenceGroupConditionalDeletes() throws Exception {
        TablePath path = tableNames.tablePath("test_db", "mt_conditional_delete");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("ts2", DataTypes.INT())
                        .column("v2", DataTypes.INT())
                        .primaryKey("id")
                        .sequenceGroup("ts", "v")
                        .sequenceGroup(
                                Collections.singletonList("ts2"),
                                Collections.singletonList("v2"),
                                true)
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1).build();
        waitAllReplicasReady(createTable(path, descriptor, false), 1);
        int sid = currentSchemaId(path);
        try (Table table = conn.getTable(path);
                MultiTableWriter writer =
                        conn.getMultiTable().newMultiTableWrite().createWriter()) {
            Lookuper lookup = table.newLookup().createLookuper();
            writer.write(MultiTableWriteRecord.forUpsert(path, row(1, 10, 42, 20, 7), sid)).get();
            writer.write(MultiTableWriteRecord.forDelete(path, row(1, 9, null, 19, null), sid))
                    .get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(schema.getRowType())
                    .isEqualTo(row(1, 10, 42, 20, 7));
            writer.write(MultiTableWriteRecord.forDelete(path, row(1, 11, null, 19, null), sid))
                    .get();
            assertThatRow(lookupRow(lookup, row(1)))
                    .withSchema(schema.getRowType())
                    .isEqualTo(row(1, 11, null, 20, 7));
            writer.write(MultiTableWriteRecord.forDelete(path, row(1, 9, null, 21, null), sid))
                    .get();
            assertThat(lookupRow(lookup, row(1))).isNull();
        }
    }

    @Test
    void testExplicitBucketMustMatchBucketKeyRouting() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_log_bucket_mismatch");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(2, "id").build(),
                        false);
        waitAllReplicasReady(tableId, 2);
        int sid = currentSchemaId(tp);

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            CompletableFuture<WriteResult> bucket0 =
                    writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "value"), sid, 0));
            CompletableFuture<WriteResult> bucket1 =
                    writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "value"), sid, 1));

            assertThat(bucket0.isCompletedExceptionally())
                    .isNotEqualTo(bucket1.isCompletedExceptionally());
            CompletableFuture<WriteResult> rejected =
                    bucket0.isCompletedExceptionally() ? bucket0 : bucket1;
            CompletableFuture<WriteResult> accepted =
                    bucket0.isCompletedExceptionally() ? bucket1 : bucket0;
            assertThatThrownBy(rejected::get)
                    .isInstanceOf(ExecutionException.class)
                    .rootCause()
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("bucket");
            accepted.get();
            int bucketId = accepted == bucket0 ? 0 : 1;
            assertThat(pollAppendRowsByBucket(tp, 1))
                    .containsOnlyKeys(bucketId)
                    .containsEntry(bucketId, Collections.singletonList(row(1, "value")));
        }
    }

    @Test
    void testBucketMetadataTimeoutCompletesWriteFutureExceptionally() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_send_timeout");
        createTable(
                tp,
                TableDescriptor.builder()
                        .schema(LOG_SCHEMA)
                        .partitionedBy("name")
                        .distributedBy(1)
                        .build(),
                false);
        int sid = currentSchemaId(tp);

        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED, true);
        writerConf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ZERO);
        try (Connection writerConn = ConnectionFactory.createConnection(writerConf);
                MultiTableWriter writer =
                        writerConn.getMultiTable().newMultiTableWrite().createWriter()) {
            CompletableFuture<WriteResult> result =
                    writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "new"), sid, 0));
            assertThat(result).isCompletedExceptionally();
            assertThatThrownBy(result::get)
                    .isInstanceOf(ExecutionException.class)
                    .rootCause()
                    .isInstanceOf(TimeoutException.class)
                    .hasMessageContaining("Could not resolve bucket metadata");
        }
    }

    @Test
    void testAutomaticWriteToMissingPartitionThrowsSynchronously() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_missing_partition");
        createTable(
                tp,
                TableDescriptor.builder()
                        .schema(LOG_SCHEMA)
                        .partitionedBy("name")
                        .distributedBy(1)
                        .build(),
                false);
        int sid = currentSchemaId(tp);

        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED, false);
        try (Connection writerConn = ConnectionFactory.createConnection(writerConf);
                MultiTableWriter writer =
                        writerConn.getMultiTable().newMultiTableWrite().createWriter()) {
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                            MultiTableWriteRecord.forAppend(tp, row(1, "p"), sid)))
                    .rootCause()
                    .isInstanceOf(PartitionNotExistException.class);
        }
    }

    @Test
    void testRecoverIdleWriterOnPrimaryKeyTable() throws Exception {
        TablePath path = tableNames.tablePath("test_db", "idle_pk");
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder().schema(PK_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int schemaId = currentSchemaId(path);
        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, true);
        writerConf.set(ConfigOptions.CLIENT_WRITER_RECOVER_ON_OUT_OF_ORDER_SEQUENCE, true);
        try (Connection connection = ConnectionFactory.createConnection(writerConf);
                MultiTableWriter writer =
                        connection.getMultiTable().newMultiTableWrite().createWriter();
                Table table = connection.getTable(path)) {
            writer.write(MultiTableWriteRecord.forUpsert(path, row(7, "v1"), schemaId)).get();
            FLUSS_CLUSTER_EXTENSION
                    .waitAndGetLeaderReplica(new TableBucket(tableId, 0))
                    .getLogTablet()
                    .removeExpiredWriter(Long.MAX_VALUE);
            CompletableFuture<?> update =
                    writer.write(MultiTableWriteRecord.forUpsert(path, row(7, "v2"), schemaId));
            writer.flush();
            assertThat(update).isCompleted();
            Lookuper lookuper = table.newLookup().createLookuper();
            assertThat(lookupRow(lookuper, row(7)).getString(1).toString()).isEqualTo("v2");

            // A fresh key on the same writer and bucket catches a sequence that failed to advance
            // after the replay: the server would acknowledge it as a duplicate without storing it.
            CompletableFuture<?> next =
                    writer.write(MultiTableWriteRecord.forUpsert(path, row(8, "v3"), schemaId));
            writer.flush();
            assertThat(next).isCompleted();
            InternalRow fresh = lookupRow(lookuper, row(8));
            assertThat(fresh).isNotNull();
            assertThat(fresh.getString(1).toString()).isEqualTo("v3");
        }
    }

    // ---------------------------------------------------------------- mix

    @Test
    void testWriteMixedLogAndPkTables() throws Exception {
        TablePath logTp = tableNames.tablePath("test_db", "mt_w_mix_log");
        TablePath pkTp = tableNames.tablePath("test_db", "mt_w_mix_pk");
        long logId =
                createTable(
                        logTp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        long pkId =
                createTable(
                        pkTp,
                        TableDescriptor.builder().schema(PK_SCHEMA).distributedBy(1).build(),
                        true);
        waitAllReplicasReady(logId, 1);
        waitAllReplicasReady(pkId, 1);
        int logSid = currentSchemaId(logTp);
        int pkSid = currentSchemaId(pkTp);

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            writer.write(MultiTableWriteRecord.forAppend(logTp, row(1, "log-a"), logSid)).get();
            writer.write(MultiTableWriteRecord.forUpsert(pkTp, row(42, "pk-a"), pkSid)).get();
            writer.write(MultiTableWriteRecord.forUpsert(pkTp, row(42, "pk-b"), pkSid)).get();
            writer.flush();
        }

        // Log table: one appended row.
        List<GenericRow> logRows = pollAllAppendRows(logTp, 1);
        assertThat(logRows).hasSize(1);

        // PK table: key=42 has value "pk-b".
        try (Table table = conn.getTable(pkTp)) {
            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow found = lookupRow(lookuper, row(42));
            assertThat(found).isNotNull();
            assertThat(found.getString(1).toString()).isEqualTo("pk-b");
        }
    }

    // ---------------------------------------------------------------- partitioned

    @Test
    void testWritePartitionedTable() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_part");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("pt", DataTypes.STRING())
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .partitionedBy("pt")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                AutoPartitionTimeUnit.YEAR)
                        .build();
        long tableId = createTable(tp, descriptor, false);

        Map<String, Long> partitionIdByNames =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionAllReady(tp);
        assertThat(partitionIdByNames).isNotEmpty();

        int perPartition = 2;
        int partSid = currentSchemaId(tp);
        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            for (String partitionName : partitionIdByNames.keySet()) {
                for (int i = 0; i < perPartition; i++) {
                    writer.write(
                                    MultiTableWriteRecord.forAppend(
                                            tp, row(i, "v-" + i, partitionName), partSid))
                            .get();
                }
            }
            writer.flush();
        }

        int total = perPartition * partitionIdByNames.size();
        // Scan across all partitions via a MultiTableLogScanner.
        try (MultiTableLogScanner scanner =
                conn.getMultiTable().newMultiTableScan().createLogScanner()) {
            for (Long partitionId : partitionIdByNames.values()) {
                scanner.subscribeFromBeginning(tp, partitionId, 0);
            }
            int polled = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (polled < total && System.currentTimeMillis() < deadline) {
                MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
                polled += records.count();
            }
            assertThat(polled).isEqualTo(total);
        }
    }

    // ---------------------------------------------------------------- cdc mirror

    @Test
    void testCdcMirrorScanThenWrite() throws Exception {
        TablePath src = tableNames.tablePath("test_db", "mt_w_cdc_src");
        TablePath dst = tableNames.tablePath("test_db", "mt_w_cdc_dst");
        long srcId =
                createTable(
                        src,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        long dstId =
                createTable(
                        dst,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        true);
        waitAllReplicasReady(srcId, 1);
        waitAllReplicasReady(dstId, 1);

        // 1. Seed src via the single-table AppendWriter.
        int recordCount = 6;
        List<GenericRow> seeded = new ArrayList<>();
        try (Table table = conn.getTable(src)) {
            AppendWriter append = table.newAppend().createWriter();
            for (int i = 0; i < recordCount; i++) {
                GenericRow r = row(i, "src-" + i);
                seeded.add(r);
                append.append(r).get();
            }
        }

        // 2. Mirror src -> dst via MultiTable scanner + writer.
        MultiTable multiTable = conn.getMultiTable();
        try (MultiTableLogScanner scanner = multiTable.newMultiTableScan().createLogScanner();
                MultiTableWriter writer = multiTable.newMultiTableWrite().createWriter()) {
            scanner.subscribeFromBeginning(src, 0);
            int mirrored = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (mirrored < recordCount && System.currentTimeMillis() < deadline) {
                MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
                for (MultiTableRecord scanned : records) {
                    // Retarget to dst; log tables only accept append records.
                    MultiTableWriteRecord retarget =
                            MultiTableWriteRecord.forAppend(
                                    dst, scanned.getRow(), scanned.getSchemaId());
                    writer.write(retarget).get();
                    mirrored++;
                }
            }
            writer.flush();
            assertThat(mirrored).isEqualTo(recordCount);
        }

        // 3. Verify dst has the same rows as src.
        List<GenericRow> mirroredRows = pollAllAppendRows(dst, recordCount);
        assertThat(mirroredRows).containsExactlyInAnyOrderElementsOf(seeded);
    }

    // ---------------------------------------------------------------- errors

    @Test
    void testWriteUnknownTableFailsFuture() throws Exception {
        TablePath unknown = tableNames.tablePath("test_db", "mt_w_unknown_table");
        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    MultiTableWriteRecord.forAppend(
                                                            unknown, row(1, "v"), 1))
                                            .get())
                    .isInstanceOf(ExecutionException.class)
                    .rootCause()
                    .hasMessageContaining(
                            ("Table '"
                                    + tableNames
                                            .tablePath("test_db", "mt_w_unknown_table")
                                            .toString()
                                    + "' does not exist."));
        }
    }

    @Test
    void testOperationIncompatibleWithTableKind() throws Exception {
        // DELETE on a log table must fail (log tables only accept APPEND).
        TablePath logTp = tableNames.tablePath("test_db", "mt_w_bad_ct_log");
        TablePath pkTp = tableNames.tablePath("test_db", "mt_w_bad_ct_pk");
        long logId =
                createTable(
                        logTp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        long pkId =
                createTable(
                        pkTp,
                        TableDescriptor.builder().schema(PK_SCHEMA).distributedBy(1).build(),
                        true);
        waitAllReplicasReady(logId, 1);
        waitAllReplicasReady(pkId, 1);
        int logSid = currentSchemaId(logTp);
        int pkSid = currentSchemaId(pkTp);

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    MultiTableWriteRecord.forDelete(
                                                            logTp, row(1, "v"), logSid))
                                            .get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("log table")
                    .hasMessageContaining("forAppend");

            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    MultiTableWriteRecord.forAppend(
                                                            pkTp, row(1, "v"), pkSid))
                                            .get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("primary-key table")
                    .hasMessageContaining("forUpsert")
                    .hasMessageContaining("forDelete");
        }
    }

    @Test
    void testFlushAndClose() throws Exception {
        TablePath tp = tableNames.tablePath("test_db", "mt_w_flush_close");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int sid = currentSchemaId(tp);

        MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter();
        writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "x"), sid)).get();
        writer.flush();
        writer.close();

        // Further writes after close must fail synchronously.
        assertThatThrownBy(
                        () -> writer.write(MultiTableWriteRecord.forAppend(tp, row(2, "y"), sid)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");

        // Close is idempotent.
        writer.close();
    }

    @Test
    void testWriteAfterAddColumn() throws Exception {
        // Verify the writer transparently picks up a new schema after an ALTER TABLE ADD
        // COLUMN: an old-schema record tagged with the original schemaId uses the cached
        // encoder, and a record tagged with the post-alter schemaId triggers a metadata
        // refresh + encoder rebuild so both batches end up readable with their original
        // shapes.
        TablePath tp = tableNames.tablePath("test_db", "mt_w_add_column");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int oldSid = currentSchemaId(tp);

        int preCount = 3;
        int postCount = 3;
        List<GenericRow> expectedPre = new ArrayList<>();
        List<GenericRow> expectedPost = new ArrayList<>();

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            // Phase 1: write with the original 2-column schema.
            for (int i = 0; i < preCount; i++) {
                GenericRow r = row(i, "before-" + i);
                expectedPre.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp, r, oldSid)).get();
            }

            // ALTER TABLE: append a new column "score BIGINT".
            admin.alterTable(
                            tp,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "score",
                                            DataTypes.BIGINT(),
                                            null,
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
            int newSid = waitForSchemaIdBump(tp, oldSid);

            // Phase 2: write the new 3-column rows tagged with the bumped schemaId &mdash;
            // the writer must refresh metadata and rebuild the encoder against the new schema
            // before encoding the wider row.
            for (int i = 0; i < postCount; i++) {
                GenericRow r = row(100 + i, "after-" + i, (long) (i * 10));
                expectedPost.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp, r, newSid)).get();
            }
            writer.flush();
        }

        // Read back using the multi-table scanner so each record keeps its write-time schema,
        // and split rows by their RowType field count.
        int total = preCount + postCount;
        List<GenericRow> actualPre = new ArrayList<>();
        List<GenericRow> actualPost = new ArrayList<>();
        try (MultiTableLogScanner scanner =
                conn.getMultiTable().newMultiTableScan().createLogScanner()) {
            scanner.subscribeFromBeginning(tp, 0);
            long deadline = System.currentTimeMillis() + 30_000;
            int polled = 0;
            while (polled < total && System.currentTimeMillis() < deadline) {
                MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
                for (MultiTableRecord rec : records) {
                    assertThat(rec.getTableId()).isEqualTo(tableId);
                    InternalRow r = rec.getRow();
                    int fc = rec.getSchema().getRowType().getFieldCount();
                    if (fc == 2) {
                        actualPre.add(row(r.getInt(0), r.getString(1)));
                    } else {
                        assertThat(fc).isEqualTo(3);
                        actualPost.add(row(r.getInt(0), r.getString(1), r.getLong(2)));
                    }
                    polled++;
                }
            }
        }

        assertThat(actualPre).containsExactlyInAnyOrderElementsOf(expectedPre);
        assertThat(actualPost).containsExactlyInAnyOrderElementsOf(expectedPost);
    }

    @Test
    void testWritersAreIsolatedAcrossWriterClients() throws Exception {
        // Each MultiTableWriter owns a dedicated WriterClient, so an outstanding batch of one
        // writer neither fails another writer's schema-bumped write nor is flushed by it.
        TablePath tp = tableNames.tablePath("test_db", "mt_w_isolated_writer_clients");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int oldSid = currentSchemaId(tp);

        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMinutes(1));

        try (Connection sharedConn = ConnectionFactory.createConnection(writerConf);
                MultiTableWriter oldSchemaWriter =
                        sharedConn.getMultiTable().newMultiTableWrite().createWriter();
                MultiTableWriter newSchemaWriter =
                        sharedConn.getMultiTable().newMultiTableWrite().createWriter()) {
            CompletableFuture<WriteResult> oldFuture =
                    oldSchemaWriter.write(
                            MultiTableWriteRecord.forAppend(tp, row(1, "old-schema"), oldSid));

            admin.alterTable(
                            tp,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "score",
                                            DataTypes.BIGINT(),
                                            null,
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
            int newSid = waitForSchemaIdBump(tp, oldSid);

            // The new-schema write goes to its own accumulator and must not collide with the
            // other writer's outstanding old-schema batch.
            CompletableFuture<WriteResult> newFuture =
                    newSchemaWriter.write(
                            MultiTableWriteRecord.forAppend(tp, row(2, "new-schema", 10L), newSid));

            // Flushing one writer must not flush (or complete) the other writer's records.
            newSchemaWriter.flush();
            assertThat(newFuture.isDone()).isTrue();
            newFuture.get();
            assertThat(oldFuture.isDone()).isFalse();

            oldSchemaWriter.flush();
            assertThat(oldFuture.isDone()).isTrue();
            oldFuture.get();
        }

        // Read back both records, each keeping its write-time schema shape.
        List<GenericRow> actualOld = new ArrayList<>();
        List<GenericRow> actualNew = new ArrayList<>();
        pollRowsGroupedByFieldCount(tp, 2, actualOld, actualNew);
        assertThat(actualOld).containsExactly(row(1, "old-schema"));
        assertThat(actualNew).containsExactly(row(2, "new-schema", 10L));
    }

    @Test
    void testSchemaSwitchRollsBatchWithoutFlush() throws Exception {
        // A batch never mixes schemas: when a record carrying a bumped schemaId arrives while the
        // previous schema's records are still buffered, the old-schema batch is closed and a new
        // schema-specific batch is rolled automatically, so no explicit flush() is required at
        // the schema boundary.
        TablePath tp = tableNames.tablePath("test_db", "mt_w_schema_switch_roll");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int oldSid = currentSchemaId(tp);

        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMinutes(1));

        try (Connection writerConn = ConnectionFactory.createConnection(writerConf);
                MultiTableWriter writer =
                        writerConn.getMultiTable().newMultiTableWrite().createWriter()) {
            CompletableFuture<WriteResult> oldFuture =
                    writer.write(MultiTableWriteRecord.forAppend(tp, row(1, "old-schema"), oldSid));

            admin.alterTable(
                            tp,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "score",
                                            DataTypes.BIGINT(),
                                            null,
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
            int newSid = waitForSchemaIdBump(tp, oldSid);

            // the old-schema batch is still buffered (long batch timeout), yet the new-schema
            // record is accepted without an intermediate flush.
            CompletableFuture<WriteResult> newFuture =
                    writer.write(
                            MultiTableWriteRecord.forAppend(tp, row(2, "new-schema", 10L), newSid));

            // a single flush drains both the rolled old-schema batch and the new-schema batch.
            writer.flush();
            assertThat(oldFuture.isDone()).isTrue();
            assertThat(newFuture.isDone()).isTrue();
            oldFuture.get();
            newFuture.get();
        }
    }

    @Test
    void testHistoricalSchemaRecordsBatchWithoutPerRowRefresh() throws Exception {
        // Regression test: consecutive records carrying the same historical schemaId must reuse
        // the cached encoding state &mdash; a single schema fetch, no per-row metadata refresh and
        // no per-row flush &mdash; so historical CDC records still batch normally.
        TablePath tp = tableNames.tablePath("test_db", "mt_w_hist_no_per_row_refresh");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int oldSid = currentSchemaId(tp);

        admin.alterTable(
                        tp,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "score",
                                        DataTypes.BIGINT(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        int newSid = waitForSchemaIdBump(tp, oldSid);

        Configuration writerConf = new Configuration(clientConf);
        writerConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMinutes(1));

        AtomicInteger schemaFetches = new AtomicInteger();
        AtomicInteger tableInfoFetches = new AtomicInteger();
        try (Connection writerConn = ConnectionFactory.createConnection(writerConf)) {
            FlussConnection flussConn = (FlussConnection) writerConn;
            Admin realAdmin = flussConn.getOrCreateAdmin();
            Admin countingAdmin =
                    (Admin)
                            Proxy.newProxyInstance(
                                    Admin.class.getClassLoader(),
                                    new Class<?>[] {Admin.class},
                                    (proxy, method, args) -> {
                                        if ("getTableSchema".equals(method.getName())) {
                                            schemaFetches.incrementAndGet();
                                        } else if ("getTableInfo".equals(method.getName())) {
                                            tableInfoFetches.incrementAndGet();
                                        }
                                        return method.invoke(realAdmin, args);
                                    });

            List<CompletableFuture<WriteResult>> historicalFutures = new ArrayList<>();
            try (MultiTableWriter writer =
                    new MultiTableWriterImpl(
                            flussConn.getMetadataUpdater(),
                            countingAdmin,
                            new WriterClient(
                                    flussConn.getConfiguration(),
                                    flussConn.getMetadataUpdater(),
                                    flussConn.getClientMetricGroup(),
                                    realAdmin))) {
                // Prime the writer with the latest schema, then flush to honor the schema-switch
                // contract before writing historical records.
                List<CompletableFuture<WriteResult>> newFutures = new ArrayList<>();
                for (int i = 0; i < 2; i++) {
                    newFutures.add(
                            writer.write(
                                    MultiTableWriteRecord.forAppend(
                                            tp, row(100 + i, "new-" + i, (long) i), newSid)));
                }
                writer.flush();
                for (CompletableFuture<WriteResult> future : newFutures) {
                    future.get();
                }

                // Consecutive historical-schema records, none awaited individually.
                for (int i = 0; i < 5; i++) {
                    historicalFutures.add(
                            writer.write(
                                    MultiTableWriteRecord.forAppend(
                                            tp, row(i, "old-" + i), oldSid)));
                }

                // No per-row flush: nothing is acknowledged until the explicit flush below.
                for (CompletableFuture<WriteResult> future : historicalFutures) {
                    assertThat(future.isDone()).isFalse();
                }
                // The historical schema is fetched exactly once and the latest table info at most
                // once &mdash; never once per record.
                assertThat(schemaFetches.get()).isEqualTo(1);
                assertThat(tableInfoFetches.get()).isLessThanOrEqualTo(1);

                writer.flush();
                for (CompletableFuture<WriteResult> future : historicalFutures) {
                    assertThat(future.isDone()).isTrue();
                    future.get();
                }
                assertThat(schemaFetches.get()).isEqualTo(1);
            }
        }

        // Read back: 5 historical rows keep the 2-column shape, 2 new rows the 3-column shape.
        List<GenericRow> actualOld = new ArrayList<>();
        List<GenericRow> actualNew = new ArrayList<>();
        pollRowsGroupedByFieldCount(tp, 7, actualOld, actualNew);
        assertThat(actualOld).hasSize(5);
        assertThat(actualNew).hasSize(2);
    }

    @Test
    void testWriteWithFutureSchemaIdFailsAfterRefresh() throws Exception {
        // When the record's schemaId differs from the cached state, the writer refreshes
        // table metadata and rebuilds encoders against the latest schema. If after the
        // refresh the record's schemaId is still ahead of the server's schemaId (i.e., the
        // caller is referencing a future / unknown schema), the write must fail.
        TablePath tp = tableNames.tablePath("test_db", "mt_w_bad_schema_id");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int sid = currentSchemaId(tp);
        int futureSid = sid + 99;

        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            assertThatThrownBy(
                            () ->
                                    writer.write(
                                                    MultiTableWriteRecord.forAppend(
                                                            tp, row(1, "v"), futureSid))
                                            .get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("SchemaId mismatch")
                    .hasMessageContaining("record schemaId=" + futureSid)
                    .hasMessageContaining("current table schemaId=" + sid)
                    .hasMessageContaining("after metadata refresh");
        }
    }

    @Test
    void testWriteHistoricalSchemaAfterSchemaEvolves() throws Exception {
        // After the table has evolved to a new schema, a record still tagged with the OLD schemaId
        // (record.schemaId < latest schemaId) must be encoded against its historical schema and
        // sent successfully &mdash; exercising the writer's historical-schema build path rather
        // than
        // the cached-latest fast path used by testWriteAfterAddColumn (which writes old rows BEFORE
        // the alter, while the cached latest still IS the old schema).
        TablePath tp = tableNames.tablePath("test_db", "mt_w_historical_schema");
        long tableId =
                createTable(
                        tp,
                        TableDescriptor.builder().schema(LOG_SCHEMA).distributedBy(1).build(),
                        false);
        waitAllReplicasReady(tableId, 1);
        int oldSid = currentSchemaId(tp);

        // Evolve the schema first: append "score BIGINT" so the table's latest schema is the
        // 3-column shape before any write happens.
        admin.alterTable(
                        tp,
                        Collections.singletonList(
                                TableChange.addColumn(
                                        "score",
                                        DataTypes.BIGINT(),
                                        null,
                                        TableChange.ColumnPosition.last())),
                        false)
                .get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllGatewayHasSameMetadata();
        int newSid = waitForSchemaIdBump(tp, oldSid);

        List<GenericRow> expectedNew = new ArrayList<>();
        List<GenericRow> expectedOld = new ArrayList<>();
        try (MultiTableWriter writer = conn.getMultiTable().newMultiTableWrite().createWriter()) {
            // Prime the writer with the latest (3-column) schema so its cached "latest" is newSid.
            for (int i = 0; i < 2; i++) {
                GenericRow r = row(100 + i, "new-" + i, (long) (i * 10));
                expectedNew.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp, r, newSid)).get();
            }

            // Now write 2-column rows tagged with the historical oldSid. Because oldSid is behind
            // the cached latest newSid, the writer must fetch the historical schema and build a
            // dedicated encoder so the narrow row is encoded & sent against schemaId=oldSid.
            for (int i = 0; i < 3; i++) {
                GenericRow r = row(i, "old-" + i);
                expectedOld.add(r);
                writer.write(MultiTableWriteRecord.forAppend(tp, r, oldSid)).get();
            }
            writer.flush();
        }

        // Read back via the multi-table scanner so each record keeps its write-time schema, then
        // split rows by their RowType field count.
        int total = expectedNew.size() + expectedOld.size();
        List<GenericRow> actualNew = new ArrayList<>();
        List<GenericRow> actualOld = new ArrayList<>();
        try (MultiTableLogScanner scanner =
                conn.getMultiTable().newMultiTableScan().createLogScanner()) {
            scanner.subscribeFromBeginning(tp, 0);
            long deadline = System.currentTimeMillis() + 30_000;
            int polled = 0;
            while (polled < total && System.currentTimeMillis() < deadline) {
                MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
                for (MultiTableRecord rec : records) {
                    assertThat(rec.getTableId()).isEqualTo(tableId);
                    InternalRow r = rec.getRow();
                    int fc = rec.getSchema().getRowType().getFieldCount();
                    if (fc == 2) {
                        actualOld.add(row(r.getInt(0), r.getString(1)));
                    } else {
                        assertThat(fc).isEqualTo(3);
                        actualNew.add(row(r.getInt(0), r.getString(1), r.getLong(2)));
                    }
                    polled++;
                }
            }
        }

        assertThat(actualOld).containsExactlyInAnyOrderElementsOf(expectedOld);
        assertThat(actualNew).containsExactlyInAnyOrderElementsOf(expectedNew);
    }

    // ---------------------------------------------------------------- helpers

    private int currentSchemaId(TablePath tp) throws Exception {
        return admin.getTableInfo(tp).get().getSchemaId();
    }

    /**
     * Polls up to {@code expected} records from bucket 0 of {@code tp} via the multi-table scanner
     * (so each record keeps its write-time schema) and splits the rows by their field count into
     * the 2-column ({@code actualOld}) and 3-column ({@code actualNew}) shapes used by the
     * schema-evolution tests in this class.
     */
    private void pollRowsGroupedByFieldCount(
            TablePath tp, int expected, List<GenericRow> actualOld, List<GenericRow> actualNew)
            throws Exception {
        try (MultiTableLogScanner scanner =
                conn.getMultiTable().newMultiTableScan().createLogScanner()) {
            scanner.subscribeFromBeginning(tp, 0);
            long deadline = System.currentTimeMillis() + 30_000;
            int polled = 0;
            while (polled < expected && System.currentTimeMillis() < deadline) {
                MultiTableRecords records = scanner.poll(Duration.ofSeconds(1));
                for (MultiTableRecord rec : records) {
                    InternalRow r = rec.getRow();
                    int fc = rec.getSchema().getRowType().getFieldCount();
                    if (fc == 2) {
                        actualOld.add(row(r.getInt(0), r.getString(1)));
                    } else {
                        assertThat(fc).isEqualTo(3);
                        actualNew.add(row(r.getInt(0), r.getString(1), r.getLong(2)));
                    }
                    polled++;
                }
            }
        }
    }

    /**
     * Polls {@link #currentSchemaId(TablePath)} until it advances past {@code oldSid} or the
     * deadline expires; returns the new schemaId.
     */
    private int waitForSchemaIdBump(TablePath tp, int oldSid) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        int sid = currentSchemaId(tp);
        while (sid == oldSid && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
            sid = currentSchemaId(tp);
        }
        assertThat(sid).isGreaterThan(oldSid);

        return sid;
    }

    private List<GenericRow> pollAllAppendRows(TablePath tp, int expected) throws Exception {
        List<GenericRow> result = new ArrayList<>();
        try (Table table = conn.getTable(tp);
                LogScanner scanner = table.newScan().createLogScanner()) {
            subscribeFromBeginning(scanner, table);
            int fieldCount = table.getTableInfo().getRowType().getFieldCount();
            long deadline = System.currentTimeMillis() + 30_000;
            while (result.size() < expected && System.currentTimeMillis() < deadline) {
                ScanRecords records = scanner.poll(Duration.ofSeconds(1));
                for (TableBucket bucket : records.buckets()) {
                    for (ScanRecord r : records.records(bucket)) {
                        result.add(copyRow(r.getRow(), fieldCount));
                    }
                }
            }
        }
        return result;
    }

    private Map<Integer, List<GenericRow>> pollAppendRowsByBucket(TablePath tp, int expected)
            throws Exception {
        Map<Integer, List<GenericRow>> result = new HashMap<>();
        try (Table table = conn.getTable(tp);
                LogScanner scanner = table.newScan().createLogScanner()) {
            subscribeFromBeginning(scanner, table);
            int fieldCount = table.getTableInfo().getRowType().getFieldCount();
            long deadline = System.currentTimeMillis() + 30_000;
            int count = 0;
            while (count < expected && System.currentTimeMillis() < deadline) {
                ScanRecords records = scanner.poll(Duration.ofSeconds(1));
                for (TableBucket bucket : records.buckets()) {
                    for (ScanRecord record : records.records(bucket)) {
                        result.computeIfAbsent(bucket.getBucket(), ignored -> new ArrayList<>())
                                .add(copyRow(record.getRow(), fieldCount));
                        count++;
                    }
                }
            }
            assertThat(count).isEqualTo(expected);
        }
        return result;
    }

    /**
     * Copies a scanner-produced row field-by-field into a detached {@link GenericRow} using the two
     * row shapes produced by this test: {@code (int, string)} or {@code (int, string, long)}.
     */
    private static GenericRow copyRow(InternalRow row, int fieldCount) {
        GenericRow out = new GenericRow(fieldCount);
        out.setField(0, row.getInt(0));
        out.setField(1, row.getString(1));
        if (fieldCount == 3) {
            out.setField(2, row.getLong(2));
        }
        return out;
    }
}
