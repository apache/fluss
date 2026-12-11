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
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.MultiTableWriteRecord;
import org.apache.fluss.client.table.writer.MultiTableWriter;
import org.apache.fluss.client.table.writer.TableAppend;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.testutils.InternalRowListAssert;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.RocksIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** End-to-end first-write filtering through the public append interface. */
class DeduplicatingLogTableITCase extends ClientToServerITCaseBase {
    private final TestTableNames tableNames = new TestTableNames();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRetryPreservesAcceptedRows(boolean rejectedBeforeAppend) throws Exception {
        clientConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        TablePath path = tableNames.tablePath("dedup_retry", "events_" + rejectedBeforeAppend);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .build();
        long id =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        false);
        TableBucket bucket = new TableBucket(id, null, 0);
        AtomicBoolean lost = new AtomicBoolean();
        AtomicInteger stopped = new AtomicInteger(-1);
        RpcClient delegate = RpcClient.create(clientConf, TestingClientMetricGroup.newInstance());
        RpcClient transport =
                new RpcClient() {
                    @Override
                    public boolean connect(ServerNode node) {
                        return delegate.connect(node);
                    }

                    @Override
                    public boolean isReady(ServerNode node) {
                        return delegate.isReady(node);
                    }

                    @Override
                    public CompletableFuture<Void> disconnect(ServerNode node) {
                        return delegate.disconnect(node);
                    }

                    @Override
                    public CompletableFuture<Void> disconnect(String uid) {
                        return delegate.disconnect(uid);
                    }

                    @Override
                    public CompletableFuture<ApiMessage> sendRequest(
                            ServerNode node, ApiKeys api, ApiMessage request) {
                        if (api == ApiKeys.PRODUCE_LOG
                                && rejectedBeforeAppend
                                && lost.compareAndSet(false, true)) {
                            ProduceLogResponse rejected = new ProduceLogResponse();
                            rejected.addBucketsResp()
                                    .setBucketId(0)
                                    .setErrorCode(Errors.NOT_LEADER_OR_FOLLOWER.code())
                                    .setErrorMessage("Leader is not ready before append");
                            return CompletableFuture.completedFuture(rejected);
                        }
                        CompletableFuture<ApiMessage> response =
                                delegate.sendRequest(node, api, request);
                        if (api == ApiKeys.PRODUCE_LOG
                                && !rejectedBeforeAppend
                                && lost.compareAndSet(false, true)) {
                            return response.thenCompose(
                                    committed ->
                                            CompletableFuture.supplyAsync(
                                                    () -> {
                                                        try {
                                                            FLUSS_CLUSTER_EXTENSION
                                                                    .triggerAndWaitSnapshot(path);
                                                            int leader =
                                                                    FLUSS_CLUSTER_EXTENSION
                                                                            .getZooKeeperClient()
                                                                            .getLeaderAndIsr(bucket)
                                                                            .get()
                                                                            .leader();
                                                            stopped.set(leader);
                                                            FLUSS_CLUSTER_EXTENSION
                                                                    .stopTabletServer(leader);
                                                        } catch (Exception error) {
                                                            throw new CompletionException(error);
                                                        }
                                                        throw new CompletionException(
                                                                new NetworkException(
                                                                        "Committed response was lost"));
                                                    }));
                        }
                        return response;
                    }

                    @Override
                    public void close() throws Exception {
                        delegate.close();
                    }
                };
        MetadataUpdater metadata = new MetadataUpdater(clientConf, transport);
        WriterClient client =
                new WriterClient(
                        clientConf, metadata, TestingWriterMetricGroup.newInstance(), admin);
        try (Table table = conn.getTable(path)) {
            AppendWriter writer =
                    new TableAppend(path, table.getTableInfo(), client).createWriter();
            CompletableFuture<AppendResult> first = writer.append(row(1, "first"));
            CompletableFuture<AppendResult> duplicate = writer.append(row(1, "replacement"));
            CompletableFuture<AppendResult> second = writer.append(row(2, "second"));
            writer.flush();
            first.get(60, TimeUnit.SECONDS);
            duplicate.get(60, TimeUnit.SECONDS);
            second.get(60, TimeUnit.SECONDS);
            try (Connection fresh = ConnectionFactory.createConnection(clientConf);
                    Admin freshAdmin = fresh.getAdmin();
                    Table result = fresh.getTable(path)) {
                InternalRowListAssert.assertThatRows(scanRows(freshAdmin, result, bucket, null))
                        .withSchema(schema.getRowType())
                        .isEqualTo(Arrays.asList(row(1, "first"), row(2, "second")));
            }
            assertThat(lost).isTrue();
        } finally {
            client.close(Duration.ZERO);
            transport.close();
            if (stopped.get() >= 0) {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(stopped.get());
            }
        }
    }

    @Test
    void testResumeFromOffsetInsideMixedBatch() throws Exception {
        TablePath path = tableNames.tablePath("dedup_offsets", "events");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .build();
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        false);
        TableBucket bucket = new TableBucket(tableId, 0);
        Configuration batchConf = new Configuration(clientConf);
        batchConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        try (Connection batchConn = ConnectionFactory.createConnection(batchConf);
                Table table = batchConn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            flushRows(writer, row(2, "seed"));
            flushRows(writer, row(1, "first"), row(2, "duplicate"), row(3, "last"));
            flushRows(writer, row(2, "filtered"));
            flushRows(writer, row(4, "next"));

            List<Long> offsets = new ArrayList<>();
            List<Integer> keys = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 2);
                while (offsets.size() < 2) {
                    assertThat(System.nanoTime()).isLessThan(deadline);
                    for (LogRecord record : scanner.poll(Duration.ofSeconds(1)).records(bucket)) {
                        offsets.add(record.logOffset());
                        keys.add(record.getRow().getInt(0));
                    }
                }
            }
            assertThat(offsets).containsExactly(3L, 5L);
            assertThat(keys).containsExactly(3, 4);
        }
    }

    @Test
    void testMultiTableAppendAndRawArrowPollingRejection() throws Exception {
        TablePath path = tableNames.tablePath("dedup_api", "events");
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .logFormat(LogFormat.ARROW)
                                .distributedBy(1)
                                .build(),
                        false);
        try (Table table = conn.getTable(path);
                LogScanner scanner = table.newScan().createLogScanner();
                MultiTableWriter writer =
                        conn.getMultiTable().newMultiTableWrite().createWriter()) {
            assertThatThrownBy(() -> ((LogScannerImpl) scanner).pollRecordBatch(Duration.ZERO))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(
                            "Raw Arrow batch polling (pollRecordBatch) is not supported for deduplicating log tables; use poll() instead.");
            int schemaId = table.getTableInfo().getSchemaId();
            table.newAppend().createWriter().append(row(1)).get(30, TimeUnit.SECONDS);
            writer.write(MultiTableWriteRecord.forAppend(path, row(1), schemaId))
                    .get(30, TimeUnit.SECONDS);
            writer.write(MultiTableWriteRecord.forAppend(path, row(2), schemaId))
                    .get(30, TimeUnit.SECONDS);
            scanner.subscribe(0, 0L);
            assertThat(pollThrough(scanner, new TableBucket(tableId, 0), 3L))
                    .allSatisfy(
                            record ->
                                    assertThat(record.getChangeType())
                                            .isEqualTo(ChangeType.APPEND_ONLY))
                    .extracting(record -> record.getRow().getInt(0))
                    .containsExactly(1, 2);
        }
    }

    @Test
    void testReadPartialArrowBatches() throws Exception {
        TablePath path = tableNames.tablePath("dedup_offsets", "partial_arrow_reads");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .build();
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        false);
        TableBucket bucket = new TableBucket(tableId, 0);
        Configuration batchConf = new Configuration(clientConf);
        batchConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        try (Connection batchConn = ConnectionFactory.createConnection(batchConf);
                Table table = batchConn.getTable(path)) {
            AppendWriter oldWriter = table.newAppend().createWriter();
            flushRows(oldWriter, row(2, "seed"));
            flushRows(
                    oldWriter,
                    row(2, "leading"),
                    row(1, "first"),
                    row(2, "middle"),
                    row(3, "last"),
                    row(2, "trailing"));

            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 3L);
                assertThat(pollThrough(scanner, bucket, 6L))
                        .extracting(LogRecord::logOffset)
                        .containsExactly(4L);
            }
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 5L);
                assertThat(pollThrough(scanner, bucket, 6L)).isEmpty();
            }
            try (LogScanner scanner = table.newScan().project(new int[] {1}).createLogScanner()) {
                scanner.subscribe(0, 1L);
                assertThat(pollThrough(scanner, bucket, 6L))
                        .allSatisfy(
                                record -> {
                                    assertThat(record.getChangeType())
                                            .isEqualTo(ChangeType.APPEND_ONLY);
                                    assertThat(record.getRow().getFieldCount()).isOne();
                                })
                        .extracting(record -> record.getRow().getString(0).toString())
                        .containsExactly("first", "last");
            }

            admin.alterTable(
                            path,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "extra",
                                            DataTypes.STRING(),
                                            null,
                                            TableChange.ColumnPosition.last())),
                            false)
                    .get(30, TimeUnit.SECONDS);
            flushRows(oldWriter, row(4, "old schema"), row(2, "duplicate"));
            try (Connection fresh = ConnectionFactory.createConnection(clientConf);
                    Table evolved = fresh.getTable(path);
                    LogScanner scanner = evolved.newScan().createLogScanner()) {
                scanner.subscribe(0, 6L);
                assertThat(pollThrough(scanner, bucket, 8L))
                        .singleElement()
                        .satisfies(
                                record -> {
                                    assertThat(record.logOffset()).isEqualTo(6L);
                                    assertThat(record.getRow().getFieldCount()).isEqualTo(3);
                                    assertThat(record.getRow().getInt(0)).isEqualTo(4);
                                    assertThat(record.getRow().getString(1).toString())
                                            .isEqualTo("old schema");
                                    assertThat(record.getRow().isNullAt(2)).isTrue();
                                });
            }
        }
    }

    static List<InternalRow> scanRows(
            Admin admin, Table table, TableBucket bucket, String partition) throws Exception {
        return scanRows(admin, table, bucket, partition, null);
    }

    private static List<InternalRow> scanRows(
            Admin admin, Table table, TableBucket bucket, String partition, int[] projection)
            throws Exception {
        int bucketId = bucket.getBucket();
        TablePath path = table.getTableInfo().getTablePath();
        List<Integer> buckets = Collections.singletonList(bucketId);
        long end =
                (partition == null
                                ? admin.listOffsets(path, buckets, new OffsetSpec.LatestSpec())
                                : admin.listOffsets(
                                        path, partition, buckets, new OffsetSpec.LatestSpec()))
                        .bucketResult(bucketId)
                        .get(30, TimeUnit.SECONDS);
        if (end == 0L) {
            return Collections.emptyList();
        }
        Scan scan = table.newScan();
        if (projection != null) {
            scan = scan.project(projection);
        }
        try (LogScanner scanner = scan.createLogScanner()) {
            if (partition == null) {
                scanner.subscribe(bucketId, 0L);
            } else {
                scanner.subscribe(bucket.getPartitionId(), bucketId, 0L);
            }
            return pollThrough(scanner, bucket, end).stream()
                    .map(LogRecord::getRow)
                    .collect(Collectors.toList());
        }
    }

    private static List<LogRecord> pollThrough(LogScanner scanner, TableBucket bucket, long end) {
        List<LogRecord> records = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            ScanRecords polled = scanner.poll(Duration.ofSeconds(1));
            records.addAll(polled.records(bucket));
            Long consumed = polled.consumedUpToOffset(bucket);
            if (consumed != null && consumed >= end) {
                assertThat(consumed).isEqualTo(end);
                return records;
            }
        }
        throw new AssertionError("Scanner did not consume up to offset " + end + " for " + bucket);
    }

    private static void flushRows(AppendWriter writer, GenericRow... rows) throws Exception {
        List<CompletableFuture<AppendResult>> results = new ArrayList<>();
        for (GenericRow row : rows) {
            results.add(writer.append(row));
        }
        writer.flush();
        for (CompletableFuture<AppendResult> result : results) {
            result.get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = LogFormat.class,
            names = {"COMPACTED", "INDEXED"})
    void testCreateRejectsNonArrowFormat(LogFormat format) throws Exception {
        TablePath path =
                tableNames.tablePath("dedup_format", format.name().toLowerCase(Locale.ROOT));
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true)
                .get(30, TimeUnit.SECONDS);
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                        .distributedBy(1)
                        .logFormat(format)
                        .build();
        assertThatThrownBy(
                        () -> admin.createTable(path, descriptor, false).get(30, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidConfigException.class)
                .hasRootCauseMessage(
                        "Deduplicating log tables currently only support ARROW log format.");
    }

    @Test
    void testNullableDeduplicationKeys() throws Exception {
        TablePath path = tableNames.tablePath("dedup_nullable", "events");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("k2", DataTypes.STRING())
                        .column("payload", DataTypes.STRING())
                        .build();
        long id =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id, k2")
                                .distributedBy(1)
                                .build(),
                        false);
        TableBucket bucket = new TableBucket(id, null, 0);
        GenericRow first = nullableKeyRow(null, "a", "p1");
        GenericRow duplicate = nullableKeyRow(null, "a", "p2");
        GenericRow otherString = nullableKeyRow(null, "b", "p3");
        GenericRow zero = nullableKeyRow(0, "a", "p4");
        Configuration batchConf = new Configuration(clientConf);
        batchConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        try (Connection batchConn = ConnectionFactory.createConnection(batchConf);
                Table table = batchConn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            flushRows(writer, first, duplicate, otherString, zero);
            flushRows(writer, duplicate, nullableKeyRow(null, "b", "ignored"));
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 0L);
                List<LogRecord> records = pollThrough(scanner, bucket, 5L);
                assertThat(records).extracting(LogRecord::logOffset).containsExactly(0L, 2L, 3L);
                InternalRowListAssert.assertThatRows(
                                records.stream()
                                        .map(LogRecord::getRow)
                                        .collect(Collectors.toList()))
                        .withSchema(schema.getRowType())
                        .isEqualTo(Arrays.asList(first, otherString, zero));
            }
        }
    }

    private static GenericRow nullableKeyRow(Integer id, String key, String payload) {
        return GenericRow.of(id, BinaryString.fromString(key), BinaryString.fromString(payload));
    }

    @Test
    void testFirstWriteAndSnapshotRecovery() throws Exception {
        TablePath path = tableNames.tablePath("dedup_snapshot", "events");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("payload", DataTypes.STRING().copy(false))
                        .build();
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .build(),
                        false);
        TableBucket bucket = new TableBucket(tableId, null, 0);
        try (Table table = conn.getTable(path)) {
            assertThat(table.getTableInfo().hasPrimaryKey()).isFalse();
            assertThatThrownBy(() -> table.newScan().createBatchScanner(bucket))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("requires limit");
            assertThatThrownBy(() -> table.newScan().limit(1).createBatchScanner(bucket))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("use LogScanner instead");
            assertThatThrownBy(() -> table.newScan().createBatchScanner(bucket, 1L))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("KV snapshot row scans");
            AppendWriter writer = table.newAppend().createWriter();
            List<CompletableFuture<AppendResult>> results = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                results.add(writer.append(row(i % 3, "value-" + i)));
            }
            writer.flush();
            for (int i = 0; i < results.size(); i++) {
                results.get(i).get(30, TimeUnit.SECONDS);
            }
            InternalRowListAssert.assertThatRows(scanRows(admin, table, bucket, null))
                    .withSchema(schema.getRowType())
                    .isEqualTo(
                            Arrays.asList(row(0, "value-0"), row(1, "value-1"), row(2, "value-2")));
            assertThatThrownBy(
                            () ->
                                    writer.append(
                                            GenericRow.of(
                                                    null, BinaryString.fromString("invalid"))))
                    .isInstanceOf(IllegalArgumentException.class);
            writer.append(row(42, "valid")).get(30, TimeUnit.SECONDS);
            assertThat(scanRows(admin, table, bucket, null, new int[] {0})).hasSize(4);
            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(path);
            Replica leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
            RocksDBKv state = leader.getKvTablet().getRocksDBKv();
            try (RocksIterator keys =
                    state.getDb().newIterator(state.getDefaultColumnFamilyHandle())) {
                int count = 0;
                for (keys.seekToFirst(); keys.isValid(); keys.next()) {
                    assertThat(keys.value()).containsExactly((byte) 1);
                    count++;
                }
                keys.status();
                assertThat(count).isEqualTo(4);
            }
            assertThatThrownBy(() -> leader.appendRecordsToLeader(MemoryLogRecords.EMPTY, -1))
                    .isInstanceOf(InvalidTableException.class);
            int server =
                    FLUSS_CLUSTER_EXTENSION
                            .getZooKeeperClient()
                            .getLeaderAndIsr(bucket)
                            .get()
                            .leader();
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(server);
            try (Connection second = ConnectionFactory.createConnection(clientConf);
                    Admin secondAdmin = second.getAdmin();
                    Table recovered = second.getTable(path)) {
                AppendWriter next = recovered.newAppend().createWriter();
                next.append(row(0, "replacement")).get(30, TimeUnit.SECONDS);
                next.append(row(10, "new")).get(30, TimeUnit.SECONDS);
                InternalRowListAssert.assertThatRows(scanRows(secondAdmin, recovered, bucket, null))
                        .withSchema(schema.getRowType())
                        .isEqualTo(
                                Arrays.asList(
                                        row(0, "value-0"),
                                        row(1, "value-1"),
                                        row(2, "value-2"),
                                        row(42, "valid"),
                                        row(10, "new")));
            } finally {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(server);
            }
        }
    }
}
