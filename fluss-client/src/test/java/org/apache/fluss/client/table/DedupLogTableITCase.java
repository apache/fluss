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
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.AppendResult;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.MultiTableWriteRecord;
import org.apache.fluss.client.table.writer.MultiTableWriter;
import org.apache.fluss.client.table.writer.TableAppend;
import org.apache.fluss.client.table.writer.TypedAppendWriter;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.FileLogRecords;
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
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.testutils.InternalRowListAssert;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.RocksIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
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
class DedupLogTableITCase extends ClientToServerITCaseBase {
    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testAppendSkipsStatisticsOnDedupTable() throws Exception {
        TablePath path = tableNames.tablePath("dedup_offsets", "no_batch_statistics");
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT().copy(false))
                                                .build())
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .property(ConfigOptions.TABLE_STATISTICS_COLUMNS, "*")
                                .distributedBy(1)
                                .build(),
                        false);
        try (Table table = conn.getTable(path)) {
            assertThat(table.getTableInfo().isStatisticsEnabled()).isFalse();
            assertThat(table.getTableInfo().getStatsIndexMapping()).isEmpty();
            flushRows(table.newAppend().createWriter(), row(1));
        }

        FileLogRecords wal =
                (FileLogRecords)
                        FLUSS_CLUSTER_EXTENSION
                                .waitAndGetLeaderReplica(new TableBucket(tableId, 0))
                                .getLogTablet()
                                .read(0L, 4096, FetchIsolation.LOG_END, true)
                                .getRecords();
        ByteBuffer data = ByteBuffer.allocate(wal.sizeInBytes());
        wal.readInto(data, 0);
        assertThat(MemoryLogRecords.pointToByteBuffer(data).batches())
                .singleElement()
                .satisfies(
                        recordBatch -> {
                            DefaultLogRecordBatch batch = (DefaultLogRecordBatch) recordBatch;
                            assertThat(batch.isAppendOnly()).isTrue();
                            assertThat(batch.getStatisticsLength()).isZero();
                        });
    }

    @Test
    void testRetryPreservesAcceptedRows() throws Exception {
        Configuration retryConf = new Configuration(clientConf);
        retryConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        TablePath path = tableNames.tablePath("dedup_retry", "events");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("payload", DataTypes.STRING())
                        .build();
        TableBucket bucket = new TableBucket(createDedupTable(path, schema, "id", 1), 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(bucket);
        AtomicBoolean lost = new AtomicBoolean();
        AtomicInteger stopped = new AtomicInteger(-1);
        RpcClient transport =
                loseCommittedResponse(
                        RpcClient.create(retryConf, TestingClientMetricGroup.newInstance()),
                        path,
                        bucket,
                        lost,
                        stopped);
        MetadataUpdater metadata = new MetadataUpdater(retryConf, transport);
        WriterClient client =
                new WriterClient(
                        retryConf, metadata, TestingWriterMetricGroup.newInstance(), admin);
        try (Table table = conn.getTable(path)) {
            AppendWriter writer =
                    new TableAppend(path, table.getTableInfo(), client).createWriter();
            flushRows(writer, row(1, "first"), row(1, "replacement"), row(2, "second"));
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
    void testReadPartialArrowBatches() throws Exception {
        TablePath path = tableNames.tablePath("dedup_offsets", "partial_arrow_reads");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("payload", DataTypes.STRING())
                        .build();
        long tableId = createDedupTable(path, schema, "id", 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        Configuration batchConf = new Configuration(clientConf);
        batchConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        try (Connection batchConn = ConnectionFactory.createConnection(batchConf);
                Table table = batchConn.getTable(path)) {
            AppendWriter oldWriter = table.newAppend().createWriter();
            flushRows(oldWriter, row(2, "seed"));
            // These distinct compacted INT keys have the same MurmurHash.
            int firstId = 1_283_865_235;
            int lastId = 1_728_804_447;
            flushRows(
                    oldWriter,
                    row(2, "leading"),
                    row(firstId, "first"),
                    row(2, "middle"),
                    row(lastId, "last"),
                    row(lastId, "trailing"));
            flushRows(oldWriter, row(2, "filtered"));

            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 3L);
                assertThat(pollThrough(scanner, bucket, 7L))
                        .extracting(LogRecord::logOffset)
                        .containsExactly(4L);
            }
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                scanner.subscribe(0, 5L);
                assertThat(pollThrough(scanner, bucket, 7L)).isEmpty();
            }
            try (LogScanner scanner = table.newScan().project(new int[] {1}).createLogScanner()) {
                scanner.subscribe(0, 1L);
                assertThat(pollThrough(scanner, bucket, 7L))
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
                scanner.subscribe(0, 7L);
                assertThat(pollThrough(scanner, bucket, 9L))
                        .singleElement()
                        .satisfies(
                                record -> {
                                    assertThat(record.logOffset()).isEqualTo(7L);
                                    assertThat(record.getRow().getFieldCount()).isEqualTo(3);
                                    assertThat(record.getRow().getInt(0)).isEqualTo(4);
                                    assertThat(record.getRow().getString(1).toString())
                                            .isEqualTo("old schema");
                                    assertThat(record.getRow().isNullAt(2)).isTrue();
                                });
            }
        }
    }

    private static List<InternalRow> scanRows(
            Admin admin, Table table, TableBucket bucket, String partition) throws Exception {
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
        try (LogScanner scanner = table.newScan().createLogScanner()) {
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

    static List<LogRecord> pollThrough(LogScanner scanner, TableBucket bucket, long end) {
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

    @Test
    void testCompositeDedupKeysAcrossWriters() throws Exception {
        TablePath path = tableNames.tablePath("dedup_composite", "events");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("k2", DataTypes.STRING().copy(false))
                        .column("payload", DataTypes.STRING())
                        .build();
        long id = createDedupTable(path, schema, "id, k2", 1);
        TableBucket bucket = new TableBucket(id, null, 0);
        GenericRow first = compositeKeyRow(1, "a", "p1");
        GenericRow duplicate = compositeKeyRow(1, "a", "p2");
        GenericRow otherString = compositeKeyRow(1, "b", "p3");
        GenericRow zero = compositeKeyRow(0, "a", "p4");
        Configuration batchConf = new Configuration(clientConf);
        batchConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofSeconds(30));
        try (Connection batchConn = ConnectionFactory.createConnection(batchConf);
                Table table = batchConn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            flushRows(writer, first, duplicate, otherString, zero);
            flushRows(writer, duplicate, compositeKeyRow(1, "b", "ignored"));
            GenericRow multiOnly = compositeKeyRow(1, "c", "multi");
            try (MultiTableWriter multi =
                    batchConn.getMultiTable().newMultiTableWrite().createWriter()) {
                int schemaId = table.getTableInfo().getSchemaId();
                CompletableFuture<?> accepted =
                        multi.write(MultiTableWriteRecord.forAppend(path, multiOnly, schemaId));
                CompletableFuture<?> repeated =
                        multi.write(
                                MultiTableWriteRecord.forAppend(
                                        path, compositeKeyRow(1, "c", "ignored"), schemaId));
                multi.flush();
                accepted.get(30, TimeUnit.SECONDS);
                repeated.get(30, TimeUnit.SECONDS);
            }
            try (LogScanner scanner = table.newScan().createLogScanner()) {
                assertThatThrownBy(() -> ((LogScannerImpl) scanner).pollRecordBatch(Duration.ZERO))
                        .isInstanceOf(UnsupportedOperationException.class)
                        .hasMessage(
                                "Raw Arrow batch polling (pollRecordBatch) is not supported for deduplicating log tables; use poll() instead.");
                scanner.subscribe(0, 0L);
                List<LogRecord> records = pollThrough(scanner, bucket, 7L);
                assertThat(records)
                        .extracting(LogRecord::logOffset)
                        .containsExactly(0L, 2L, 3L, 5L);
                InternalRowListAssert.assertThatRows(
                                records.stream()
                                        .map(LogRecord::getRow)
                                        .collect(Collectors.toList()))
                        .withSchema(schema.getRowType())
                        .isEqualTo(Arrays.asList(first, otherString, zero, multiOnly));
            }
        }
    }

    private static GenericRow compositeKeyRow(int id, String key, String payload) {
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
        long tableId = createDedupTable(path, schema, "id", 1);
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
            flushRows(
                    writer,
                    row(0, "value-0"),
                    row(1, "value-1"),
                    row(2, "value-2"),
                    row(0, "replacement"),
                    row(1, "replacement"),
                    row(2, "replacement"));
            InternalRowListAssert.assertThatRows(scanRows(admin, table, bucket, null))
                    .withSchema(schema.getRowType())
                    .isEqualTo(
                            Arrays.asList(row(0, "value-0"), row(1, "value-1"), row(2, "value-2")));
            assertThatThrownBy(
                            () ->
                                    writer.append(
                                            GenericRow.of(
                                                    null, BinaryString.fromString("invalid"))))
                    .isInstanceOfAny(IllegalArgumentException.class, NullPointerException.class);
            writer.append(row(42, "valid")).get(30, TimeUnit.SECONDS);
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
            try (Connection other = ConnectionFactory.createConnection(clientConf);
                    Table second = other.getTable(path)) {
                TypedAppendWriter<Event> typed = second.newAppend().createTypedWriter(Event.class);
                CompletableFuture<AppendResult> untypedWrite = writer.append(row(7, "untyped"));
                CompletableFuture<AppendResult> typedWrite = typed.append(new Event(7, "typed"));
                writer.flush();
                typed.flush();
                untypedWrite.get(30, TimeUnit.SECONDS);
                typedWrite.get(30, TimeUnit.SECONDS);
                assertThat(scanRows(admin, table, bucket, null))
                        .filteredOn(row -> row.getInt(0) == 7)
                        .singleElement()
                        .satisfies(
                                row ->
                                        assertThat(row.getString(1).toString())
                                                .isIn("typed", "untyped"));
            }
            assertThatThrownBy(() -> leader.appendRecordsToLeader(MemoryLogRecords.EMPTY, -1))
                    .isInstanceOf(InvalidTableException.class);
            int server = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
            FLUSS_CLUSTER_EXTENSION.stopTabletServer(server);
            try (Connection second = ConnectionFactory.createConnection(clientConf);
                    Admin secondAdmin = second.getAdmin();
                    Table recovered = second.getTable(path)) {
                AppendWriter next = recovered.newAppend().createWriter();
                next.append(row(0, "replacement")).get(30, TimeUnit.SECONDS);
                next.append(row(10, "new")).get(30, TimeUnit.SECONDS);
                InternalRowListAssert.assertThatRows(
                                scanRows(secondAdmin, recovered, bucket, null).stream()
                                        .filter(row -> row.getInt(0) != 7)
                                        .collect(Collectors.toList()))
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

    private static RpcClient loseCommittedResponse(
            RpcClient delegate,
            TablePath path,
            TableBucket bucket,
            AtomicBoolean lost,
            AtomicInteger stopped) {
        return new RpcClient() {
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
                CompletableFuture<ApiMessage> response = delegate.sendRequest(node, api, request);
                if (api == ApiKeys.PRODUCE_LOG && lost.compareAndSet(false, true)) {
                    return response.thenApplyAsync(
                            committed -> {
                                assertThat(
                                                ((ProduceLogResponse) committed)
                                                        .getBucketsRespAt(0)
                                                        .hasErrorCode())
                                        .isFalse();
                                try {
                                    FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(path);
                                    int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
                                    stopped.set(leader);
                                    FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
                                } catch (Exception error) {
                                    throw new CompletionException(error);
                                }
                                throw new NetworkException("Committed response was lost");
                            });
                }
                return response;
            }

            @Override
            public void close() throws Exception {
                delegate.close();
            }
        };
    }

    @Test
    void testPartitionInstancesHaveIndependentKeys() throws Exception {
        TablePath path = tableNames.tablePath("dedup_scope", "partitioned");
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.STRING().copy(false))
                        .column("id", DataTypes.INT().copy(false))
                        .build();
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(1)
                                .partitionedBy("dt")
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "dt, id")
                                .build(),
                        false);
        for (String partition : Arrays.asList("a", "b")) {
            admin.createPartition(path, newPartitionSpec("dt", partition), false).get();
        }
        long previous = partitionId(path, "a");
        try (Table table = conn.getTable(path)) {
            flushRows(table.newAppend().createWriter(), row("a", 1), row("b", 1), row("a", 1));
            for (String partition : Arrays.asList("a", "b")) {
                assertThat(
                                scanRows(
                                        admin,
                                        table,
                                        new TableBucket(tableId, partitionId(path, partition), 0),
                                        partition))
                        .hasSize(1);
            }
            assertThatThrownBy(table::newUpsert).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> table.newLookup().createLookuper())
                    .isInstanceOf(IllegalArgumentException.class);
        }
        admin.dropPartition(path, newPartitionSpec("dt", "a"), false).get();
        admin.createPartition(path, newPartitionSpec("dt", "a"), false).get();
        long recreated = partitionId(path, "a");
        assertThat(recreated).isNotEqualTo(previous);
        try (Connection fresh = ConnectionFactory.createConnection(clientConf);
                Table table = fresh.getTable(path)) {
            flushRows(table.newAppend().createWriter(), row("a", 1));
            assertThat(scanRows(admin, table, new TableBucket(tableId, recreated, 0), "a"))
                    .hasSize(1);
        }
    }

    private long partitionId(TablePath path, String name) throws Exception {
        return admin.listPartitionInfos(path).get().stream()
                .filter(partition -> partition.getPartitionName().equals(name))
                .findFirst()
                .get()
                .getPartitionId();
    }

    private long createDedupTable(
            TablePath path, Schema schema, String keys, int buckets, String... bucketKeys)
            throws Exception {
        return createTable(
                path,
                TableDescriptor.builder()
                        .schema(schema)
                        .property(ConfigOptions.TABLE_DEDUP_KEYS, keys)
                        .distributedBy(buckets, bucketKeys)
                        .build(),
                false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBucketKeyCanEqualOrBeSubsetOfDedupKey(boolean subset) throws Exception {
        TablePath path = tableNames.tablePath("dedup_scope", "bucket_keys_" + subset);
        Schema schema =
                Schema.newBuilder()
                        .column("tenant", DataTypes.STRING().copy(false))
                        .column("id", DataTypes.INT().copy(false))
                        .column("payload", DataTypes.STRING())
                        .build();
        long tableId =
                createDedupTable(
                        path,
                        schema,
                        "tenant, id",
                        4,
                        subset ? new String[] {"tenant"} : new String[] {"tenant", "id"});
        try (Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (String tenant : Arrays.asList("a", "b")) {
                flushRows(
                        writer,
                        row(tenant, 0, "first"),
                        row(tenant, 0, "replacement"),
                        row(tenant, 1, "first"),
                        row(tenant, 1, "replacement"));
            }
            List<String> accepted = new ArrayList<>();
            for (int bucket = 0; bucket < 4; bucket++) {
                scanRows(admin, table, new TableBucket(tableId, bucket), null)
                        .forEach(
                                row ->
                                        accepted.add(
                                                row.getString(0)
                                                        + ":"
                                                        + row.getInt(1)
                                                        + ":"
                                                        + row.getString(2)));
            }
            assertThat(accepted)
                    .containsExactlyInAnyOrder("a:0:first", "a:1:first", "b:0:first", "b:1:first");
        }
    }

    /** Event used to verify typed append filtering. */
    public static class Event {
        public Integer id;
        public String payload;

        public Event() {}

        public Event(int id, String payload) {
            this.id = id;
            this.payload = payload;
        }
    }
}
