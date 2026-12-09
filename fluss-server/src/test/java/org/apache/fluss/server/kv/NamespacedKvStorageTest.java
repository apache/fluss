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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.wal.CompactedWalBuilder;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.remote.RemoteLogTestBase;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.function.ThrowingConsumer;

import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Namespaced KV writes, queries, and recovery through real tablet and replica fixtures. */
class NamespacedKvStorageTest extends RemoteLogTestBase {
    private TestingHoldableKvFlushScheduler holdableKvFlushScheduler;

    @Override
    public Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        conf.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, MemorySize.parse("256kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, MemorySize.parse("128kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_POOL_WAIT_TIMEOUT, Duration.ofMillis(10));
        return conf;
    }

    @Override
    protected KvFlushScheduler createTestKvFlushScheduler(Configuration conf) {
        holdableKvFlushScheduler = new TestingHoldableKvFlushScheduler(conf);
        return holdableKvFlushScheduler;
    }

    private NotifyLeaderAndIsrData role(Replica replica, int epoch) {
        return new NotifyLeaderAndIsrData(
                DATA1_PHYSICAL_TABLE_PATH_PK,
                replica.getTableBucket(),
                Collections.singletonList(TABLET_SERVER_ID),
                new LeaderAndIsr(
                        TABLET_SERVER_ID,
                        epoch,
                        Collections.singletonList(TABLET_SERVER_ID),
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        epoch),
                3,
                0L);
    }

    private static final RowType INDEX_PROGRESS_ROW_TYPE =
            KvNamespace.INDEX_PROGRESS.schema((short) 0).getRowType();

    private static void assertWalBatch(
            Iterator<LogRecordBatch> batches, int schemaId, Tuple... expected) throws Exception {
        assertThat(batches).hasNext();
        LogRecordBatch batch = batches.next();
        assertThat((int) batch.schemaId()).isEqualTo(schemaId);
        List<Tuple> actual = new ArrayList<>();
        try (LogRecordReadContext context =
                        LogRecordReadContext.createCompactedRowReadContext(
                                NamespacedKvCodec.WAL_SCHEMA.getRowType(),
                                schemaId,
                                new TestingSchemaGetter(schemaId, NamespacedKvCodec.WAL_SCHEMA));
                CloseableIterator<LogRecord> records = batch.records(context)) {
            while (records.hasNext()) {
                LogRecord record = records.next();
                InternalRow envelope = record.getRow();
                assertThat(envelope.getFieldCount()).isEqualTo(2);
                actual.add(
                        tuple(record.getChangeType(), envelope.getByte(0), envelope.getBytes(1)));
            }
        }
        assertThat(actual).containsExactly(expected);
    }

    private static Tuple expectedData(ChangeType changeType, RowType rowType, Object... values) {
        BinaryRow row = DataTestUtils.compactedRow(rowType, values);
        byte[] payload = new byte[row.getSizeInBytes()];
        row.copyTo(payload, 0);
        return tuple(changeType, (byte) 0, payload);
    }

    private static Tuple expectedProgress(ChangeType changeType, int sourceBucket, long offset) {
        BinaryRow row =
                DataTestUtils.compactedRow(
                        INDEX_PROGRESS_ROW_TYPE, new Object[] {sourceBucket, offset});
        byte[] payload = new byte[Short.BYTES + row.getSizeInBytes()];
        payload[0] = 0;
        payload[1] = 0;
        row.copyTo(payload, Short.BYTES);
        return tuple(changeType, (byte) 1, payload);
    }

    private void registerNamespacedTable(Schema schema, KvFormat format, String... bucketKeys)
            throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_FORMAT.key(), format.toString());
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), "NAMESPACED");
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "COMPACTED");
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                schema,
                DATA1_TABLE_ID_PK,
                bucketKeys.length == 0
                        ? schema.getPrimaryKeyColumnNames()
                        : Arrays.asList(bucketKeys),
                properties);
    }

    private Replica makeNamespacedReplica(Schema schema, TestSnapshotContext context)
            throws Exception {
        registerNamespacedTable(schema, KvFormat.COMPACTED);
        Replica replica =
                makeReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        true,
                        context,
                        TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK));
        replica.makeLeader(role(replica, INITIAL_LEADER_EPOCH));
        return replica;
    }

    private static KvSystemRecord progress(ChangeType type, int sourceBucket, Long offset) {
        return type == ChangeType.DELETE
                ? KvSystemRecord.delete(KvNamespace.INDEX_PROGRESS, row(sourceBucket, offset))
                : KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(sourceBucket, offset));
    }

    private static KvRecordBatch data(Replica replica, int schemaId, Object[]... rows)
            throws Exception {
        Schema schema = replica.getSchemaGetter().getSchema(schemaId);
        return serializedBatch(
                replica,
                schemaId,
                builder -> {
                    CompactedKeyEncoder keys =
                            new CompactedKeyEncoder(
                                    schema.getRowType(), schema.getPrimaryKeyIndexes());
                    for (Object[] fields : rows) {
                        BinaryRow data = DataTestUtils.compactedRow(schema.getRowType(), fields);
                        builder.append(keys.encodeKey(data), data);
                    }
                });
    }

    private static KvRecordBatch serializedBatch(
            Replica replica, int schemaId, ThrowingConsumer<KvRecordBatchBuilder, Exception> append)
            throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        replica.getTableInfo().getTableConfig().getKvFormat())) {
            append.accept(builder);
            return DefaultKvRecordBatch.pointToBytesView(builder.build());
        }
    }

    private static void assertLookupValue(
            Replica replica, KvNamespace namespace, int schemaId, byte[] key, InternalRow expected)
            throws IOException {
        assertNamespacedValue(
                replica,
                namespace,
                schemaId,
                replica.getKvTablet().lookupPhysicalKey(key).value(),
                expected);
    }

    private static void assertRocksDbValue(
            Replica replica, KvNamespace namespace, int schemaId, byte[] key, InternalRow expected)
            throws IOException {
        assertNamespacedValue(
                replica,
                namespace,
                schemaId,
                replica.getKvTablet().getRocksDBKv().get(key),
                expected);
    }

    private static void assertNamespacedValue(
            Replica replica,
            KvNamespace namespace,
            int schemaId,
            byte[] value,
            InternalRow expectedRow) {
        SchemaGetter schemas =
                namespace == KvNamespace.DATA
                        ? replica.getSchemaGetter()
                        : new TestingSchemaGetter(0, KvNamespace.INDEX_PROGRESS.schema((short) 0));
        BinaryValue actual =
                new ValueDecoder(
                                schemas,
                                replica.getTableInfo().getTableConfig().getKvFormat(),
                                replica.getKvTablet().getKvValueLayout())
                        .decodeValue(value);
        assertThat(actual.schemaId).isEqualTo((short) schemaId);
        assertThatRow(actual.row)
                .withSchema(schemas.getSchema(schemaId).getRowType())
                .isEqualTo(expectedRow);
    }

    private static Iterator<LogRecordBatch> namespacedWal(Replica replica) throws IOException {
        return replica.getLogTablet()
                .read(0, Integer.MAX_VALUE, FetchIsolation.LOG_END, false)
                .getRecords()
                .batches()
                .iterator();
    }

    @Test
    void testSerializedAllPrimaryKeyBatchUsesSchemaOrder() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT().copy(false))
                        .column("b", DataTypes.STRING().copy(false))
                        .primaryKey("b", "a")
                        .build();
        Replica replica = makeNamespacedReplica(schema, null);
        holdableKvFlushScheduler.holdFlushes();
        BinaryRow data = DataTestUtils.compactedRow(schema.getRowType(), new Object[] {7, "key"});
        byte[] key =
                new CompactedKeyEncoder(schema.getRowType(), schema.getPrimaryKeyIndexes())
                        .encodeKey(data);
        byte[] physicalKey = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key);
        KvRecordBatch source = data(replica, 1, new Object[] {7, "key"});
        source.ensureValid();
        put(replica, source);
        put(replica, source, progress(ChangeType.UPDATE_AFTER, 3, 41L));
        assertLookupValue(replica, KvNamespace.DATA, 1, physicalKey, row(7, "key"));
        Iterator<LogRecordBatch> batches = namespacedWal(replica);
        assertWalBatch(batches, 1, expectedData(ChangeType.INSERT, schema.getRowType(), 7, "key"));
        assertWalBatch(
                batches,
                1,
                expectedData(ChangeType.UPDATE_BEFORE, schema.getRowType(), 7, "key"),
                expectedData(ChangeType.UPDATE_AFTER, schema.getRowType(), 7, "key"),
                expectedProgress(ChangeType.UPDATE_AFTER, 3, 41L));
        assertThat(batches).isExhausted();
    }

    @Test
    void testNamespacedWalRecoveryAcrossDataSchemas() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        put(
                replica,
                data(replica, 1, new Object[] {1, "old"}),
                progress(ChangeType.UPDATE_AFTER, 1, 10L));
        Schema newer =
                Schema.newBuilder()
                        .fromSchema(DATA1_SCHEMA_PK)
                        .column("added", DataTypes.BIGINT())
                        .build();
        zkClient.registerSchema(DATA1_TABLE_PATH_PK, newer, 2);
        serverMetadataCache.updateLatestSchema(DATA1_TABLE_ID_PK, new SchemaInfo(newer, 2));
        put(
                replica,
                data(replica, 2, new Object[] {2, "new", 99L}),
                progress(ChangeType.UPDATE_AFTER, 1, 20L));
        replica.getKvTablet()
                .putAsLeader(
                        genKvRecordBatch(
                                (short) 2, newer.getRowType(), new Object[] {2, "ordinary", 100L}),
                        null);
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        put(replica, data(replica, 1, new Object[] {3, "old-schema"}));
        Iterator<LogRecordBatch> batches = namespacedWal(replica);
        assertWalBatch(
                batches,
                1,
                expectedData(ChangeType.INSERT, DATA1_SCHEMA_PK.getRowType(), 1, "old"),
                expectedProgress(ChangeType.UPDATE_AFTER, 1, 10L));
        assertWalBatch(
                batches,
                2,
                expectedData(ChangeType.INSERT, newer.getRowType(), 2, "new", 99L),
                expectedProgress(ChangeType.UPDATE_AFTER, 1, 20L));
        assertWalBatch(
                batches,
                2,
                expectedData(ChangeType.UPDATE_BEFORE, newer.getRowType(), 2, "new", 99L),
                expectedData(ChangeType.UPDATE_AFTER, newer.getRowType(), 2, "ordinary", 100L));
        assertWalBatch(
                batches,
                2,
                expectedData(ChangeType.INSERT, newer.getRowType(), 3, "old-schema", null));
        assertThat(batches).isExhausted();
        replica.makeFollower(role(replica, 1));
        replica.makeLeader(role(replica, 2));
        KvTablet tablet = replica.getKvTablet();
        assertLookupValue(replica, KvNamespace.DATA, 1, new byte[] {0, 1}, row(1, "old"));
        assertLookupValue(
                replica, KvNamespace.DATA, 2, new byte[] {0, 2}, row(2, "ordinary", 100L));
        assertLookupValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 20L));
        assertThat(tablet.getRowCount()).isEqualTo(2);
    }

    @Test
    void testNamespacedSnapshotAndOrderedSourceRecovery(@TempDir File snapshotDir)
            throws Exception {
        ManuallyTriggeredScheduledExecutorService snapshotScheduler =
                new ManuallyTriggeredScheduledExecutorService();
        TestingCompletedKvSnapshotCommitter snapshotStore =
                new TestingCompletedKvSnapshotCommitter();
        TestSnapshotContext context =
                new TestSnapshotContext(snapshotDir.getPath(), snapshotStore, snapshotScheduler);
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, context);
        put(
                replica,
                data(
                        replica,
                        1,
                        new Object[] {1, "old"},
                        new Object[] {2, "initial"},
                        new Object[] {4, "untouched"}),
                progress(ChangeType.UPDATE_AFTER, 2, 10L));
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        flushAndWait(replica.getKvTablet(), replica.getLocalLogEndOffset());
        snapshotScheduler.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                snapshotStore.waitUntilSnapshotComplete(replica.getTableBucket(), 0);
        assertThat(replica.getKvTablet().getRowCount()).isEqualTo(3);
        holdableKvFlushScheduler.holdFlushes();
        KvRecordBatch source =
                serializedBatch(
                        replica,
                        1,
                        builder -> {
                            builder.append(new byte[] {1}, null);
                            for (String value : Arrays.asList("first", "second")) {
                                builder.append(
                                        new byte[] {2},
                                        DataTestUtils.compactedRow(
                                                DATA1_SCHEMA_PK.getRowType(),
                                                new Object[] {2, value}));
                            }
                        });
        source.ensureValid();
        put(replica, source, progress(ChangeType.UPDATE_AFTER, 1, 20L));
        KvTablet tablet = replica.getKvTablet();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isDeleted()).isTrue();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        flushNamespaced(replica);
        byte[] committedData = tablet.getRocksDBKv().get(new byte[] {0, 2});
        assertNamespacedValue(replica, KvNamespace.DATA, 1, committedData, row(2, "second"));
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 1})).isNotNull();
        assertThat(tablet.getRowCount()).isEqualTo(2);
        long copiedEnd = replica.getLocalLogEndOffset();
        remoteLogManager.registerReplica(replica);
        remoteLogManager.startLogTiering(replica);
        replica.getLogTablet().roll(Optional.empty());
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        assertThat(
                        remoteLogManager
                                .remoteLogTablet(replica.getTableBucket())
                                .getRemoteLogEndOffset())
                .hasValue(copiedEnd);
        long remoteEnd =
                remoteLogManager
                        .remoteLogTablet(replica.getTableBucket())
                        .getRemoteLogEndOffset()
                        .getAsLong();
        int remoteReads = remoteLogStorage.fetchLogDataInvocationCount();
        put(
                replica,
                serializedBatch(
                        replica,
                        1,
                        builder -> {
                            builder.append(new byte[] {4}, null);
                            builder.append(
                                    new byte[] {3},
                                    DataTestUtils.compactedRow(
                                            DATA1_SCHEMA_PK.getRowType(),
                                            new Object[] {3, "pending"}));
                        }),
                progress(ChangeType.UPDATE_AFTER, 1, 30L),
                progress(ChangeType.DELETE, 2, null));
        FileLogRecords tail =
                (FileLogRecords)
                        replica.getLogTablet()
                                .read(remoteEnd, Integer.MAX_VALUE, FetchIsolation.LOG_END, true)
                                .getRecords();
        ByteBuffer ownedTail = ByteBuffer.allocate(tail.sizeInBytes());
        tail.readInto(ownedTail, 0);
        MemoryLogRecords savedTail = MemoryLogRecords.pointToByteBuffer(ownedTail);
        replica.makeFollower(role(replica, 1));
        // Match follower bootstrap from the uploaded manifest, retaining independently owned tail
        // bytes.
        replica.truncateFullyAndStartAt(remoteEnd);
        replica.appendRecordsToFollower(savedTail);
        assertThat(snapshot.getLogOffset())
                .isLessThan(replica.getLogTablet().localLogStartOffset());
        assertThat(replica.getLogTablet().localLogStartOffset()).isEqualTo(remoteEnd);
        assertThat(replica.getLogTablet().getHighWatermark()).isEqualTo(remoteEnd);
        replica.makeLeader(role(replica, 2));
        assertThat(remoteLogStorage.fetchLogDataInvocationCount()).isGreaterThan(remoteReads);
        tablet = replica.getKvTablet();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 2})).isEqualTo(committedData);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNull();
        assertRocksDbValue(replica, KvNamespace.DATA, 1, new byte[] {0, 4}, row(4, "untouched"));
        assertRocksDbValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 20L));
        assertRocksDbValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 2}, row(2, 10L));
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 4}).isDeleted()).isTrue();
        assertThat(tablet.lookupPhysicalKey(new byte[] {1, 2}).isDeleted()).isTrue();
        byte[] pendingData = tablet.lookupPhysicalKey(new byte[] {0, 3}).value();
        assertNamespacedValue(replica, KvNamespace.DATA, 1, pendingData, row(3, "pending"));
        byte[] pendingProgress = tablet.lookupPhysicalKey(new byte[] {1, 1}).value();
        assertNamespacedValue(replica, KvNamespace.INDEX_PROGRESS, 0, pendingProgress, row(1, 30L));
        assertThat(tablet.getFlushedLogOffset()).isLessThan(replica.getLocalLogEndOffset());
        assertThat(tablet.getRowCount()).isEqualTo(2);
        flushNamespaced(replica);
        assertThat(tablet.getRowCount()).isEqualTo(2);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 3})).isEqualTo(pendingData);
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 1})).isEqualTo(pendingProgress);
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 2})).isNull();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testNamespacedSystemSchemaRecovery(int systemSchemaId) throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        BinaryRow progress =
                DataTestUtils.compactedRow(INDEX_PROGRESS_ROW_TYPE, new Object[] {1, 10L});
        byte[] payload = new byte[Short.BYTES + progress.getSizeInBytes()];
        payload[0] = (byte) systemSchemaId;
        progress.copyTo(payload, Short.BYTES);
        CompactedWalBuilder wal =
                new CompactedWalBuilder(
                        1,
                        NamespacedKvCodec.WAL_SCHEMA.getRowType(),
                        new TestingMemorySegmentPool(1024));
        try {
            wal.append(ChangeType.INSERT, row((byte) 1, payload));
            replica.getLogTablet().appendAsLeader(wal.build());
        } finally {
            wal.deallocate();
        }
        replica.getLogTablet()
                .maybeIncrementHighWatermark(new LogOffsetMetadata(replica.getLocalLogEndOffset()));
        replica.makeFollower(role(replica, 1));
        if (systemSchemaId == 1) {
            assertThatThrownBy(() -> replica.makeLeader(role(replica, 2)))
                    .hasRootCauseMessage("Unknown INDEX_PROGRESS schema id: 1");
            assertThat(replica.isLeader()).isFalse();
        } else {
            // INSERT is retained in historical system WAL even though new upserts use UPDATE_AFTER.
            replica.makeLeader(role(replica, 2));
            assertLookupValue(
                    replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 10L));
            assertThat(replica.getKvTablet().getRowCount()).isZero();
        }
    }

    private void flushNamespaced(Replica replica) throws Exception {
        KvTablet tablet = replica.getKvTablet();
        long end = replica.getLocalLogEndOffset();
        tablet.requestFlush(end, NOPErrorHandler.INSTANCE);
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(tablet.getFlushedLogOffset()).isEqualTo(end);
    }

    private static LogAppendInfo put(
            Replica replica, KvRecordBatch source, KvSystemRecord... systemRecords)
            throws Exception {
        return replica.getKvTablet()
                .putAsLeader(source, null, MergeMode.DEFAULT, Arrays.asList(systemRecords));
    }

    @Test
    void testEmptyDataPreservesWriterSequence() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvRecordTestUtils.KvRecordBatchFactory factory =
                KvRecordTestUtils.KvRecordBatchFactory.of(1);
        put(replica, data(replica, 1), progress(ChangeType.UPDATE_AFTER, 1, 10L));
        KvRecordBatch source = factory.ofRecords(Collections.emptyList(), 100L, 0);
        put(replica, source);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(2);
        assertThat(put(replica, source, progress(ChangeType.UPDATE_AFTER, 1, 20L)).duplicated())
                .isTrue();
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(2);
        assertLookupValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 10L));
        put(
                replica,
                factory.ofRecords(Collections.emptyList(), 100L, 1),
                progress(ChangeType.UPDATE_AFTER, 1, 30L));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(3);
        flushNamespaced(replica);
        KvTablet tablet = replica.getKvTablet();
        assertRocksDbValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 30L));
        assertThat(tablet.getRowCount()).isZero();
        assertThat(tablet.limitScan(10)).isEmpty();
        assertThat(tablet.openScan("namespaced-empty-data", -1L, 0L).getContext()).isNull();
        KvRecordTestUtils.KvRecordFactory rows =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
        long beforeDelete = replica.getLocalLogEndOffset();
        put(
                replica,
                factory.ofRecords(rows.ofRecord(new byte[] {99}, null)),
                progress(ChangeType.UPDATE_AFTER, 1, 40L));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(beforeDelete + 1);
        flushNamespaced(replica);
        assertRocksDbValue(replica, KvNamespace.INDEX_PROGRESS, 0, new byte[] {1, 1}, row(1, 40L));
        assertThat(tablet.getRowCount()).isZero();
    }

    @Test
    void testNamespacedRejectsIndexedFormat() throws Exception {
        registerNamespacedTable(DATA1_SCHEMA_PK, KvFormat.INDEXED);
        Replica replica =
                makeReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        true,
                        null,
                        TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK));
        assertThatThrownBy(() -> replica.makeLeader(role(replica, INITIAL_LEADER_EPOCH)))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Namespaced KV requires COMPACTED format");
    }

    @Test
    void testInvalidSystemRowsAreRejectedBeforeAnyWrite() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        KvTablet tablet = replica.getKvTablet();
        KvRecordBatch data = data(replica, 1, new Object[] {1, "data"});
        List<List<KvSystemRecord>> invalid =
                Arrays.asList(
                        null,
                        Collections.singletonList(null),
                        Collections.singletonList(
                                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(1))),
                        Collections.singletonList(
                                KvSystemRecord.upsert(
                                        KvNamespace.INDEX_PROGRESS, row(new Object[] {null, 1L}))),
                        Collections.singletonList(
                                KvSystemRecord.upsert(KvNamespace.INDEX_PROGRESS, row(1, null))));
        for (List<KvSystemRecord> records : invalid) {
            assertThatThrownBy(() -> tablet.putAsLeader(data, null, MergeMode.DEFAULT, records))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(replica.getLocalLogEndOffset()).isZero();
            assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        }
    }

    @Test
    void testNamespacedAdmissionRejectsOversizedBatch() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvTablet kvTablet = replica.getKvTablet();
        KvRecordBatch smallSource = data(replica, 1, new Object[] {1, "data"});
        List<KvSystemRecord> progress =
                Collections.nCopies(6000, progress(ChangeType.UPDATE_AFTER, 1, Long.MAX_VALUE));
        assertThatThrownBy(
                        () -> kvTablet.putAsLeader(smallSource, null, MergeMode.DEFAULT, progress))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(replica.getLocalLogEndOffset()).isZero();
        assertThat(kvTablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        kvTablet.putAsLeader(
                data(replica, 1),
                null,
                MergeMode.DEFAULT,
                Collections.singletonList(progress(ChangeType.DELETE, 1, null)));
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(1);
        assertThat(kvTablet.lookupPhysicalKey(new byte[] {1, 1}).isDeleted()).isTrue();
    }

    @Test
    void testNamespacedAppendFailureRollsBackState() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        KvTablet tablet = replica.getKvTablet();
        KvRecordTestUtils.KvRecordBatchFactory factory =
                KvRecordTestUtils.KvRecordBatchFactory.of(1);
        put(replica, factory.ofRecords(Collections.emptyList(), 100L, 0));
        KvRecordTestUtils.KvRecordFactory rows =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
        List<KvRecord> data =
                Collections.singletonList(rows.ofRecord(new byte[] {1}, new Object[] {1, "data"}));
        KvSystemRecord progress = progress(ChangeType.UPDATE_AFTER, 1, 10L);
        long before = replica.getLocalLogEndOffset();
        assertThatThrownBy(() -> put(replica, factory.ofRecords(data, 100L, 2), progress))
                .isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(before);
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        assertThat(tablet.lookupPhysicalKey(new byte[] {1, 1}).isPresent()).isFalse();
        assertThat(tablet.getRowCount()).isZero();
        put(replica, factory.ofRecords(data, 100L, 1), progress);
        flushNamespaced(replica);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 1})).isNotNull();
        assertThat(tablet.getRowCount()).isEqualTo(1);
    }

    @Test
    void testNamespacedWalAllocationFailureRollsBackState() throws Exception {
        Replica replica = makeNamespacedReplica(DATA1_SCHEMA_PK, null);
        holdableKvFlushScheduler.holdFlushes();
        LazyMemorySegmentPool pool = kvManager.getMemorySegmentPool();
        int usedPages = pool.usedPages();
        List<MemorySegment> held =
                pool.allocatePages((int) (pool.totalSize() / pool.pageSize()) - 1);
        KvRecordBatch source = data(replica, 1, new Object[] {1, "data"});
        List<KvSystemRecord> progress =
                Collections.nCopies(pool.pageSize() / 4, progress(ChangeType.UPDATE_AFTER, 1, 10L));
        try {
            // DATA and the first system rows fit the remaining page. Subsequent WAL rows wait
            // for a page held by another writer and fail at the configured production timeout.
            assertThatThrownBy(
                            () ->
                                    replica.getKvTablet()
                                            .putAsLeader(source, null, MergeMode.DEFAULT, progress))
                    .isInstanceOf(EOFException.class);
        } finally {
            pool.returnAll(held);
        }
        assertThat(pool.usedPages()).isEqualTo(usedPages);
        KvTablet tablet = replica.getKvTablet();
        assertThat(replica.getLocalLogEndOffset()).isZero();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 1}).isPresent()).isFalse();
        assertThat(tablet.lookupPhysicalKey(new byte[] {1, 1}).isPresent()).isFalse();
        put(replica, source, progress.get(0));
        flushNamespaced(replica);
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1})).isNotNull();
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 1})).isNotNull();
        assertThat(tablet.getRowCount()).isEqualTo(1);
    }

    @Test
    void testManagerDataQueriesAndWriteViews() throws Exception {
        conf.set(ConfigOptions.KV_USE_PREFIX_BLOOM_FILTER, true);
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.TINYINT().copy(false))
                        .column("b", DataTypes.TINYINT().copy(false))
                        .primaryKey("a", "b")
                        .build();
        registerNamespacedTable(schema, KvFormat.COMPACTED, "a");
        makeKvTableAsLeader(DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, 1);
        Replica replica =
                replicaManager.getReplicaOrException(new TableBucket(DATA1_TABLE_ID_PK, 1));
        assertThat(replica.getTableInfo().getBucketKeys()).containsExactly("a");
        KvTablet tablet = replica.getKvTablet();
        holdableKvFlushScheduler.holdFlushes();
        TableBucket bucket = replica.getTableBucket();
        List<byte[]> keys = Arrays.asList(new byte[] {0, 0, 2}, new byte[] {0, 1, 2});
        assertThat(replica.lookupsFromBufferOrKv(keys)).containsOnlyNulls();
        CompletableFuture<Map<TableBucket, LookupResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.lookups(
                true,
                20000,
                1,
                Collections.singletonMap(bucket, keys),
                (short) 1,
                future::complete);
        LookupResultForBucket result = future.get(5, TimeUnit.SECONDS).get(bucket);
        assertThat(result.failed()).isFalse();
        assertThat(result.lookupValues()).hasSize(2).doesNotContainNull();
        KvSystemRecord system = progress(ChangeType.UPDATE_AFTER, 1, 20L);
        put(replica, data(replica, 1), system);
        assertThat(replica.lookupsFromBufferOrKv(keys)).doesNotContainNull();
        assertThat(replica.lookups(keys)).containsOnlyNulls();
        assertThat(tablet.lookupPhysicalKey(new byte[] {0, 0, 0, 2}).isPresent()).isFalse();
        flushNamespaced(replica);
        assertThat(replica.lookups(keys)).doesNotContainNull();
        assertThat(tablet.getRocksDBKv().get(new byte[] {1, 2})).isNull();
        assertThat(tablet.getRocksDBKv().get(new byte[] {0, 1, 2})).isNotNull();
        assertThat(replica.prefixLookup(new byte[] {0, 0})).hasSize(1);
        assertThat(replica.prefixLookup(new byte[] {0})).hasSize(2);
        assertThat(tablet.prefixLookup(new byte[] {1})).hasSize(1);
        assertThat(tablet.multiGet(Collections.singletonList(new byte[] {1, 1})))
                .doesNotContainNull();
        for (byte[] invalid : new byte[][] {new byte[0], new byte[] {1}, new byte[] {2}}) {
            assertThatThrownBy(() -> replica.lookups(Collections.singletonList(invalid)))
                    .isInstanceOf(InvalidRequestException.class);
            assertThatThrownBy(() -> replica.prefixLookup(invalid))
                    .isInstanceOf(InvalidRequestException.class);
        }
        put(
                replica,
                serializedBatch(replica, 1, builder -> builder.append(new byte[] {0, 2}, null)));
        assertThat(replica.lookupsFromBufferOrKv(Collections.singletonList(new byte[] {0, 0, 2})))
                .containsOnlyNulls();
        assertThat(replica.lookups(Collections.singletonList(new byte[] {0, 0, 2})))
                .doesNotContainNull();
        flushNamespaced(replica);
        assertThat(replica.lookups(Collections.singletonList(new byte[] {0, 0, 2})))
                .containsOnlyNulls();
        assertThat(replica.lookups(Collections.singletonList(keys.get(1)))).doesNotContainNull();
        assertThat(tablet.getRowCount()).isEqualTo(1);
        assertThat(tablet.limitScan(10)).hasSize(1);
        try (ScannerContext scan = tablet.openScan("namespaced-data", -1L, 0L).getContext()) {
            assertThat(scan).isNotNull();
            assertThat(scan.isValid()).isTrue();
            scan.advance();
            assertThat(scan.isValid()).isFalse();
        }
        put(replica, data(replica, 1), progress(ChangeType.DELETE, 1, null));
        assertThat(tablet.lookupPhysicalKey(new byte[] {1, 1}).isDeleted()).isTrue();
        flushNamespaced(replica);
        assertThat(tablet.getRowCount()).isEqualTo(1);
        assertThat(tablet.getRocksDBKv().limitScan(10, null)).hasSize(1);
    }
}
