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
import org.apache.fluss.exception.DeletionDisabledException;
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.record.KvRecordTestUtils.MutationRecordEntry;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.kv.KvTabletTestUtils.createKvTablet;
import static org.apache.fluss.server.kv.KvTabletTestUtils.createLogTablet;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.utils.IOUtils.closeAll;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests {@link KvTablet} write paths with sequence groups. */
class KvTabletSequenceGroupTest {

    private static final Schema ORDERS =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pay", DataTypes.INT())
                    .column("pay_seq", DataTypes.INT())
                    .column("ship", DataTypes.INT())
                    .column("ship_seq", DataTypes.INT())
                    .primaryKey("id")
                    .sequenceGroup(
                            Schema.SequenceGroup.builder("payment")
                                    .sequenceBy("pay_seq")
                                    .columns("pay")
                                    .build())
                    .sequenceGroup(
                            Schema.SequenceGroup.builder("shipping")
                                    .sequenceBy("ship_seq")
                                    .columns("ship")
                                    .removeRecordOnDelete(true)
                                    .build())
                    .build();

    private final ManualClock clock = new ManualClock(1000L);
    private final Configuration conf = new Configuration();
    private final KvRecordBatchFactory batches = KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);

    private @TempDir File tempDir;
    private TestingSchemaGetter schemaGetter;
    private LogTablet logTablet;
    private KvTablet kvTablet;
    private final KvFlushScheduler flushScheduler = new KvFlushScheduler(conf);
    private final RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);

    @AfterEach
    void tearDown() throws Exception {
        closeAll(
                kvTablet == null ? null : kvTablet::close,
                logTablet == null ? null : logTablet::close,
                flushScheduler,
                allocator);
    }

    @Test
    void testSkippedInsertPreservesStateOffsetAndAutoIncrement() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("uid", DataTypes.INT())
                        .primaryKey("id")
                        .enableAutoIncrement("uid")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .columns("v")
                                        .build())
                        .build();
        initTablet(schema, Collections.emptyMap());
        RowType type = schema.getRowType();
        KvRecordFactory records = KvRecordFactory.of(type);
        byte[] key = "k1".getBytes();
        int[] targets = {0, 1, 2};
        KvRecord skipped = records.ofRecord(key, new Object[] {1, 8, null, null});
        KvRecordBatch first = batches.ofRecords(Collections.singletonList(skipped), 42L, 0);
        kvTablet.putAsLeader(first, targets);
        LogRecordBatch empty = readLogRecords(0L).batches().iterator().next();
        assertThat(empty.getRecordCount()).isZero();
        assertThat(empty.writerId()).isEqualTo(42L);
        assertThat(empty.batchSequence()).isZero();
        kvTablet.putAsLeader(first, targets);
        assertThat(logTablet.localLogEndOffset()).isOne();
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();

        KvRecord valid = records.ofRecord(key, new Object[] {1, 9, 10, null});
        kvTablet.putAsLeader(batches.ofRecords(Collections.singletonList(valid), 42L, 1), targets);
        assertChanges(type, 1L, Collections.singletonList(INSERT), new Object[] {1, 9, 10, 1});
    }

    private void assertChanges(
            RowType type, long offset, List<ChangeType> changes, Object[]... rows)
            throws Exception {
        assertThat(logTablet.localLogEndOffset()).isEqualTo(offset + rows.length);
        LogRecordBatch batch = readLogRecords(offset).batches().iterator().next();
        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                type, DEFAULT_SCHEMA_ID, schemaGetter);
                CloseableIterator<LogRecord> records = batch.records(context)) {
            for (int i = 0; i < rows.length; i++) {
                LogRecord record = records.next();
                assertThat(record.logOffset()).isEqualTo(offset + i);
                assertThat(record.getChangeType()).isEqualTo(changes.get(i));
                assertThatRow(record.getRow()).withSchema(type).isEqualTo(row(rows[i]));
            }
            assertThat(records.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSequenceGroupNoOpWithWalOrSkipUnchanged(boolean wal) throws Exception {
        initTablet(
                ORDERS,
                wal
                        ? Collections.singletonMap(ConfigOptions.TABLE_CHANGELOG_IMAGE.key(), "WAL")
                        : Collections.singletonMap(
                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true"));
        RowType type = ORDERS.getRowType();
        KvRecordFactory records = KvRecordFactory.of(type);
        byte[] key = "k1".getBytes();
        Object[] stored = {1, 9, 100, 7, 200};
        Object[] first = {1, 8, 95, 6, 201};
        Object[] cleared = {1, null, 110, 6, 201};
        MutationRecordEntry insert =
                MutationRecordEntry.of(MutationType.UPSERT, records.ofRecord(key, first));
        MutationRecordEntry clear =
                delete(records.ofRecord(key, new Object[] {1, null, 110, null, 199}));
        MutationRecordEntry retry =
                MutationRecordEntry.of(MutationType.UPSERT, records.ofRecord(key, stored));
        MutationRecordEntry remove =
                delete(records.ofRecord(key, new Object[] {1, null, null, null, 201}));
        kvTablet.putAsLeader(
                batches.ofRecordsWithMutationType(
                        Arrays.asList(insert, clear, retry, remove, retry)),
                null);
        if (wal) {
            List<ChangeType> changes = Arrays.asList(INSERT, UPDATE_AFTER, DELETE, INSERT);
            assertChanges(type, 0L, changes, first, cleared, cleared, stored);
        } else {
            List<ChangeType> changes =
                    Arrays.asList(INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE, INSERT);
            assertChanges(type, 0L, changes, first, first, cleared, cleared, stored);
        }
        long afterInsert = logTablet.localLogEndOffset();
        if (!wal) {
            kvTablet.putAsLeader(batches.ofRecords(records.ofRecord(key, stored)), null);
        }
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, new Object[] {1, 8, 99, 6, 199})), null);

        for (LogRecordBatch batch : readLogRecords(afterInsert).batches()) {
            assertThat(batch.getRecordCount()).isZero();
        }
        assertOrder(key, stored);
    }

    @Test
    void testSequenceGroupsWithinBatchAndAfterFlush() throws Exception {
        initTablet(
                ORDERS,
                Collections.singletonMap(
                        ConfigOptions.TABLE_KV_VALUE_ENCODING.key(),
                        KvValueEncoding.KEY_EXCLUDED.name()));
        RowType type = ORDERS.getRowType();
        KvRecordFactory records = KvRecordFactory.of(type);
        Object[] initial = {1, null, null, 1, 200};
        byte[] key =
                CompactedKeyEncoder.createKeyEncoder(type, ORDERS.getPrimaryKeyColumnNames())
                        .encodeKey(compactedRow(type, initial));
        Object[] paid = {1, 2, 102, 1, 200};
        Object[] shipped = {1, 2, 102, 3, 202};
        kvTablet.putAsLeader(
                batches.ofRecords(
                        records.ofRecord(key, new Object[] {1, 1, null, 1, 200}),
                        records.ofRecord(key, new Object[] {1, 2, 102, 2, 199}),
                        records.ofRecord(key, new Object[] {1, 3, 101, 3, 202}),
                        records.ofRecord(key, new Object[] {1, 4, 101, 4, 201})),
                null);
        assertChanges(
                type,
                0L,
                Arrays.asList(INSERT, UPDATE_BEFORE, UPDATE_AFTER, UPDATE_BEFORE, UPDATE_AFTER),
                initial,
                initial,
                paid,
                paid,
                shipped);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        kvTablet.maybeAdvanceHighWatermark(logTablet.getLocalEndOffsetMetadata());
        assertThat(kvTablet.multiGet(Collections.singletonList(key)).get(0).toByteArray())
                .containsExactly(
                        ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, compactedRow(type, shipped)));
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, new Object[] {1, 5, 101, 5, 203})), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        kvTablet.maybeAdvanceHighWatermark(logTablet.getLocalEndOffsetMetadata());
        assertThat(kvTablet.multiGet(Collections.singletonList(key)).get(0).toByteArray())
                .containsExactly(
                        ValueEncoder.encodeValue(
                                DEFAULT_SCHEMA_ID,
                                compactedRow(type, new Object[] {1, 2, 102, 5, 203})));
    }

    @ParameterizedTest
    @EnumSource(DeleteBehavior.class)
    void testOverwriteDelete(DeleteBehavior behavior) throws Exception {
        initTablet(
                ORDERS,
                Collections.singletonMap(
                        ConfigOptions.TABLE_DELETE_BEHAVIOR.key(), behavior.name()));
        KvRecordFactory records = KvRecordFactory.of(ORDERS.getRowType());
        byte[] key = "k1".getBytes();
        KvRecord current = records.ofRecord(key, new Object[] {1, 2, 100, 3, 200});
        kvTablet.putAsLeader(batches.ofRecords(current), null);
        assertThatThrownBy(
                        () ->
                                kvTablet.putAsLeader(
                                        batches.ofRecordsWithMutationType(
                                                Collections.singletonList(delete(current))),
                                        null,
                                        MergeMode.OVERWRITE))
                .isInstanceOf(InvalidKvMutationException.class);
        assertOrder(key, 1, 2, 100, 3, 200);
        int[] pay = {0, 1, 2};
        for (int[] targets : new int[][] {pay, null}) {
            KvRecordBatch delete = batches.ofRecords(records.ofRecord(key, null));
            if (behavior == DeleteBehavior.DISABLE) {
                assertThatThrownBy(() -> kvTablet.putAsLeader(delete, targets, MergeMode.OVERWRITE))
                        .isInstanceOf(DeletionDisabledException.class);
                assertOrder(key, 1, 2, 100, 3, 200);
                continue;
            }
            long offset = logTablet.localLogEndOffset();
            kvTablet.putAsLeader(delete, targets, MergeMode.OVERWRITE);
            if (behavior == DeleteBehavior.IGNORE) {
                assertOrder(key, 1, 2, 100, 3, 200);
                assertThat(readLogRecords(offset).batches().iterator().next().getRecordCount())
                        .isZero();
            } else if (targets != null) {
                assertOrder(key, 1, null, null, 3, 200);
            } else {
                assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0))
                        .isNull();
            }
        }
    }

    @Test
    void testOverwriteWithSkipUnchanged() throws Exception {
        initTablet(
                ORDERS,
                Collections.singletonMap(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true"));
        KvRecord record =
                KvRecordFactory.of(ORDERS.getRowType())
                        .ofRecord("k1", new Object[] {1, 2, 100, 3, 200});
        assertThatThrownBy(
                        () ->
                                kvTablet.putAsLeader(
                                        batches.ofRecords(record), null, MergeMode.OVERWRITE))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("table.upsert.skip-unchanged");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testOverwriteIgnoresSequenceGroupsOnFullAndPartialWrites(boolean wal) throws Exception {
        initTablet(
                ORDERS,
                Collections.singletonMap(
                        ConfigOptions.TABLE_CHANGELOG_IMAGE.key(), wal ? "WAL" : "FULL"));
        RowType type = ORDERS.getRowType();
        KvRecordFactory records = KvRecordFactory.of(type);
        byte[] key = "k1".getBytes();
        Object[] initial = {1, 2, 100, 3, 200};
        kvTablet.putAsLeader(batches.ofRecords(records.ofRecord(key, initial)), null);

        Object[] restored = {1, 4, 99, 5, 199};
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, restored)), null, MergeMode.OVERWRITE);
        assertOrder(key, restored);
        assertUpdate(wal, 1L, initial, restored);

        int[] pay = {0, 1, 2};
        long offset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, new Object[] {1, 6, 50, null, null})),
                pay,
                MergeMode.OVERWRITE);
        Object[] partial = {1, 6, 50, 5, 199};
        assertOrder(key, partial);
        assertUpdate(wal, offset, restored, partial);
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, new Object[] {1, 7, 60, null, null})), pay);
        assertOrder(key, 1, 7, 60, 5, 199);

        offset = logTablet.localLogEndOffset();
        Object[] cleared = {1, null, null, 5, 199};
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, null)), pay, MergeMode.OVERWRITE);
        assertOrder(key, cleared);
        assertUpdate(wal, offset, new Object[] {1, 7, 60, 5, 199}, cleared);

        offset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, null)), null, MergeMode.OVERWRITE);
        assertChanges(type, offset, Collections.singletonList(DELETE), cleared);

        byte[] newKey = "k2".getBytes();
        Object[] missingSequences = {2, 8, null, 9, null};
        offset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(newKey, missingSequences)),
                null,
                MergeMode.OVERWRITE);
        assertOrder(newKey, missingSequences);
        assertChanges(
                type,
                offset,
                Collections.singletonList(wal ? UPDATE_AFTER : INSERT),
                missingSequences);
    }

    private void assertUpdate(boolean wal, long offset, Object[] before, Object[] after)
            throws Exception {
        if (wal) {
            assertChanges(
                    ORDERS.getRowType(), offset, Collections.singletonList(UPDATE_AFTER), after);
        } else {
            assertChanges(
                    ORDERS.getRowType(),
                    offset,
                    Arrays.asList(UPDATE_BEFORE, UPDATE_AFTER),
                    before,
                    after);
        }
    }

    @Test
    void testConditionalDeletePreservesUngroupedColumn() throws Exception {
        Schema schema =
                Schema.newBuilder().fromSchema(ORDERS).column("note", DataTypes.INT()).build();
        initTablet(schema, Collections.emptyMap());
        KvRecordFactory records = KvRecordFactory.of(schema.getRowType());
        byte[] key = "k1".getBytes();
        Object[] stored = {1, 9, 100, 7, 200, 42};
        MutationRecordEntry insert =
                MutationRecordEntry.of(MutationType.UPSERT, records.ofRecord(key, stored));
        MutationRecordEntry stale =
                delete(records.ofRecord(key, new Object[] {1, null, 99, null, 199, null}));
        MutationRecordEntry clear =
                delete(records.ofRecord(key, new Object[] {1, null, 110, null, 199, null}));
        kvTablet.putAsLeader(
                batches.ofRecordsWithMutationType(Arrays.asList(insert, stale, clear)), null);
        Object[] cleared = {1, null, 110, 7, 200, 42};
        List<ChangeType> changes = Arrays.asList(INSERT, UPDATE_BEFORE, UPDATE_AFTER);
        assertChanges(schema.getRowType(), 0L, changes, stored, stored, cleared);
    }

    @Test
    void testPartialDeleteAfterRejectedUpdate() throws Exception {
        initTablet(ORDERS, Collections.emptyMap());
        KvRecordFactory records = KvRecordFactory.of(ORDERS.getRowType());
        byte[] key = "k1".getBytes();
        int[] pay = {0, 1, 2};
        KvRecord older = records.ofRecord(key, new Object[] {1, 4, 99, null, null});
        KvRecord delete = records.ofRecord(key, null);
        kvTablet.putAsLeader(
                batches.ofRecords(records.ofRecord(key, new Object[] {1, 2, 100, 3, 200})), null);
        kvTablet.putAsLeader(batches.ofRecords(older), pay);
        assertOrder(key, 1, 2, 100, 3, 200);
        kvTablet.putAsLeader(batches.ofRecords(delete), pay);
        assertOrder(key, 1, null, null, 3, 200);
        kvTablet.putAsLeader(batches.ofRecords(older), pay);
        assertOrder(key, 1, 4, 99, 3, 200);
        kvTablet.putAsLeader(batches.ofRecords(delete), new int[] {0, 3, 4});
        kvTablet.putAsLeader(batches.ofRecords(delete), pay);
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();
    }

    private static MutationRecordEntry delete(KvRecord record) {
        return MutationRecordEntry.of(MutationType.DELETE, record);
    }

    private void assertNoOpDelete(KvRecord record) throws Exception {
        long offset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(
                batches.ofRecordsWithMutationType(Collections.singletonList(delete(record))), null);
        assertThat(readLogRecords(offset).batches().iterator().next().getRecordCount()).isZero();
    }

    @ParameterizedTest
    @EnumSource(DeleteBehavior.class)
    void testSequenceGroupNoOpPreservesRowTtl(DeleteBehavior behavior) throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DELETE_BEHAVIOR.key(), behavior.name());
        properties.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.TAGGED.version()));
        initTablet(ORDERS, properties);
        KvRecordFactory records = KvRecordFactory.of(ORDERS.getRowType());
        byte[] key = "k1".getBytes();
        KvRecord current = records.ofRecord(key, new Object[] {1, 2, 100, 3, 200});
        KvRecord stale = records.ofRecord(key, new Object[] {1, 4, 99, 5, 199});
        if (behavior == DeleteBehavior.ALLOW) {
            assertNoOpDelete(current);
        }
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();
        kvTablet.putAsLeader(batches.ofRecords(current), null);
        assertThat(flushAndReadTimestamp(key)).isEqualTo(1000L);

        clock.advanceTime(Duration.ofSeconds(1));
        kvTablet.putAsLeader(batches.ofRecords(stale), null);
        assertThat(flushAndReadTimestamp(key)).isEqualTo(1000L);
        if (behavior == DeleteBehavior.DISABLE) {
            assertThatThrownBy(() -> assertNoOpDelete(current))
                    .isInstanceOf(DeletionDisabledException.class);
        } else if (behavior == DeleteBehavior.IGNORE) {
            assertNoOpDelete(current);
        } else {
            assertNoOpDelete(stale);
            assertNoOpDelete(records.ofRecord(key, new Object[] {1, null, null, null, null}));
        }
        assertOrder(key, 1, 2, 100, 3, 200);
        assertThat(flushAndReadTimestamp(key)).isEqualTo(1000L);

        clock.advanceTime(Duration.ofSeconds(1));
        kvTablet.putAsLeader(batches.ofRecords(current), null);
        assertThat(flushAndReadTimestamp(key)).isEqualTo(3000L);
    }

    private long flushAndReadTimestamp(byte[] key) throws Exception {
        flushAndWait(kvTablet, Long.MAX_VALUE);
        byte[] value = kvTablet.getRocksDBKv().get(key);
        return KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value));
    }

    private void assertOrder(byte[] key, Object... fields) throws Exception {
        assertThat(
                        kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key))
                                .get(0)
                                .toByteArray())
                .containsExactly(
                        ValueEncoder.encodeValue(
                                DEFAULT_SCHEMA_ID, compactedRow(ORDERS.getRowType(), fields)));
    }

    private void initTablet(Schema schema, Map<String, String> properties) throws Exception {
        TablePath path = TablePath.of("testDb", "sg_table");
        PhysicalTablePath physicalPath = PhysicalTablePath.of(path);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .properties(properties)
                        .build();
        TableInfo info = TableInfo.of(path, 1L, DEFAULT_SCHEMA_ID, descriptor, "file://r", 0L, 0L);
        schemaGetter = new TestingSchemaGetter(DEFAULT_SCHEMA_ID, schema);
        logTablet = createLogTablet(tempDir, conf, physicalPath);
        kvTablet = createKvTablet(tempDir, conf, info, logTablet, flushScheduler, allocator, clock);
    }

    private LogRecords readLogRecords(long offset) throws Exception {
        return logTablet
                .read(offset, Integer.MAX_VALUE, FetchIsolation.LOG_END, false, null, null)
                .getRecords();
    }
}
