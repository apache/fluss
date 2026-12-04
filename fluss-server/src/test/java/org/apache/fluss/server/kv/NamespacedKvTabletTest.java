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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests value encoding, mixed namespace isolation, write admission and rollback. */
class NamespacedKvTabletTest extends ReplicaTestBase {
    private final RowType baseRowType = DATA1_SCHEMA_PK.getRowType();
    private final KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
            KvRecordTestUtils.KvRecordBatchFactory.of((short) 1);
    private final KvRecordTestUtils.KvRecordFactory kvRecordFactory =
            KvRecordTestUtils.KvRecordFactory.of(baseRowType);
    private KvTablet kvTablet;
    private LogTablet logTablet;

    private void initNamespacedKvTablet() throws Exception {
        initNamespacedKvTablet(KvValueEncoding.FULL_ROW);
    }

    private TableInfo initNamespacedKvTablet(KvValueEncoding valueEncoding) throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), "NAMESPACED");
        properties.put(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), valueEncoding.name());
        return initCompactedTablet(DATA1_SCHEMA_PK, properties);
    }

    private TableInfo initCompactedTablet(Schema schema, Map<String, String> properties)
            throws Exception {
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "COMPACTED");
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                schema,
                DATA1_TABLE_ID_PK,
                schema.getPrimaryKeyColumnNames(),
                properties);
        TableInfo info = TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK);
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        Replica replica = makeReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, true, null, info);
        replica.makeLeader(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        bucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                TABLET_SERVER_ID,
                                0,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                0,
                                0),
                        3,
                        0L));
        kvTablet = replica.getKvTablet();
        logTablet = replica.getLogTablet();
        return info;
    }

    @Test
    void testNamespacedAdmissionAndAppendRollback() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        initNamespacedKvTablet();
        char[] chars = new char[64 * 1024];
        Arrays.fill(chars, 'x');
        assertThatThrownBy(
                        () ->
                                kvTablet.putInternalAsLeader(
                                        Collections.singletonList(
                                                new KvMutation(
                                                        KvNamespace.DATA,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                baseRowType,
                                                                new Object[] {
                                                                    1, new String(chars)
                                                                })))))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(logTablet.localLogEndOffset()).isZero();
        logTablet.activeLogSegment().getFileLogRecords().closeHandlers();
        KeyEncoder keys =
                KeyEncoder.ofPrimaryKeyEncoder(
                        baseRowType,
                        DATA1_SCHEMA_PK.getPrimaryKey().get().getColumnNames(),
                        new TableConfig(new Configuration()),
                        true);
        byte[] key = keys.encodeKey(compactedRow(baseRowType, new Object[] {1, "small"}));
        assertThatThrownBy(
                        () ->
                                kvTablet.putInternalAsLeader(
                                        Arrays.asList(
                                                new KvMutation(
                                                        KvNamespace.DATA,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                baseRowType,
                                                                new Object[] {1, "small"})),
                                                new KvMutation(
                                                        KvNamespace.INDEX_PROGRESS,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                KvNamespace.INDEX_PROGRESS
                                                                        .schema()
                                                                        .getRowType(),
                                                                new Object[] {1, 10L})))))
                .isInstanceOf(ClosedChannelException.class);
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();
        assertThat(kvTablet.getRowCount()).isZero();
        assertThat(
                        kvTablet.lookupInternal(
                                        KvNamespace.INDEX_PROGRESS,
                                        compactedRow(
                                                KvNamespace.INDEX_PROGRESS.schema().getRowType(),
                                                new Object[] {1, 0L}))
                                .status())
                .isEqualTo(KvStateLookupResult.Status.NOT_FOUND);
    }

    @ParameterizedTest
    @EnumSource(KvValueEncoding.class)
    void testNamespacedMixedBatchAndDataReads(KvValueEncoding valueEncoding) throws Exception {
        TableInfo info = initNamespacedKvTablet(valueEncoding);
        KvNamespace data = KvNamespace.DATA;
        KvNamespace progress = KvNamespace.INDEX_PROGRESS;
        kvTablet.putInternalAsLeader(
                Arrays.asList(
                        new KvMutation(
                                data,
                                ChangeType.INSERT,
                                compactedRow(baseRowType, new Object[] {1, "old"})),
                        new KvMutation(
                                progress,
                                ChangeType.INSERT,
                                compactedRow(
                                        progress.schema().getRowType(), new Object[] {1, 10L}))));
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.limitScan(10)).hasSize(1);
        kvTablet.putInternalAsLeader(
                Arrays.asList(
                        new KvMutation(
                                data,
                                ChangeType.DELETE,
                                compactedRow(baseRowType, new Object[] {1, null})),
                        new KvMutation(
                                data,
                                ChangeType.INSERT,
                                compactedRow(baseRowType, new Object[] {2, "new"})),
                        new KvMutation(
                                progress,
                                ChangeType.UPDATE_AFTER,
                                compactedRow(
                                        progress.schema().getRowType(), new Object[] {1, 20L}))));
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.limitScan(10).get(0).toByteArray())
                .isEqualTo(
                        ValueEncoder.encodeValue(
                                (short) 1, compactedRow(baseRowType, new Object[] {2, "new"})));
        assertThat(kvTablet.prefixLookup(new byte[0])).hasSize(1);
        try (ScannerContext scan = kvTablet.openScan("namespaced-data", -1L, 0L).getContext()) {
            assertThat(scan).isNotNull();
            assertThat(scan.isValid()).isTrue();
            scan.advance();
            assertThat(scan.isValid()).isFalse();
        }

        kvTablet.putInternalAsLeader(
                Collections.singletonList(
                        new KvMutation(progress, ChangeType.DELETE, GenericRow.of(1, null))));
        assertThat(
                        kvTablet.lookupInternal(
                                        progress,
                                        compactedRow(
                                                progress.schema().getRowType(),
                                                new Object[] {1, 0L}))
                                .isDeleted())
                .isTrue();
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.getRocksDBKv().limitScan(10)).hasSize(1);
        byte[] userKey = key(info, new Object[] {3, "ordinary"});
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(userKey, new Object[] {3, "ordinary"})),
                null);
        assertThat(
                        kvTablet.multiGetFromBufferOrKv(Collections.singletonList(userKey))
                                .get(0)
                                .toByteArray())
                .isEqualTo(
                        ValueEncoder.encodeValue(
                                (short) 1,
                                compactedRow(baseRowType, new Object[] {3, "ordinary"})));
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.multiGet(Collections.singletonList(userKey)).get(0)).isNotNull();
        assertThat(kvTablet.getRocksDBKv().get(userKey)).isNull();
        assertThat(
                        kvTablet.getRocksDBKv()
                                .get(KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, userKey)))
                .isNotNull();
    }

    @Test
    void testPlainKeyExcludedPreviousValueAndWal() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), "KEY_EXCLUDED");
        properties.put(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true");
        TableInfo info = initCompactedTablet(DATA1_SCHEMA_PK, properties);
        Object[] before = {1, "variable-length-before"};
        Object[] after = {1, null};
        byte[] key = key(info, before);
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(kvRecordFactory.ofRecord(key, before)), null);
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        KvRecord update = kvRecordFactory.ofRecord(key, after);
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(update), null);
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(update), null);
        List<ChangeType> changes = new ArrayList<>();
        List<BinaryRow> rows = new ArrayList<>();
        try (LogRecordReadContext context =
                LogRecordReadContext.createCompactedRowReadContext(
                        baseRowType, 1, new TestingSchemaGetter(1, DATA1_SCHEMA_PK))) {
            for (LogRecordBatch batch :
                    logTablet
                            .read(0, Integer.MAX_VALUE, FetchIsolation.LOG_END, false, null, null)
                            .getRecords()
                            .batches()) {
                try (CloseableIterator<LogRecord> records = batch.records(context)) {
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        changes.add(record.getChangeType());
                        rows.add(((BinaryRow) record.getRow()).copy());
                    }
                }
            }
        }
        assertThat(changes)
                .containsExactly(
                        ChangeType.INSERT, ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER);
        assertThat(rows)
                .containsExactly(
                        compactedRow(baseRowType, before),
                        compactedRow(baseRowType, before),
                        compactedRow(baseRowType, after));
    }

    @Test
    void testPlainKeyExcludedAllKeyTtlRowExistsAndDeletes() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .fromRowType(baseRowType)
                        .column("event_time", DataTypes.BIGINT())
                        .primaryKey("a", "b", "event_time")
                        .build();
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), "KEY_EXCLUDED");
        properties.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        properties.put(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), "event_time");
        properties.put(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(), "2");
        TableInfo info = initCompactedTablet(schema, properties);
        Object[] row = {7, "tagged", System.currentTimeMillis()};
        byte[] key = key(info, row);
        KvRecordTestUtils.KvRecordFactory records =
                KvRecordTestUtils.KvRecordFactory.of(schema.getRowType());
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(records.ofRecord(key, row)), null);
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        byte[] stored = kvTablet.getRocksDBKv().get(key);
        assertThat(stored).hasSize(KvValueLayout.TAGGED.rowPayloadOffset());
        assertThat(KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(stored)))
                .isEqualTo((long) row[2]);
        assertThat(kvTablet.multiGet(Collections.singletonList(key)).get(0).toByteArray())
                .isEqualTo(
                        ValueEncoder.encodeValue(
                                (short) 1, compactedRow(schema.getRowType(), row)));
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(records.ofRecord(key, null)), null);
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.multiGet(Collections.singletonList(key)).get(0)).isNull();
    }

    private byte[] key(TableInfo info, Object[] row) {
        return KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey())
                .encodeKey(compactedRow(info.getRowType(), row));
    }
}
