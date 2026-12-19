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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultValueRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.decode.RowDecoder;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests key-excluded tablet values with tagged row TTL and bounded reads. */
class KvTabletKeyExcludedTest {
    private final Configuration conf = new Configuration();
    private @TempDir File tempDir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testKeyExcludedTaggedRowTtl(boolean timeInKey) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("event_time", DataTypes.BIGINT())
                        .column("name", DataTypes.STRING())
                        .primaryKey(
                                timeInKey
                                        ? Arrays.asList("id", "event_time")
                                        : Collections.singletonList("id"))
                        .build();
        TablePath path = TablePath.of("testDb", "tagged");
        TableInfo info =
                TableInfo.of(
                        path,
                        1L,
                        DEFAULT_SCHEMA_ID,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(1)
                                .property(
                                        ConfigOptions.TABLE_KV_VALUE_ENCODING,
                                        KvValueEncoding.KEY_EXCLUDED)
                                .property(
                                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                        KvValueLayout.TAGGED.version())
                                .property(ConfigOptions.TABLE_KV_TTL, Duration.ofHours(1))
                                .property(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN, "event_time")
                                .build(),
                        "file://remote",
                        0L,
                        0L);
        long eventTime = System.currentTimeMillis();
        Object[] fields = {1, eventTime, "payload"};
        Object[] secondFields = {2, eventTime, "second-payload"};
        BinaryRow row = compactedRow(schema.getRowType(), fields);
        BinaryRow secondRow = compactedRow(schema.getRowType(), secondFields);
        CompactedKeyEncoder keyEncoder =
                CompactedKeyEncoder.createKeyEncoder(
                        schema.getRowType(), schema.getPrimaryKeyColumnNames());
        byte[] key = keyEncoder.encodeKey(row);
        KvRecordFactory records = KvRecordFactory.of(schema.getRowType());
        LogTablet log = createLogTablet(PhysicalTablePath.of(path));
        try (KvFlushScheduler scheduler = new KvFlushScheduler(conf);
                RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            KvTablet tablet = createKvTablet(info, log, scheduler, allocator);
            try {
                tablet.putAsLeader(
                        KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID)
                                .ofRecords(
                                        records.ofRecord(key, fields),
                                        records.ofRecord(
                                                keyEncoder.encodeKey(secondRow), secondFields)),
                        null);
                flushAndWait(tablet, Long.MAX_VALUE);
                tablet.maybeAdvanceHighWatermark(log.getLocalEndOffsetMetadata());
                byte[] stored = tablet.getRocksDBKv().get(key);
                assertThat(KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(stored)))
                        .isEqualTo(eventTime);
                RowType payloadType =
                        timeInKey
                                ? RowType.of(DataTypes.STRING())
                                : RowType.of(DataTypes.BIGINT(), DataTypes.STRING());
                Object[] payload =
                        timeInKey ? new Object[] {"payload"} : new Object[] {eventTime, "payload"};
                assertThat(stored)
                        .hasSize(
                                KvValueLayout.TAGGED.rowPayloadOffset()
                                        + compactedRow(payloadType, payload).getSizeInBytes());
                byte[] expected = ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, row);
                assertThat(tablet.multiGet(Collections.singletonList(key)).get(0).toByteArray())
                        .isEqualTo(expected);
                assertThat(tablet.prefixLookup(key, 1).get(0).toByteArray()).isEqualTo(expected);
                assertThat(tablet.limitScan(1))
                        .extracting(ByteArraySlice::toByteArray)
                        .containsExactly(expected);
                assertThatThrownBy(() -> tablet.prefixLookup(new byte[0], 1))
                        .isInstanceOf(LookupLimitExceededException.class);
                assertThat(tablet.prefixLookup(new byte[0], 2))
                        .extracting(ByteArraySlice::toByteArray)
                        .containsExactly(
                                expected, ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, secondRow));
            } finally {
                tablet.close();
            }
        } finally {
            log.close();
        }
    }

    @Test
    void testNamespacedKeysAcrossWritesAndReads() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("part", DataTypes.STRING())
                        .column("amount", DataTypes.INT())
                        .primaryKey("id", "part")
                        .build();
        TablePath path = TablePath.of("testDb", "namespaced_keys");
        TableInfo info =
                TableInfo.of(
                        path,
                        1L,
                        DEFAULT_SCHEMA_ID,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(1, "id")
                                .property(ConfigOptions.TABLE_KV_KEY_LAYOUT, KvKeyLayout.NAMESPACED)
                                .property(
                                        ConfigOptions.TABLE_KV_VALUE_ENCODING,
                                        KvValueEncoding.KEY_EXCLUDED)
                                .build(),
                        "file://remote",
                        0L,
                        0L);
        CompactedKeyEncoder keyEncoder =
                CompactedKeyEncoder.createKeyEncoder(
                        schema.getRowType(), schema.getPrimaryKeyColumnNames());
        byte[] updatedKey = keyEncoder.encodeKey(row(7, "", 42));
        byte[] textKey = keyEncoder.encodeKey(row(7, "x", 42));
        byte[] deletedKey = keyEncoder.encodeKey(row(7, "y", 42));
        byte[] dataPrefix = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, new byte[] {7});
        List<KvSystemRecord> systemRecords =
                Collections.singletonList(
                        KvSystemRecord.upsert(
                                KvNamespace.INDEX_PROGRESS,
                                row(SystemKvCodec.NO_PARTITION_ID, 1, 10L)));
        SystemKvCodec.EncodedSystemRecord indexProgress =
                new SystemKvCodec(KvValueLayout.PLAIN).encodeSystemRecords(systemRecords).get(0);
        KvRecordFactory records = KvRecordFactory.of(schema.getRowType());
        KvRecordBatchFactory batches = KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);
        LogTablet log = createLogTablet(PhysicalTablePath.of(path));
        try (KvFlushScheduler scheduler = new KvFlushScheduler(conf);
                RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            KvTablet tablet = createKvTablet(info, log, scheduler, allocator);
            try {
                tablet.putAsLeader(
                        batches.ofRecords(
                                records.ofRecord(updatedKey, new Object[] {7, "", 42}),
                                records.ofRecord(textKey, new Object[] {7, "x", 42}),
                                records.ofRecord(deletedKey, new Object[] {7, "y", 42})),
                        null,
                        MergeMode.DEFAULT,
                        systemRecords);
                flushAndWait(tablet, Long.MAX_VALUE);
                tablet.maybeAdvanceHighWatermark(log.getLocalEndOffsetMetadata());
                assertThat(tablet.prefixLookup(dataPrefix, 3)).hasSize(3);
                Object[] update = {7, "", 43};
                long tailOffset = log.localLogEndOffset();
                tablet.putAsLeader(
                        batches.ofRecords(
                                records.ofRecord(updatedKey, update),
                                records.ofRecord(deletedKey, null)),
                        null);
                flushAndWait(tablet, Long.MAX_VALUE);
                tablet.maybeAdvanceHighWatermark(log.getLocalEndOffsetMetadata());
                BinaryRow updated = compactedRow(schema.getRowType(), update);
                LogRecordBatch tail =
                        log.read(
                                        tailOffset,
                                        Integer.MAX_VALUE,
                                        FetchIsolation.LOG_END,
                                        false,
                                        null,
                                        null)
                                .getRecords()
                                .batches()
                                .iterator()
                                .next();
                Schema walSchema = SystemKvCodec.walSchema(schema);
                try (LogRecordReadContext context =
                                LogRecordReadContext.createArrowReadContext(
                                        walSchema.getRowType(),
                                        DEFAULT_SCHEMA_ID,
                                        new TestingSchemaGetter(DEFAULT_SCHEMA_ID, walSchema));
                        CloseableIterator<LogRecord> changes = tail.records(context)) {
                    LogRecord before = changes.next();
                    assertThat(before.getChangeType()).isEqualTo(ChangeType.UPDATE_BEFORE);
                    assertThatRow(before.getRow())
                            .withSchema(walSchema.getRowType())
                            .isEqualTo(row(7, "", 42, null, null));
                    LogRecord after = changes.next();
                    assertThat(after.getChangeType()).isEqualTo(ChangeType.UPDATE_AFTER);
                    assertThatRow(after.getRow())
                            .withSchema(walSchema.getRowType())
                            .isEqualTo(row(7, "", 43, null, null));
                    LogRecord deleted = changes.next();
                    assertThat(deleted.getChangeType()).isEqualTo(ChangeType.DELETE);
                    assertThatRow(deleted.getRow())
                            .withSchema(walSchema.getRowType())
                            .isEqualTo(row(7, "y", 42, null, null));
                    assertThat(changes.hasNext()).isFalse();
                }
                BinaryRow retained = compactedRow(schema.getRowType(), new Object[] {7, "x", 42});
                byte[] first = ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, updated);
                byte[] second = ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, retained);
                assertThat(
                                tablet.multiGet(
                                        Arrays.asList(
                                                KvKeyLayout.NAMESPACED.encode(
                                                        KvNamespace.DATA, updatedKey),
                                                KvKeyLayout.NAMESPACED.encode(
                                                        KvNamespace.DATA, textKey))))
                        .extracting(ByteArraySlice::toByteArray)
                        .containsExactly(first, second);
                assertThat(tablet.getRocksDBKv().get(indexProgress.key))
                        .isEqualTo(indexProgress.kvValue());
                assertThat(tablet.prefixLookup(dataPrefix, 3))
                        .extracting(ByteArraySlice::toByteArray)
                        .containsExactly(first, second);
                assertThat(tablet.limitScan(3))
                        .extracting(ByteArraySlice::toByteArray)
                        .containsExactly(first, second);
                DefaultValueRecordBatch.Builder builder = DefaultValueRecordBatch.builder();
                try (ScannerContext scan = tablet.openScan("namespaced", -1, 0).getContext()) {
                    while (scan.isValid()) {
                        scan.appendCurrentValue(builder);
                        scan.advance();
                    }
                }
                RowDecoder decoder =
                        RowDecoder.create(
                                KvFormat.COMPACTED,
                                schema.getRowType().getChildren().toArray(new DataType[0]));
                assertThat(builder.build().records(id -> decoder))
                        .extracting(record -> record.getRow().copy())
                        .containsExactly(updated, retained);
            } finally {
                tablet.close();
            }
        } finally {
            log.close();
        }
    }

    private LogTablet createLogTablet(PhysicalTablePath path) throws Exception {
        return LogTablet.create(
                tempDir,
                path,
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir, path.getDatabaseName(), 1L, path.getTableName()),
                conf,
                new AtomicBoolean(
                        conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                TestingMetricGroups.TABLET_SERVER_METRICS,
                0,
                new FlussScheduler(1),
                LogFormat.ARROW,
                1,
                true,
                SystemClock.getInstance(),
                true);
    }

    private KvTablet createKvTablet(
            TableInfo info, LogTablet log, KvFlushScheduler scheduler, RootAllocator allocator)
            throws Exception {
        TestingSchemaGetter schemas = new TestingSchemaGetter(DEFAULT_SCHEMA_ID, info.getSchema());
        TableConfig tableConfig = info.getTableConfig();
        return KvTablet.create(
                PhysicalTablePath.of(info.getTablePath()),
                log.getTableBucket(),
                log,
                new File(tempDir, "kv"),
                conf,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                allocator,
                new TestingMemorySegmentPool(10 * 1024),
                KvFormat.COMPACTED,
                RowMerger.create(tableConfig, KvFormat.COMPACTED, schemas),
                DEFAULT_COMPRESSION,
                schemas,
                tableConfig.getChangelogImage(),
                KvManager.getDefaultRateLimiter(),
                null,
                null,
                null,
                null,
                scheduler,
                null,
                new AutoIncrementManager(
                        schemas,
                        info.getTablePath(),
                        tableConfig,
                        new TestingSequenceGeneratorFactory()),
                SystemClock.getInstance(),
                info,
                null);
    }
}
