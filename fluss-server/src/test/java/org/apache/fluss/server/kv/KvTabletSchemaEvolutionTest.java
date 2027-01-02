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
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatisticsRegistry;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.DataTestUtils.indexedRow;
import static org.apache.fluss.testutils.LogRecordsAssert.assertThatLogRecords;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** Tests for {@link KvTablet} writes after schema evolution (ADD COLUMN). */
class KvTabletSchemaEvolutionTest {

    private static final short SCHEMA_ID_V0 = 0;
    private static final short SCHEMA_ID_V1 = 1;

    // Schema v0: {a INT PK, b STRING, c STRING}
    private static final Schema SCHEMA_V0 =
            Schema.newBuilder()
                    .column("a", DataTypes.INT())
                    .column("b", DataTypes.STRING())
                    .column("c", DataTypes.STRING())
                    .primaryKey("a")
                    .build();

    // Schema v1: ADD COLUMN d STRING (nullable)
    // {a INT PK, b STRING, c STRING, d STRING}
    private static final Schema SCHEMA_V1 =
            Schema.newBuilder().fromSchema(SCHEMA_V0).column("d", DataTypes.STRING()).build();

    private static final RowType ROW_TYPE_V0 = SCHEMA_V0.getRowType();
    private static final RowType ROW_TYPE_V1 = SCHEMA_V1.getRowType();

    private final Configuration conf = new Configuration();

    private @TempDir File tempLogDir;
    private @TempDir File tmpKvDir;

    private TestingSchemaGetter schemaGetter;
    private LogTablet logTablet;
    private KvTablet kvTablet;
    private KvFlushScheduler flushScheduler;

    void setUp(
            KvValueEncoding encoding, ChangelogImage image, KvFormat kvFormat, LogFormat logFormat)
            throws Exception {
        TablePath tablePath = TablePath.of("testDb", "test_schema_evolution");
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tablePath);
        // Start with schema v0
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(SCHEMA_V0, SCHEMA_ID_V0));

        File logTabletDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempLogDir,
                        physicalTablePath.getDatabaseName(),
                        0L,
                        physicalTablePath.getTableName());
        logTablet =
                LogTablet.create(
                        tempLogDir,
                        physicalTablePath,
                        logTabletDir,
                        conf,
                        new AtomicBoolean(
                                conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        new FlussScheduler(1),
                        logFormat,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);

        TableBucket tableBucket = logTablet.getTableBucket();
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        tableBucket.getTableId(),
                        SCHEMA_ID_V0,
                        TableDescriptor.builder()
                                .schema(SCHEMA_V0)
                                .distributedBy(1)
                                .kvFormat(kvFormat)
                                .logFormat(logFormat)
                                .property(ConfigOptions.TABLE_KV_VALUE_ENCODING, encoding)
                                .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, image)
                                .build(),
                        "file://remote",
                        1L,
                        1L);
        TableConfig tableConf = tableInfo.getTableConfig();
        flushScheduler = new KvFlushScheduler(conf);
        RowMerger rowMerger = RowMerger.create(tableConf, kvFormat, schemaGetter);
        AutoIncrementManager autoIncrementManager =
                new AutoIncrementManager(
                        schemaGetter, tablePath, tableConf, new TestingSequenceGeneratorFactory());

        kvTablet =
                KvTablet.create(
                        physicalTablePath,
                        tableBucket,
                        logTablet,
                        tmpKvDir,
                        conf,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        new RootAllocator(Long.MAX_VALUE),
                        new TestingMemorySegmentPool(10 * 1024),
                        tableConf.getKvFormat(),
                        rowMerger,
                        DEFAULT_COMPRESSION,
                        schemaGetter,
                        tableConf.getChangelogImage(),
                        KvManager.getDefaultRateLimiter(),
                        null,
                        null,
                        new RocksDBStatisticsRegistry(),
                        null,
                        flushScheduler,
                        null,
                        null,
                        autoIncrementManager,
                        SystemClock.getInstance(),
                        tableInfo,
                        null);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (kvTablet != null) {
            kvTablet.close();
        }
        if (flushScheduler != null) {
            flushScheduler.close();
        }
        if (logTablet != null) {
            logTablet.close();
        }
    }

    @Test
    void testIndexedUpsertAfterAddColumn() throws Exception {
        setUp(KvValueEncoding.FULL_ROW, ChangelogImage.FULL, KvFormat.INDEXED, LogFormat.INDEXED);
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(SCHEMA_V1, SCHEMA_ID_V1));

        byte[] key =
                CompactedKeyEncoder.createKeyEncoder(ROW_TYPE_V0, Collections.singletonList("a"))
                        .encodeKey(GenericRow.of(1, null, null));
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        SCHEMA_ID_V0,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(128),
                        KvFormat.INDEXED)) {
            builder.append(key, indexedRow(ROW_TYPE_V0, new Object[] {1, "b_val", "c_val"}));
            KvRecordBatch batch = DefaultKvRecordBatch.pointToBytesView(builder.build());
            assertThatCode(() -> kvTablet.putAsLeader(batch, null)).doesNotThrowAnyException();
        }

        LogRecords logs = readLogRecords(0);
        assertThat(logs.batches()).hasSize(1);
        LogRecordBatch batch = logs.batches().iterator().next();
        assertThat(batch.schemaId()).isEqualTo(SCHEMA_ID_V1);
        try (LogRecordReadContext context =
                        LogRecordReadContext.createIndexedReadContext(
                                ROW_TYPE_V1, SCHEMA_ID_V1, schemaGetter);
                CloseableIterator<LogRecord> records = batch.records(context)) {
            LogRecord record = records.next();
            assertThat(record.getChangeType()).isEqualTo(ChangeType.INSERT);
            InternalRow row = record.getRow();
            assertThat(row.getInt(0)).isEqualTo(1);
            assertThat(row.getString(1).toString()).isEqualTo("b_val");
            assertThat(row.getString(2).toString()).isEqualTo("c_val");
            assertThat(row.isNullAt(3)).isTrue();
            assertThat(records.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @CsvSource({"FULL_ROW,FULL", "KEY_EXCLUDED,FULL", "KEY_EXCLUDED,WAL"})
    void testPartialUpdateAfterAddColumn(KvValueEncoding encoding, ChangelogImage image)
            throws Exception {
        setUp(encoding, image, KvFormat.COMPACTED, LogFormat.ARROW);
        CompactedKeyEncoder keyEncoder =
                CompactedKeyEncoder.createKeyEncoder(ROW_TYPE_V0, Collections.singletonList("a"));
        byte[] firstKey = keyEncoder.encodeKey(GenericRow.of(1, null, null));
        byte[] secondKey = keyEncoder.encodeKey(GenericRow.of(2, null, null));
        KvRecordTestUtils.KvRecordFactory recordFactoryV0 =
                KvRecordTestUtils.KvRecordFactory.of(ROW_TYPE_V0);
        KvRecordTestUtils.KvRecordBatchFactory batchFactoryV0 =
                KvRecordTestUtils.KvRecordBatchFactory.of(SCHEMA_ID_V0);

        KvRecordBatch insertBatch =
                batchFactoryV0.ofRecords(
                        recordFactoryV0.ofRecord(firstKey, new Object[] {1, "b_val", "c_val"}),
                        recordFactoryV0.ofRecord(
                                secondKey, new Object[] {2, "other_b_val", "other_c_val"}));
        kvTablet.putAsLeader(insertBatch, null);

        // Evolve schema to v1 (ADD COLUMN d).
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(SCHEMA_V1, SCHEMA_ID_V1));

        long beforePartialUpdate = logTablet.localLogEndOffset();

        // Update both rows in one batch to exercise reuse of the KEY_EXCLUDED decoder buffer.
        int[] targetColumns = {0, 1};
        KvRecordBatch partialBatch =
                batchFactoryV0.ofRecords(
                        recordFactoryV0.ofRecord(firstKey, new Object[] {1, "new_b", null}),
                        recordFactoryV0.ofRecord(secondKey, new Object[] {2, "other_new_b", null}));
        kvTablet.putAsLeader(partialBatch, targetColumns);

        Object[] firstUpdated = {1, "new_b", "c_val", null};
        Object[] secondUpdated = {2, "other_new_b", "other_c_val", null};
        LogRecords actualLogRecords = readLogRecords(beforePartialUpdate);
        MemoryLogRecords expectedLogs =
                logRecords(
                        ROW_TYPE_V1,
                        SCHEMA_ID_V1,
                        beforePartialUpdate,
                        image == ChangelogImage.WAL
                                ? Arrays.asList(ChangeType.UPDATE_AFTER, ChangeType.UPDATE_AFTER)
                                : Arrays.asList(
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                        image == ChangelogImage.WAL
                                ? Arrays.asList(firstUpdated, secondUpdated)
                                : Arrays.asList(
                                        new Object[] {1, "b_val", "c_val", null},
                                        firstUpdated,
                                        new Object[] {2, "other_b_val", "other_c_val", null},
                                        secondUpdated));

        assertThatLogRecords(actualLogRecords)
                .withSchema(ROW_TYPE_V1)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @ParameterizedTest
    @CsvSource({"FULL_ROW,FULL", "KEY_EXCLUDED,FULL", "KEY_EXCLUDED,WAL"})
    void testPartialDeleteAfterAddColumn(KvValueEncoding encoding, ChangelogImage image)
            throws Exception {
        setUp(encoding, image, KvFormat.COMPACTED, LogFormat.ARROW);
        byte[] key =
                CompactedKeyEncoder.createKeyEncoder(ROW_TYPE_V0, Collections.singletonList("a"))
                        .encodeKey(GenericRow.of(1, null, null));
        KvRecordTestUtils.KvRecordFactory recordFactoryV0 =
                KvRecordTestUtils.KvRecordFactory.of(ROW_TYPE_V0);
        KvRecordTestUtils.KvRecordBatchFactory batchFactoryV0 =
                KvRecordTestUtils.KvRecordBatchFactory.of(SCHEMA_ID_V0);

        // Insert {a=1, b="b_val", c="c_val"} with schema v0.
        KvRecordBatch insertBatch =
                batchFactoryV0.ofRecords(
                        recordFactoryV0.ofRecord(key, new Object[] {1, "b_val", "c_val"}));
        kvTablet.putAsLeader(insertBatch, null);

        // Evolve schema to v1 (ADD COLUMN d).
        schemaGetter.updateLatestSchemaInfo(new SchemaInfo(SCHEMA_V1, SCHEMA_ID_V1));

        long beforePartialDelete = logTablet.localLogEndOffset();

        // Partial delete targeting columns [a, b] with old schemaId.
        int[] targetColumns = {0, 1};
        KvRecordBatch deleteBatch = batchFactoryV0.ofRecords(recordFactoryV0.ofRecord(key, null));
        kvTablet.putAsLeader(deleteBatch, targetColumns);

        // b (target) is nulled, c (non-target) preserved, d (new column) is null.
        // Since c is non-null, this is a partial delete (UPDATE, not full DELETE).
        LogRecords actualLogRecords = readLogRecords(beforePartialDelete);
        MemoryLogRecords expectedLogs =
                logRecords(
                        ROW_TYPE_V1,
                        SCHEMA_ID_V1,
                        beforePartialDelete,
                        image == ChangelogImage.WAL
                                ? Collections.singletonList(ChangeType.UPDATE_AFTER)
                                : Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        image == ChangelogImage.WAL
                                ? Collections.singletonList(new Object[] {1, null, "c_val", null})
                                : Arrays.asList(
                                        new Object[] {1, "b_val", "c_val", null},
                                        new Object[] {1, null, "c_val", null}));

        assertThatLogRecords(actualLogRecords)
                .withSchema(ROW_TYPE_V1)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    private LogRecords readLogRecords(long startOffset) throws Exception {
        return logTablet
                .read(startOffset, Integer.MAX_VALUE, FetchIsolation.LOG_END, false, null)
                .getRecords();
    }

    private MemoryLogRecords logRecords(
            RowType rowType,
            short schemaId,
            long baseOffset,
            List<ChangeType> changeTypes,
            List<Object[]> rows)
            throws Exception {
        return createBasicMemoryLogRecords(
                rowType,
                schemaId,
                baseOffset,
                -1L,
                CURRENT_LOG_MAGIC_VALUE,
                NO_WRITER_ID,
                NO_BATCH_SEQUENCE,
                changeTypes,
                rows,
                LogFormat.ARROW,
                DEFAULT_COMPRESSION);
    }
}
