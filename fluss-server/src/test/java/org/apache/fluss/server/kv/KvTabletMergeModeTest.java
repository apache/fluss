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
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.KvRecordTestUtils.MutationRecordEntry;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogAppendInfo;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.LogRecordsAssert.assertThatLogRecords;
import static org.apache.fluss.utils.IOUtils.closeAll;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link KvTablet} with {@link MergeMode} support.
 *
 * <p>These tests verify that OVERWRITE mode correctly bypasses the merge engine and directly
 * replaces values, which is essential for undo recovery scenarios.
 */
class KvTabletMergeModeTest {

    private static final short SCHEMA_ID = 1;

    private final Configuration conf = new Configuration();
    private final KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
            KvRecordTestUtils.KvRecordBatchFactory.of(SCHEMA_ID);

    private @TempDir File tempLogDir;
    private @TempDir File tmpKvDir;

    private TestingSchemaGetter schemaGetter;
    private LogTablet logTablet;
    private KvTablet kvTablet;
    private FlussScheduler scheduler;
    private RootAllocator allocator;
    private int initCounter;

    // Schema with aggregation functions for testing
    private static final Schema AGG_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("count", DataTypes.BIGINT(), AggFunctions.SUM())
                    .column("max_val", DataTypes.INT(), AggFunctions.MAX())
                    .column("name", DataTypes.STRING(), AggFunctions.LAST_VALUE())
                    .primaryKey("id")
                    .build();

    private static final RowType AGG_ROW_TYPE = AGG_SCHEMA.getRowType();

    // Schema with only retract-safe functions (SUM, LAST_VALUE) for retract tests
    private static final Schema RETRACT_SAFE_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("count", DataTypes.BIGINT(), AggFunctions.SUM())
                    .column("name", DataTypes.STRING(), AggFunctions.LAST_VALUE())
                    .primaryKey("id")
                    .build();

    private static final RowType RETRACT_SAFE_ROW_TYPE = RETRACT_SAFE_SCHEMA.getRowType();

    private static final KvRecordTestUtils.KvRecordFactory RETRACT_KV_RECORD_FACTORY =
            KvRecordTestUtils.KvRecordFactory.of(RETRACT_SAFE_ROW_TYPE);

    private final KvRecordTestUtils.KvRecordFactory kvRecordFactory =
            KvRecordTestUtils.KvRecordFactory.of(AGG_ROW_TYPE);

    @BeforeEach
    void setUp() throws Exception {
        initTablets(AGG_SCHEMA);
    }

    /** Reinitialize tablets with a different schema. Closes existing tablets first. */
    private void initTablets(Schema schema) throws Exception {
        initTablets(schema, Collections.emptyMap());
    }

    /**
     * Reinitialize tablets with a different schema and extra config. Closes existing tablets first.
     */
    private void initTablets(Schema schema, Map<String, String> extraConfig) throws Exception {
        closeTablets();

        Map<String, String> config = new HashMap<>();
        config.put("table.merge-engine", "aggregation");
        config.putAll(extraConfig);

        TablePath tablePath = TablePath.of("testDb", "test_merge_mode");
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tablePath);
        schemaGetter = new TestingSchemaGetter(new SchemaInfo(schema, SCHEMA_ID));

        File logTabletDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempLogDir,
                        physicalTablePath.getDatabaseName(),
                        0L,
                        physicalTablePath.getTableName());
        scheduler = new FlussScheduler(1);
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
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);

        TableBucket tableBucket = logTablet.getTableBucket();
        TableConfig tableConf = new TableConfig(Configuration.fromMap(config));
        RowMerger rowMerger = RowMerger.create(tableConf, KvFormat.COMPACTED, schemaGetter);
        AutoIncrementManager autoIncrementManager =
                new AutoIncrementManager(
                        schemaGetter,
                        tablePath,
                        new TableConfig(new Configuration()),
                        new TestingSequenceGeneratorFactory());

        allocator = new RootAllocator(Long.MAX_VALUE);
        kvTablet =
                KvTablet.create(
                        physicalTablePath,
                        tableBucket,
                        logTablet,
                        new File(tmpKvDir, "kv-" + initCounter++),
                        conf,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        allocator,
                        new TestingMemorySegmentPool(10 * 1024),
                        KvFormat.COMPACTED,
                        rowMerger,
                        DEFAULT_COMPRESSION,
                        schemaGetter,
                        tableConf.getChangelogImage(),
                        KvManager.getDefaultRateLimiter(),
                        autoIncrementManager);
    }

    @AfterEach
    void closeTablets() throws Exception {
        KvTablet currentKvTablet = kvTablet;
        LogTablet currentLogTablet = logTablet;
        FlussScheduler currentScheduler = scheduler;
        try {
            closeAll(
                    currentKvTablet == null ? null : currentKvTablet::close,
                    currentLogTablet == null ? null : currentLogTablet::close,
                    currentScheduler == null ? null : currentScheduler::shutdown,
                    allocator);
        } finally {
            kvTablet = null;
            logTablet = null;
            scheduler = null;
            allocator = null;
        }
    }

    // ==================== DEFAULT Mode Tests ====================

    @Test
    void testDefaultModeAppliesMergeEngine() throws Exception {
        // Insert initial record: id=1, count=10, max_val=100, name="Alice"
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();

        // Update with DEFAULT mode: count should be summed, max_val should take max
        // id=1, count=5, max_val=150, name="Bob"
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 5L, 150, "Bob"}));
        kvTablet.putAsLeader(batch2, null, MergeMode.DEFAULT);

        // Verify CDC log shows aggregated values
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"}, // before
                                new Object[] {
                                    1, 15L, 150, "Bob"
                                } // after: count=10+5, max=max(100,150)
                                ));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    // ==================== OVERWRITE Mode Tests ====================

    @Test
    void testOverwriteModeBypassesMergeEngine() throws Exception {
        // Insert initial record with DEFAULT mode
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();

        // Update with OVERWRITE mode: values should be directly replaced, not aggregated
        // id=1, count=5, max_val=50, name="Bob"
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 5L, 50, "Bob"}));
        kvTablet.putAsLeader(batch2, null, MergeMode.OVERWRITE);

        // Verify CDC log shows directly replaced values (not aggregated)
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"}, // before
                                new Object[] {
                                    1, 5L, 50, "Bob"
                                } // after: directly replaced, NOT aggregated
                                ));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);

        // Key assertion: count=5 (not 15), max_val=50 (not 100)
        // This proves OVERWRITE bypassed the merge engine
    }

    @Test
    void testOverwriteModeForUndoRecoveryScenario() throws Exception {
        // Simulate a typical undo recovery scenario:
        // 1. Initial state: id=1, count=100, max_val=500, name="Original"
        // 2. After some operations: id=1, count=150, max_val=600, name="Updated"
        // 3. Undo recovery needs to restore to: id=1, count=100, max_val=500, name="Original"

        // Step 1: Insert initial record
        KvRecordBatch initialBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 100L, 500, "Original"}));
        kvTablet.putAsLeader(initialBatch, null, MergeMode.DEFAULT);

        // Step 2: Simulate some aggregation operations
        KvRecordBatch updateBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 50L, 600, "Updated"}));
        kvTablet.putAsLeader(updateBatch, null, MergeMode.DEFAULT);

        long beforeUndoOffset = logTablet.localLogEndOffset();

        // Step 3: Undo recovery - restore to original state using OVERWRITE mode
        KvRecordBatch undoBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 100L, 500, "Original"}));
        kvTablet.putAsLeader(undoBatch, null, MergeMode.OVERWRITE);

        // Verify the undo operation produced correct CDC log
        LogRecords actualLogRecords = readLogRecords(beforeUndoOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        beforeUndoOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                // Before: the aggregated state (count=150, max_val=600)
                                new Object[] {1, 150L, 600, "Updated"},
                                // After: restored to original (count=100, max_val=500)
                                new Object[] {1, 100L, 500, "Original"}));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testOverwriteModeWithNewKey() throws Exception {
        // OVERWRITE mode with a new key should behave like INSERT
        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch, null, MergeMode.OVERWRITE);

        LogRecords actualLogRecords = readLogRecords(0);
        MemoryLogRecords expectedLogs =
                logRecords(
                        0L,
                        Collections.singletonList(ChangeType.INSERT),
                        Collections.singletonList(new Object[] {1, 10L, 100, "Alice"}));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testOverwriteModeWithDelete() throws Exception {
        // Insert initial record
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();

        // Delete with OVERWRITE mode
        KvRecordBatch deleteBatch =
                kvRecordBatchFactory.ofRecords(kvRecordFactory.ofRecord("k1".getBytes(), null));
        kvTablet.putAsLeader(deleteBatch, null, MergeMode.OVERWRITE);

        // Verify DELETE is produced
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Collections.singletonList(ChangeType.DELETE),
                        Collections.singletonList(new Object[] {1, 10L, 100, "Alice"}));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testMixedMergeModeOperations() throws Exception {
        // Test interleaved DEFAULT and OVERWRITE operations

        // 1. Insert with DEFAULT
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "v1"}));
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        // 2. Update with DEFAULT (should aggregate)
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 5L, 150, "v2"}));
        kvTablet.putAsLeader(batch2, null, MergeMode.DEFAULT);

        long afterDefaultOffset = logTablet.localLogEndOffset();

        // 3. Overwrite with specific value
        KvRecordBatch batch3 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1".getBytes(), new Object[] {1, 20L, 80, "v3"}));
        kvTablet.putAsLeader(batch3, null, MergeMode.OVERWRITE);

        long afterOverwriteOffset = logTablet.localLogEndOffset();

        // 4. Continue with DEFAULT (should aggregate from overwritten value)
        KvRecordBatch batch4 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 200, "v4"}));
        kvTablet.putAsLeader(batch4, null, MergeMode.DEFAULT);

        // Verify the final aggregation is based on overwritten value
        LogRecords actualLogRecords = readLogRecords(afterOverwriteOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        afterOverwriteOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                // Before: overwritten value
                                new Object[] {1, 20L, 80, "v3"},
                                // After: aggregated from overwritten value
                                // count=20+10=30, max_val=max(80,200)=200
                                new Object[] {1, 30L, 200, "v4"}));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testOverwriteModeWithPartialUpdate() throws Exception {
        // Insert initial record
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();

        // Partial update with OVERWRITE mode (only update id and count columns)
        int[] targetColumns = new int[] {0, 1}; // id and count
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 5L, null, null}));
        kvTablet.putAsLeader(batch2, targetColumns, MergeMode.OVERWRITE);

        // Verify partial update with OVERWRITE: count should be replaced (not aggregated)
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"}, // before
                                new Object[] {
                                    1, 5L, 100, "Alice"
                                } // after: count replaced, others unchanged
                                ));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    @Test
    void testOverwriteModeWithMultipleKeys() throws Exception {
        // Insert multiple records
        List<KvRecord> initialRecords =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}),
                        kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, 20L, 200, "Bob"}));
        KvRecordBatch batch1 = kvRecordBatchFactory.ofRecords(initialRecords);
        kvTablet.putAsLeader(batch1, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();

        // Overwrite multiple keys in single batch
        List<KvRecord> overwriteRecords =
                Arrays.asList(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 5L, 50, "Alice2"}),
                        kvRecordFactory.ofRecord(
                                "k2".getBytes(), new Object[] {2, 8L, 80, "Bob2"}));
        KvRecordBatch batch2 = kvRecordBatchFactory.ofRecords(overwriteRecords);
        kvTablet.putAsLeader(batch2, null, MergeMode.OVERWRITE);

        // Verify both keys are overwritten (not aggregated)
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"},
                                new Object[] {1, 5L, 50, "Alice2"}, // k1 overwritten
                                new Object[] {2, 20L, 200, "Bob"},
                                new Object[] {2, 8L, 80, "Bob2"} // k2 overwritten
                                ));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    // ==================== Default MergeMode Tests ====================

    @Test
    void testDefaultMergeModeIsDefault() throws Exception {
        // Insert initial record using default (no mergeMode parameter)
        KvRecordBatch batch1 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(batch1, null); // Using overload without mergeMode

        long endOffset = logTablet.localLogEndOffset();

        // Update using default (should aggregate)
        KvRecordBatch batch2 =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 5L, 150, "Bob"}));
        kvTablet.putAsLeader(batch2, null); // Using overload without mergeMode

        // Verify aggregation happened (proving default is DEFAULT)
        LogRecords actualLogRecords = readLogRecords(endOffset);
        MemoryLogRecords expectedLogs =
                logRecords(
                        endOffset,
                        Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                new Object[] {1, 10L, 100, "Alice"},
                                new Object[] {
                                    1, 15L, 150, "Bob"
                                } // count=10+5=15, max=max(100,150)=150
                                ));

        assertThatLogRecords(actualLogRecords)
                .withSchema(AGG_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .assertCheckSum(true)
                .isEqualTo(expectedLogs);
    }

    // ==================== Per-Record MutationType RETRACT Tests ====================

    @Test
    void testRetractRejectedForNonAggregationTable() throws Exception {
        // Create a table with first_row merge engine (non-aggregation)
        Schema defaultSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        Map<String, String> firstRowConfig = new HashMap<>();
        firstRowConfig.put("table.merge-engine", "first_row");
        initTablets(defaultSchema, firstRowConfig);

        RowType defaultRowType = defaultSchema.getRowType();
        KvRecordTestUtils.KvRecordFactory defaultKvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(defaultRowType);

        // Send a RETRACT record to a non-aggregation table
        List<MutationRecordEntry> entries =
                Collections.singletonList(
                        MutationRecordEntry.of(
                                MutationType.RETRACT,
                                defaultKvRecordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {1, "old"})));
        KvRecordBatch batch = kvRecordBatchFactory.ofRecordsWithMutationType(entries);

        assertThatThrownBy(() -> kvTablet.putAsLeader(batch, null, MergeMode.DEFAULT))
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining("RETRACT")
                .hasMessageContaining("aggregation");
    }

    @Test
    void testRetractRejectedForNonRetractableFunction() throws Exception {
        // AGG_SCHEMA has MAX which does not support retract
        // Send a RETRACT record — should be rejected
        // Insert initial record first
        KvRecordBatch initBatch =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(
                                "k1".getBytes(), new Object[] {1, 10L, 100, "Alice"}));
        kvTablet.putAsLeader(initBatch, null, MergeMode.DEFAULT);

        long endOffset = logTablet.localLogEndOffset();
        List<MutationRecordEntry> entries =
                Arrays.asList(
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                kvRecordFactory.ofRecord(
                                        "k2".getBytes(), new Object[] {2, 7L, 9, "new"})),
                        MutationRecordEntry.of(
                                MutationType.RETRACT,
                                kvRecordFactory.ofRecord(
                                        "k1".getBytes(), new Object[] {1, 5L, 50, "old"})));
        KvRecordBatch batch = kvRecordBatchFactory.ofRecordsWithMutationType(entries);

        assertThatThrownBy(() -> kvTablet.putAsLeader(batch, null, MergeMode.DEFAULT))
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining("Column 'max_val' does not support RETRACT.");
        assertThat(logTablet.localLogEndOffset()).isEqualTo(endOffset);
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of("k2".getBytes()))).isNull();
    }

    @Test
    void testCommittedProductRetractReplayDoesNotDivideAgain() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("factor", DataTypes.DECIMAL(10, 2), AggFunctions.PRODUCT())
                        .primaryKey("id")
                        .build();
        initTablets(schema);
        KvRecordTestUtils.KvRecordFactory factory =
                KvRecordTestUtils.KvRecordFactory.of(schema.getRowType());
        Decimal three = Decimal.fromBigDecimal(new BigDecimal("3.00"), 10, 2);
        byte[] key = "k1".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(factory.ofRecord(key, new Object[] {1, three})),
                null,
                MergeMode.DEFAULT);
        KvRecordBatch retract =
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Collections.singletonList(
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        factory.ofRecord(key, new Object[] {1, three}))),
                        17L,
                        0);
        long committedOffset = kvTablet.putAsLeader(retract, null, MergeMode.DEFAULT).lastOffset();
        long afterRetract = logTablet.localLogEndOffset();

        LogAppendInfo duplicateInfo = kvTablet.putAsLeader(retract, null, MergeMode.DEFAULT);
        assertThat(duplicateInfo.duplicated()).isTrue();
        assertThat(duplicateInfo.shallowCount()).isEqualTo(1);
        assertThat(committedOffset).isEqualTo(afterRetract - 1);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(afterRetract);
        byte[] value = kvTablet.getKvPreWriteBuffer().get(Key.of(key)).get();
        assertThat(
                        new ValueDecoder(schemaGetter, KvFormat.COMPACTED)
                                .decodeValue(value)
                                .row
                                .getDecimal(1, 10, 2))
                .isEqualTo(Decimal.fromBigDecimal(new BigDecimal("1.00"), 10, 2));
    }

    @Test
    void testCorruptDuplicateTypedBatchRollsBackAndThrowsCorruptMessage() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("factor", DataTypes.DECIMAL(10, 2), AggFunctions.PRODUCT())
                        .primaryKey("id")
                        .build();
        initTablets(schema);
        KvRecordTestUtils.KvRecordFactory factory =
                KvRecordTestUtils.KvRecordFactory.of(schema.getRowType());
        Decimal three = Decimal.fromBigDecimal(new BigDecimal("3.00"), 10, 2);
        Decimal two = Decimal.fromBigDecimal(new BigDecimal("2.00"), 10, 2);
        byte[] retractKey = "k1".getBytes();
        byte[] upsertKey = "k2".getBytes();
        KvRecord initial = factory.ofRecord(retractKey, new Object[] {1, three});
        kvTablet.putAsLeader(kvRecordBatchFactory.ofRecords(initial), null, MergeMode.DEFAULT);
        List<MutationRecordEntry> entries =
                Arrays.asList(
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                factory.ofRecord(upsertKey, new Object[] {2, three})),
                        MutationRecordEntry.of(MutationType.RETRACT, initial));
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecordsWithMutationType(entries, 17L, 0),
                null,
                MergeMode.DEFAULT);
        long endOffset = logTablet.localLogEndOffset();
        DefaultKvRecordBatch corrupt =
                (DefaultKvRecordBatch)
                        kvRecordBatchFactory.ofRecordsWithMutationType(entries, 17L, 0);
        MemorySegment segment = corrupt.getMemorySegment();
        int crcOffset = corrupt.getPosition() + Integer.BYTES + Byte.BYTES;
        segment.put(crcOffset, (byte) (segment.get(crcOffset) ^ 1));

        assertThatThrownBy(() -> kvTablet.putAsLeader(corrupt, null, MergeMode.DEFAULT))
                .isInstanceOf(CorruptMessageException.class);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(endOffset);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(factory.ofRecord(upsertKey, new Object[] {2, two})),
                null,
                MergeMode.DEFAULT);
        byte[] value = kvTablet.getKvPreWriteBuffer().get(Key.of(upsertKey)).get();
        assertThat(
                        new ValueDecoder(schemaGetter, KvFormat.COMPACTED)
                                .decodeValue(value)
                                .row
                                .getDecimal(1, 10, 2))
                .isEqualTo(Decimal.fromBigDecimal(new BigDecimal("6.00"), 10, 2));
    }

    @Test
    void testMixedBatchKeepsIntermediateChangesWhenFinalValueIsUnchanged() throws Exception {
        initTablets(RETRACT_SAFE_SCHEMA);
        byte[] key = "k1".getBytes();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        RETRACT_KV_RECORD_FACTORY.ofRecord(key, new Object[] {1, 100L, "initial"})),
                null,
                MergeMode.DEFAULT);
        long endOffset = logTablet.localLogEndOffset();

        List<MutationRecordEntry> entries =
                Arrays.asList(
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                RETRACT_KV_RECORD_FACTORY.ofRecord(
                                        "k2".getBytes(), new Object[] {2, 50L, "new"})),
                        MutationRecordEntry.of(
                                MutationType.RETRACT,
                                RETRACT_KV_RECORD_FACTORY.ofRecord(
                                        key, new Object[] {1, 20L, "initial"})),
                        MutationRecordEntry.of(
                                MutationType.RETRACT,
                                RETRACT_KV_RECORD_FACTORY.ofRecord(
                                        key, new Object[] {1, 10L, "initial"})),
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                RETRACT_KV_RECORD_FACTORY.ofRecord(
                                        key, new Object[] {1, 30L, "initial"})));
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecordsWithMutationType(entries), null, MergeMode.DEFAULT);

        assertThatLogRecords(readLogRecords(endOffset))
                .withSchema(RETRACT_SAFE_ROW_TYPE)
                .assertCheckSum(true)
                .isEqualTo(
                        logRecords(
                                RETRACT_SAFE_ROW_TYPE,
                                endOffset,
                                Arrays.asList(
                                        ChangeType.INSERT,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER),
                                Arrays.asList(
                                        new Object[] {2, 50L, "new"},
                                        new Object[] {1, 100L, "initial"},
                                        new Object[] {1, 80L, null},
                                        new Object[] {1, 80L, null},
                                        new Object[] {1, 70L, null},
                                        new Object[] {1, 70L, null},
                                        new Object[] {1, 100L, "initial"})));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRetractStateIndependentOfBatchBoundaries(boolean splitBatch) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.INT(), AggFunctions.LAST_VALUE_IGNORE_NULLS())
                        .primaryKey("id")
                        .build();
        initTablets(schema, Collections.singletonMap("table.delete.behavior", "disable"));
        KvRecordTestUtils.KvRecordFactory factory =
                KvRecordTestUtils.KvRecordFactory.of(schema.getRowType());
        List<MutationRecordEntry> entries =
                Arrays.asList(
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                factory.ofRecord("k1".getBytes(), new Object[] {1, 5})),
                        MutationRecordEntry.of(
                                MutationType.RETRACT,
                                factory.ofRecord("k1".getBytes(), new Object[] {1, 5})),
                        MutationRecordEntry.of(
                                MutationType.UPSERT,
                                factory.ofRecord("k1".getBytes(), new Object[] {1, null})));
        long startOffset = logTablet.localLogEndOffset();
        int start = 0;
        for (int end = 1; end <= entries.size(); end++) {
            if (end == entries.size() || splitBatch) {
                kvTablet.putAsLeader(
                        kvRecordBatchFactory.ofRecordsWithMutationType(entries.subList(start, end)),
                        null,
                        MergeMode.DEFAULT);
                start = end;
            }
        }

        ChangeType[] expectedTypes = {
            ChangeType.INSERT,
            ChangeType.UPDATE_BEFORE,
            ChangeType.UPDATE_AFTER,
            ChangeType.UPDATE_BEFORE,
            ChangeType.UPDATE_AFTER
        };
        Integer[] expectedValues = {5, 5, null, null, null};
        int index = 0;
        try (LogRecordReadContext context =
                LogRecordReadContext.createArrowReadContext(
                        schema.getRowType(), SCHEMA_ID, schemaGetter)) {
            for (LogRecordBatch batch : readLogRecords(startOffset).batches()) {
                try (CloseableIterator<LogRecord> records = batch.records(context)) {
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        assertThat(index).isLessThan(expectedTypes.length);
                        assertThat(record.getChangeType()).isEqualTo(expectedTypes[index]);
                        assertThat(record.getRow().getInt(0)).isEqualTo(1);
                        if (expectedValues[index] == null) {
                            assertThat(record.getRow().isNullAt(1)).isTrue();
                        } else {
                            assertThat(record.getRow().getInt(1)).isEqualTo(expectedValues[index]);
                        }
                        index++;
                    }
                }
            }
        }
        assertThat(index).isEqualTo(expectedTypes.length);
    }

    // ==================== Mutation Type Validation Tests ====================

    @ParameterizedTest
    @EnumSource(
            value = MutationType.class,
            names = {"UPSERT", "RETRACT"})
    void testMutationTypeRejectsMissingRow(MutationType mutation) throws Exception {
        initTablets(RETRACT_SAFE_SCHEMA);
        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Collections.singletonList(
                                MutationRecordEntry.of(
                                        mutation,
                                        RETRACT_KV_RECORD_FACTORY.ofRecord(
                                                "k1".getBytes(), null))));
        assertThatThrownBy(() -> kvTablet.putAsLeader(batch, null, MergeMode.DEFAULT))
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining(mutation.name())
                .hasMessageContaining("row value");
    }

    @Test
    void testRejectConditionalDeleteWithoutSequenceGroupsForMissingKey() throws Exception {
        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Collections.singletonList(
                                MutationRecordEntry.of(
                                        MutationType.DELETE,
                                        kvRecordFactory.ofRecord(
                                                "k1".getBytes(),
                                                new Object[] {1, 100L, 10, "a"}))));
        assertThatThrownBy(() -> kvTablet.putAsLeader(batch, null, MergeMode.DEFAULT))
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining("Conditional deletes require sequence groups");
    }

    @Test
    void testExplicitDeleteRemovesTheRowRetainedByRetract() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING(), AggFunctions.LAST_VALUE())
                        .primaryKey("id")
                        .build();
        initTablets(schema, Collections.singletonMap("table.delete.behavior", "allow"));
        RowType rowType = schema.getRowType();
        KvRecordTestUtils.KvRecordFactory factory = KvRecordTestUtils.KvRecordFactory.of(rowType);
        byte[] key = "k1".getBytes();
        Object[] row = {1, "hello"};
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(factory.ofRecord(key, row)),
                null,
                MergeMode.DEFAULT);

        long offset = logTablet.localLogEndOffset();
        KvRecordBatch batch =
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Arrays.asList(
                                MutationRecordEntry.of(
                                        MutationType.RETRACT, factory.ofRecord(key, row)),
                                MutationRecordEntry.of(
                                        MutationType.DELETE, factory.ofRecord(key, null))));
        kvTablet.putAsLeader(batch, null, MergeMode.DEFAULT);
        assertThatLogRecords(readLogRecords(offset))
                .withSchema(rowType)
                .isEqualTo(
                        logRecords(
                                rowType,
                                offset,
                                Arrays.asList(
                                        ChangeType.UPDATE_BEFORE,
                                        ChangeType.UPDATE_AFTER,
                                        ChangeType.DELETE),
                                Arrays.asList(
                                        row, new Object[] {1, null}, new Object[] {1, null})));
    }

    @Test
    void testCompactDecimalSumRetractPrecisionOverflow() throws Exception {
        Schema nullableSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.DECIMAL(5, 2), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();
        initTablets(nullableSchema);
        RowType nullableRowType = nullableSchema.getRowType();
        KvRecordTestUtils.KvRecordFactory nullableFactory =
                KvRecordTestUtils.KvRecordFactory.of(nullableRowType);
        byte[] key = "k1".getBytes();
        Decimal neg100 = Decimal.fromBigDecimal(new BigDecimal("-100.00"), 5, 2);
        Decimal pos900 = Decimal.fromBigDecimal(new BigDecimal("900.00"), 5, 2);
        Decimal pos150 = Decimal.fromBigDecimal(new BigDecimal("150.00"), 5, 2);
        Decimal pos950 = Decimal.fromBigDecimal(new BigDecimal("950.00"), 5, 2);
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        nullableFactory.ofRecord(key, new Object[] {1, neg100}),
                        nullableFactory.ofRecord(key, new Object[] {1, pos900}),
                        nullableFactory.ofRecord(key, new Object[] {1, pos150})),
                null,
                MergeMode.DEFAULT);

        long offset = logTablet.localLogEndOffset();
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Collections.singletonList(
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        nullableFactory.ofRecord(key, new Object[] {1, neg100})))),
                null,
                MergeMode.DEFAULT);

        byte[] storedBytes = kvTablet.getKvPreWriteBuffer().get(Key.of(key)).get();
        assertThat(
                        new ValueDecoder(schemaGetter, KvFormat.COMPACTED)
                                .decodeValue(storedBytes)
                                .row
                                .isNullAt(1))
                .isTrue();
        assertThatLogRecords(readLogRecords(offset))
                .withSchema(nullableRowType)
                .isEqualTo(
                        logRecords(
                                nullableRowType,
                                offset,
                                Arrays.asList(ChangeType.UPDATE_BEFORE, ChangeType.UPDATE_AFTER),
                                Arrays.asList(new Object[] {1, pos950}, new Object[] {1, null})));
    }

    @Test
    void testNotNullCompactDecimalSumRetractOverflowRollsBackBatch() throws Exception {
        Schema notNullSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.DECIMAL(5, 2).copy(false), AggFunctions.SUM())
                        .primaryKey("id")
                        .build();
        initTablets(notNullSchema);
        RowType notNullRowType = notNullSchema.getRowType();
        KvRecordTestUtils.KvRecordFactory factory =
                KvRecordTestUtils.KvRecordFactory.of(notNullRowType);
        byte[] key1 = "k1".getBytes();
        byte[] key2 = "k2".getBytes();
        Decimal neg100 = Decimal.fromBigDecimal(new BigDecimal("-100.00"), 5, 2);
        Decimal pos900 = Decimal.fromBigDecimal(new BigDecimal("900.00"), 5, 2);
        Decimal pos150 = Decimal.fromBigDecimal(new BigDecimal("150.00"), 5, 2);
        Decimal pos950 = Decimal.fromBigDecimal(new BigDecimal("950.00"), 5, 2);
        Decimal pos10 = Decimal.fromBigDecimal(new BigDecimal("10.00"), 5, 2);

        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        factory.ofRecord(key1, new Object[] {1, neg100}),
                        factory.ofRecord(key1, new Object[] {1, pos900}),
                        factory.ofRecord(key1, new Object[] {1, pos150})),
                null,
                MergeMode.DEFAULT);
        long endOffset = logTablet.localLogEndOffset();

        KvRecordBatch failingBatch =
                kvRecordBatchFactory.ofRecordsWithMutationType(
                        Arrays.asList(
                                MutationRecordEntry.of(
                                        MutationType.UPSERT,
                                        factory.ofRecord(key2, new Object[] {2, pos10})),
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        factory.ofRecord(key1, new Object[] {1, neg100}))));

        assertThatThrownBy(() -> kvTablet.putAsLeader(failingBatch, null, MergeMode.DEFAULT))
                .isInstanceOf(InvalidKvMutationException.class);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(endOffset);
        assertThat(kvTablet.getKvPreWriteBuffer().get(Key.of(key2))).isNull();
        byte[] storedBytes = kvTablet.getKvPreWriteBuffer().get(Key.of(key1)).get();
        assertThat(
                        new ValueDecoder(schemaGetter, KvFormat.COMPACTED)
                                .decodeValue(storedBytes)
                                .row
                                .getDecimal(1, 5, 2))
                .isEqualTo(pos950);
    }

    // ==================== Helper Methods ====================

    private LogRecords readLogRecords(long startOffset) throws Exception {
        return logTablet
                .read(startOffset, Integer.MAX_VALUE, FetchIsolation.LOG_END, false, null, null)
                .getRecords();
    }

    private MemoryLogRecords logRecords(
            RowType rowType, long baseOffset, List<ChangeType> changeTypes, List<Object[]> rows)
            throws Exception {
        return createBasicMemoryLogRecords(
                rowType,
                SCHEMA_ID,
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

    private MemoryLogRecords logRecords(
            long baseOffset, List<ChangeType> changeTypes, List<Object[]> rows) throws Exception {
        return logRecords(AGG_ROW_TYPE, baseOffset, changeTypes, rows);
    }
}
