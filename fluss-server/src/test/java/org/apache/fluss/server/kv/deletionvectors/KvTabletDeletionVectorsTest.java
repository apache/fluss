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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.DefaultValueRecordBatch;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.record.KvRecordTestUtils.MutationRecordEntry;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.decode.RowDecoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the write path of a {@link KvTablet} of a table with deletion vectors: each value keeps its
 * version offset, and each change hands over the version it supersedes.
 */
class KvTabletDeletionVectorsTest {

    private static final short SCHEMA_ID = 1;
    private static final int KEYS = 40;
    // a table with the aggregation merge engine, whose SUM column accepts RETRACT
    private static final Schema SUM_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                    .primaryKey("id")
                    .build();

    private final KvRecordBatchFactory batches = KvRecordBatchFactory.of(SCHEMA_ID);
    private final KvRecordFactory records = KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
    private final RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    private final List<LogTablet> logs = new ArrayList<>();
    private final List<KvTablet> kvs = new ArrayList<>();

    private @TempDir File tempDir;

    @AfterEach
    void afterEach() throws Exception {
        for (KvTablet kv : kvs) {
            kv.close();
        }
        for (LogTablet log : logs) {
            log.close();
        }
        allocator.close();
    }

    /**
     * Random batches of upserts and deletes. Each change names the version that a model of the live
     * versions predicts, and the pending deletes hold the superseded versions as dead. RocksDB
     * keeps each live key's version offset.
     */
    @ParameterizedTest
    @EnumSource(ChangelogImage.class)
    void testChangesNameTheVersionsTheySupersede(ChangelogImage image) throws Exception {
        KvTablet kv = open(tableConf(image), DATA1_SCHEMA_PK);
        LogTablet log = logs.get(0);
        PendingDeletes pendingDeletes = kv.getDeletionVectorManager().pendingDeletes();
        Random random = new Random(42); // fixed seed for reproducible tests
        // key to the offset of its live version
        Map<Integer, Long> versions = new TreeMap<>();
        TreeSet<Long> superseded = new TreeSet<>();
        for (int step = 0; step < 300; step++) {
            List<KvRecord> batch = new ArrayList<>();
            // the key of each record, and whether it is a delete
            List<Integer> writtenKeys = new ArrayList<>();
            List<Boolean> deletes = new ArrayList<>();
            int size = 1 + random.nextInt(20);
            for (int i = 0; i < size; i++) {
                int k = random.nextInt(KEYS);
                // about a quarter of the records are deletes
                boolean delete = random.nextInt(4) == 0;
                batch.add(
                        records.ofRecord(
                                key(k),
                                delete ? null : new Object[] {k, "v" + random.nextInt(1000)}));
                writtenKeys.add(k);
                deletes.add(delete);
            }
            kv.putAsLeader(batches.ofRecords(batch), null);

            List<KeyChange> changes = drain(kv, log.localLogEndOffset());
            int next = 0;
            for (int i = 0; i < writtenKeys.size(); i++) {
                int k = writtenKeys.get(i);
                boolean delete = deletes.get(i);
                Long previous = versions.get(k);
                if (delete && previous == null) {
                    // deleting an absent key changes nothing
                    continue;
                }
                KeyChange change = changes.get(next++);
                assertThat(keyOf(change.getKey())).isEqualTo(k);
                assertThat(change.getSupersededVersionOffset())
                        .isEqualTo(previous == null ? -1 : previous);
                assertThat(change.isInsert()).isEqualTo(previous == null);
                if (previous != null) {
                    superseded.add(previous);
                }
                if (delete) {
                    versions.remove(k);
                } else {
                    versions.put(k, change.getRecordOffset());
                }
            }
            assertThat(next).isEqualTo(changes.size());
            pendingDeletes.enqueue(changes);
            if (random.nextInt(10) < 4) {
                // the high watermark passes the batch and the KV flushes it to RocksDB
                log.updateHighWatermark(log.localLogEndOffset());
                flushAndWait(kv, log.localLogEndOffset());
            }
        }

        long logEnd = log.localLogEndOffset();
        log.updateHighWatermark(logEnd);
        flushAndWait(kv, logEnd);
        List<ByteBuffer> lakeKeys = new ArrayList<>();
        pendingDeletes.applyUpTo(logEnd, 0, lakeKeys);
        assertThat(pendingDeletes.deadVersions())
                .containsExactly(superseded.stream().mapToLong(Long::longValue).toArray());
        // every superseded version is in the log, so no key is looked up in the lake
        assertThat(lakeKeys).isEmpty();

        for (int k = 0; k < KEYS; k++) {
            byte[] raw = kv.getRocksDBKv().get(key(k));
            assertThat(raw == null).isEqualTo(!versions.containsKey(k));
            if (raw != null) {
                assertThat(KvValueLayout.TAGGED.readValueTag(raw)).isEqualTo(versions.get(k));
            }
        }
    }

    /**
     * Lookups and scans of a table with deletion vectors strip the version offset and return the
     * plain values of the live keys.
     */
    @Test
    void testReadersReturnPlainValues() throws Exception {
        KvTablet kv = open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        kv.putAsLeader(
                batches.ofRecords(
                        Arrays.asList(
                                records.ofRecord(key(1), new Object[] {1, "a"}),
                                records.ofRecord(key(2), new Object[] {2, "b"}),
                                records.ofRecord(key(3), new Object[] {3, "c"}))),
                null);
        // k1 updated, k2 deleted
        kv.putAsLeader(
                batches.ofRecords(
                        Arrays.asList(
                                records.ofRecord(key(1), new Object[] {1, "a2"}),
                                records.ofRecord(key(2), null))),
                null);
        LogTablet log = logs.get(0);
        log.updateHighWatermark(log.localLogEndOffset());
        flushAndWait(kv, log.localLogEndOffset());

        assertThat(kv.multiGet(Arrays.asList(key(1), key(2), key(3))))
                .extracting(KvTabletDeletionVectorsTest::bytes)
                .containsExactly(
                        plainValue(DATA1_SCHEMA_PK, 1, "a2"),
                        null,
                        plainValue(DATA1_SCHEMA_PK, 3, "c"));
        // scans return the live keys in key order
        assertThat(kv.limitScan(KEYS))
                .extracting(ByteArraySlice::toByteArray)
                .containsExactly(
                        plainValue(DATA1_SCHEMA_PK, 1, "a2"), plainValue(DATA1_SCHEMA_PK, 3, "c"));
        DefaultValueRecordBatch.Builder scanned = DefaultValueRecordBatch.builder();
        try (ScannerContext scan = kv.openScan("tagged", -1, 0).getContext()) {
            while (scan.isValid()) {
                scan.appendCurrentValue(scanned);
                scan.advance();
            }
        }
        RowDecoder decoder =
                RowDecoder.create(
                        KvFormat.COMPACTED,
                        DATA1_SCHEMA_PK.getRowType().getChildren().toArray(new DataType[0]));
        assertThat(scanned.build().records(schemaId -> decoder))
                .extracting(record -> record.getRow().copy())
                .containsExactly(
                        compactedRow(DATA1_SCHEMA_PK.getRowType(), new Object[] {1, "a2"}),
                        compactedRow(DATA1_SCHEMA_PK.getRowType(), new Object[] {3, "c"}));
    }

    /**
     * A RETRACT names the version it supersedes, like an upsert: it inserts on a key without a
     * value and updates a key with one.
     */
    @Test
    void testRetractNamesTheSupersededVersion() throws Exception {
        Configuration tableConf = tableConf(ChangelogImage.FULL);
        tableConf.set(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION);
        KvTablet kv = open(tableConf, SUM_SCHEMA);
        KvRecordFactory sums = KvRecordFactory.of(SUM_SCHEMA.getRowType());

        // +I k001 at 0
        kv.putAsLeader(batches.ofRecords(sums.ofRecord(key(1), new Object[] {1, 10L})), null);
        kv.putAsLeader(
                batches.ofRecordsWithMutationType(
                        Arrays.asList(
                                // -U/+U k001 at 1 and 2
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(1), new Object[] {1, 3L})),
                                // +I k002 at 3: the key has no value
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(2), new Object[] {2, 4L})),
                                // -U/+U k001 at 4 and 5
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(1), new Object[] {1, 2L})))),
                null);

        assertThat(describe(drain(kv, 6)))
                .containsExactly(
                        "k001@0 insert",
                        "k001@2 supersedes 0",
                        "k002@3 insert",
                        "k001@5 supersedes 2");
    }

    /**
     * If the hand-off fails after the batch is in the log, the write and its KV state stay; the
     * failure is handed over instead.
     */
    @Test
    void testFailedHandOffKeepsTheAppendedBatch() throws Exception {
        KvTablet kv = open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        ChangeHandOff handOff = kv.getDeletionVectorManager().handOff();
        AtomicBoolean failed = new AtomicBoolean();
        handOff.setBeforeAdd(
                () -> {
                    if (failed.compareAndSet(false, true)) {
                        throw new IllegalStateException("hand-off failed");
                    }
                });

        assertThatCode(
                        () ->
                                kv.putAsLeader(
                                        batches.ofRecords(
                                                records.ofRecord(key(1), new Object[] {1, "v1"})),
                                        null))
                .doesNotThrowAnyException();
        assertThat(logs.get(0).localLogEndOffset()).isEqualTo(1L);
        assertThat(kv.multiGetFromBufferOrKv(Collections.singletonList(key(1))))
                .doesNotContainNull();
        List<ChangeHandOff.Batch> drained = new ArrayList<>();
        handOff.drain(drained::add);
        assertThat(drained).singleElement().satisfies(b -> assertThat(b.changes).isEmpty());
        assertThat(drained.get(0).failure).hasMessage("hand-off failed");

        // the next write of the key updates the appended row
        kv.putAsLeader(batches.ofRecords(records.ofRecord(key(1), new Object[] {1, "v2"})), null);
        assertThat(describe(drain(kv, 3))).containsExactly("k001@2 supersedes 0");
    }

    /**
     * A batch an idempotent writer sends again is a duplicate: it writes nothing, so it hands
     * nothing over.
     */
    @Test
    void testDuplicateBatchHandsOverNothing() throws Exception {
        KvTablet kv = open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        long writerId = 100L;
        KvRecordBatch batch =
                batches.ofRecords(
                        Collections.singletonList(records.ofRecord(key(1), new Object[] {1, "v1"})),
                        writerId,
                        0);
        kv.putAsLeader(batch, null);
        assertThat(describe(drain(kv, 1))).containsExactly("k001@0 insert");

        // the same batch again, with the same writer id and batch sequence
        kv.putAsLeader(batch, null);
        assertThat(drain(kv, 1)).isEmpty();
    }

    /**
     * A partial delete that leaves other columns of the row updates the row, which supersedes its
     * version like any update.
     */
    @Test
    void testDeleteThatLeavesARowRecordsTheUpdate() throws Exception {
        KvTablet kv = open(tableConf(ChangelogImage.FULL), DATA2_SCHEMA);
        KvRecordFactory rows = KvRecordFactory.of(DATA2_SCHEMA.getRowType());
        // +I k001 at 0
        kv.putAsLeader(
                batches.ofRecords(rows.ofRecord(key(1), new Object[] {1, "b1", "c1"})), null);
        // deletes column b only, so c stays: -U at 1, +U at 2
        kv.putAsLeader(batches.ofRecords(rows.ofRecord(key(1), null)), new int[] {0, 1});

        assertThat(describe(drain(kv, 3))).containsExactly("k001@0 insert", "k001@2 supersedes 0");
    }

    /** A historical partition can't keep deletion vectors, so its tablet refuses to open. */
    @Test
    void testHistoricalPartitionRefusesDeletionVectors() {
        PhysicalTablePath historical =
                PhysicalTablePath.of(
                        TablePath.of("db", "deletion_vectors"), HISTORICAL_PARTITION_VALUE);
        File kvDir = new File(tempDir, "kv");
        assertThat(kvDir.mkdirs()).isTrue();
        assertThatThrownBy(
                        () ->
                                open(
                                        tableConf(ChangelogImage.FULL),
                                        DATA1_SCHEMA_PK,
                                        kvDir,
                                        historical))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("historical partition");
    }

    /** The pending deletes share the KV tablet's block cache instead of opening their own. */
    @Test
    void testPendingDeletesShareTheKvBlockCache() throws Exception {
        KvTablet kv = open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        assertThat(kv.getRocksDBKv().getBlockCache()).isNotNull();
        assertThat(kv.getDeletionVectorManager().pendingDeletesStore().blockCache())
                .isSameAs(kv.getRocksDBKv().getBlockCache());
    }

    /** The plain layout has no value tag to keep the version offset in. */
    @Test
    void testPlainLayoutIsRefused() {
        Configuration tableConf = tableConf(ChangelogImage.FULL);
        tableConf.set(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, KvValueLayout.PLAIN.version());
        assertThatThrownBy(() -> open(tableConf, DATA1_SCHEMA_PK))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deletion vectors")
                .hasMessageContaining("layout " + KvValueLayout.PLAIN.version());
    }

    /** Row TTL would write its timestamps into the value tag, which holds the version offset. */
    @Test
    void testRowTtlIsRefused() {
        Configuration tableConf = tableConf(ChangelogImage.FULL);
        tableConf.set(ConfigOptions.TABLE_KV_TTL, Duration.ofDays(1));
        assertThatThrownBy(() -> open(tableConf, DATA1_SCHEMA_PK))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("row TTL");
    }

    /**
     * If opening the deletion vector state fails, the KV RocksDB is closed again, and closing a
     * tablet closes the state's RocksDB, so the next open of the directory succeeds.
     */
    @Test
    void testCloseAndFailedOpenReleaseTheRocksDBs() throws Exception {
        File kvDir = new File(tempDir, "kv");
        assertThat(kvDir.mkdirs()).isTrue();
        // a file in place of the deletion vector state's directory
        File blocker = new File(kvDir, "deletion-vectors");
        assertThat(blocker.createNewFile()).isTrue();
        Configuration tableConf = tableConf(ChangelogImage.FULL);
        assertThatThrownBy(() -> open(tableConf, DATA1_SCHEMA_PK, kvDir))
                .isInstanceOf(IOException.class);

        assertThat(blocker.delete()).isTrue();
        KvTablet kv = open(tableConf, DATA1_SCHEMA_PK, kvDir);
        kv.putAsLeader(batches.ofRecords(records.ofRecord(key(1), new Object[] {1, "v1"})), null);
        kv.close();
        DeletionVectorManager.open(kvDir, logs.get(0).getTableBucket(), null, null).close();
    }

    /**
     * Drains the changes handed over by the tablet's write path, as the bucket's consumer does, and
     * checks that they end at {@code logEnd}.
     */
    private static List<KeyChange> drain(KvTablet kv, long logEnd) {
        List<KeyChange> changes = new ArrayList<>();
        long end =
                kv.getDeletionVectorManager()
                        .handOff()
                        .drain(
                                batch -> {
                                    assertThat(batch.failure).isNull();
                                    changes.addAll(batch.changes);
                                });
        assertThat(end).isEqualTo(logEnd);
        return changes;
    }

    private static List<String> describe(List<KeyChange> changes) {
        List<String> described = new ArrayList<>();
        for (KeyChange change : changes) {
            described.add(
                    DeletionVectorsTestUtils.describe(
                            new String(change.getKey(), StandardCharsets.UTF_8), change));
        }
        return described;
    }

    /** The options of a table with deletion vectors in the tagged layout. */
    private static Configuration tableConf(ChangelogImage image) {
        Configuration tableConf = new Configuration();
        tableConf.set(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true);
        tableConf.set(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, KvValueLayout.TAGGED.version());
        tableConf.set(ConfigOptions.TABLE_CHANGELOG_IMAGE, image);
        return tableConf;
    }

    private KvTablet open(Configuration tableConf, Schema schema) throws Exception {
        File kvDir = new File(tempDir, "kv");
        assertThat(kvDir.mkdirs()).isTrue();
        return open(tableConf, schema, kvDir);
    }

    private KvTablet open(Configuration tableConf, Schema schema, File kvDir) throws Exception {
        return open(
                tableConf,
                schema,
                kvDir,
                PhysicalTablePath.of(TablePath.of("db", "deletion_vectors")));
    }

    /** Opens the KV tablet in {@code kvDir} over the bucket's log, created on the first open. */
    private KvTablet open(
            Configuration tableConf, Schema schema, File kvDir, PhysicalTablePath path)
            throws Exception {
        if (logs.isEmpty()) {
            File logDir = new File(tempDir, "log");
            logs.add(
                    LogTablet.create(
                            logDir,
                            path,
                            LogTestUtils.makeRandomLogTabletDir(
                                    logDir, path.getDatabaseName(), 0L, path.getTableName()),
                            new Configuration(),
                            new AtomicBoolean(false),
                            TestingMetricGroups.TABLET_SERVER_METRICS,
                            0,
                            new FlussScheduler(1),
                            LogFormat.ARROW,
                            1,
                            true,
                            SystemClock.getInstance(),
                            true));
        }
        LogTablet log = logs.get(0);
        TestingSchemaGetter schemaGetter =
                new TestingSchemaGetter(new SchemaInfo(schema, SCHEMA_ID));
        TableConfig tableConfig = new TableConfig(tableConf);
        KvTablet kv =
                KvTablet.create(
                        path,
                        log.getTableBucket(),
                        log,
                        kvDir,
                        new Configuration(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        allocator,
                        new TestingMemorySegmentPool(10 * 1024),
                        KvFormat.COMPACTED,
                        RowMerger.create(tableConfig, KvFormat.COMPACTED, schemaGetter),
                        DEFAULT_COMPRESSION,
                        schemaGetter,
                        tableConfig.getChangelogImage(),
                        KvManager.getDefaultRateLimiter(),
                        new AutoIncrementManager(
                                schemaGetter,
                                path.getTablePath(),
                                new TableConfig(new Configuration()),
                                new TestingSequenceGeneratorFactory()),
                        SystemClock.getInstance(),
                        tableConfig);
        kvs.add(kv);
        return kv;
    }

    private static byte[] plainValue(Schema schema, int k, String value) {
        return ValueEncoder.encodeValue(
                SCHEMA_ID, compactedRow(schema.getRowType(), new Object[] {k, value}));
    }

    private static byte[] bytes(ByteArraySlice slice) {
        return slice == null ? null : slice.toByteArray();
    }

    private static byte[] key(int k) {
        return String.format("k%03d", k).getBytes(StandardCharsets.UTF_8);
    }

    private static int keyOf(byte[] key) {
        return Integer.parseInt(new String(key, StandardCharsets.UTF_8).substring(1));
    }
}
