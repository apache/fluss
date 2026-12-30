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
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.StorageBackpressureException;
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
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.server.kv.KvLogReader;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvRecoverHelper;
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
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.server.kv.KvTabletTestUtils.createDeletionVectorManagerFactory;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the version offsets and pending deletes that a {@link KvTablet} writes. */
class KvTabletDeletionVectorsTest {

    private static final short SCHEMA_ID = 1;
    private static final int KEYS = 40;
    private static final KeyEncoder KEY_ENCODER =
            KeyEncoder.ofPrimaryKeyEncoder(
                    DATA1_TABLE_INFO_PK.getRowType(),
                    DATA1_TABLE_INFO_PK.getPhysicalPrimaryKeys(),
                    DATA1_TABLE_INFO_PK.getTableConfig(),
                    DATA1_TABLE_INFO_PK.isDefaultBucketKey());
    // SUM accepts RETRACT
    private static final Schema SUM_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("total", DataTypes.BIGINT(), AggFunctions.SUM())
                    .primaryKey("id")
                    .build();

    private final KvRecordBatchFactory batches = KvRecordBatchFactory.of(SCHEMA_ID);
    private final KvRecordFactory records = KvRecordFactory.of(DATA1_SCHEMA_PK.getRowType());
    private final RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);

    private @TempDir File tempDir;
    private LogTablet log;
    // null if the open failed
    private KvTablet kv;

    @AfterEach
    void afterEach() throws Exception {
        if (kv != null) {
            kv.close();
        }
        log.close();
        allocator.close();
    }

    /** Checks random upserts and deletes against a model of each key's live version. */
    @ParameterizedTest
    @EnumSource(ChangelogImage.class)
    void testPendingDeletesOnFlushAndRebuild(ChangelogImage image) throws Exception {
        open(tableConf(image), DATA1_SCHEMA_PK);
        Random random = new Random(42); // fixed seed for reproducible tests
        // key to the offset of its live version
        Map<Integer, Long> versions = new TreeMap<>();
        // the pending deletes the model predicts, in log order
        List<String> expected = new ArrayList<>();
        TreeSet<Long> superseded = new TreeSet<>();
        for (int step = 0; step < 300; step++) {
            List<KvRecord> batch = new ArrayList<>();
            long batchStart = log.localLogEndOffset();
            long offset = batchStart;
            int size = 1 + random.nextInt(20);
            for (int i = 0; i < size; i++) {
                int k = random.nextInt(KEYS);
                // about a quarter of the records are deletes
                boolean delete = random.nextInt(4) == 0;
                batch.add(delete ? delete(k) : upsert(k, "v" + random.nextInt(1000)));
                Long previous = versions.get(k);
                if (previous == null) {
                    // deleting an absent key changes nothing
                    if (!delete) {
                        versions.put(k, offset++);
                    }
                    continue;
                }
                // a -D, or the +U of an update, after its -U unless only the after image is logged
                long changeOffset = delete || image == ChangelogImage.WAL ? offset : offset + 1;
                offset = changeOffset + 1;
                expected.add(
                        DeletionVectorsTestUtils.describe(
                                Arrays.toString(key(k)), changeOffset, previous));
                superseded.add(previous);
                if (delete) {
                    versions.remove(k);
                } else {
                    versions.put(k, changeOffset);
                }
            }
            put(batch.toArray(new KvRecord[0]));
            // a batch that changes nothing still takes one offset
            assertThat(log.localLogEndOffset()).isEqualTo(Math.max(offset, batchStart + 1));
            if (random.nextInt(10) < 4) {
                assertThat(flushedPendingDeletes()).isEqualTo(expected);
            }
        }

        assertThat(flushedPendingDeletes()).isEqualTo(expected);
        // every superseded version is in the log
        kv.getDeletionVectorManager().applyNextBatch();
        BucketDeletionVectors deletionVectors =
                kv.getDeletionVectorManager().getDeletionVectors(null);
        assertThat(deletionVectors.getLakeDeletionVectors()).isEmpty();
        assertThat(deletionVectors.getLogDeletionVector().toArray())
                .containsExactly(superseded.stream().mapToLong(Long::longValue).toArray());

        // a new leader rebuilds the same from the log
        assertThat(rebuildPendingDeletes(0)).isEqualTo(expected);

        for (int k = 0; k < KEYS; k++) {
            byte[] raw = kv.getRocksDBKv().get(key(k));
            assertThat(raw == null).isEqualTo(!versions.containsKey(k));
            if (raw != null) {
                assertThat(KvValueLayout.TAGGED.readValueTag(raw)).isEqualTo(versions.get(k));
            }
        }
    }

    /** The lake can hold only the first changes of a log batch. */
    @Test
    void testRebuildFromMiddleOfBatch() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        // k1 and k2 inserted at 0 and 1
        put(upsert(1, "a"), upsert(2, "b"));
        // k1 updated (-U at 2, +U at 3), k2 updated (-U at 4, +U at 5), k1 deleted at 6,
        // k3 inserted at 7 and updated (-U at 8, +U at 9)
        put(upsert(1, "a2"), upsert(2, "b2"), delete(1), upsert(3, "c"), upsert(3, "c2"));
        log.updateHighWatermark(10);

        // versions before 4 are in the lake, where their exact offset doesn't matter
        assertThat(rebuildPendingDeletes(4))
                .containsExactly("[2]@5 supersedes 3", "[1]@6 supersedes 3", "[3]@9 supersedes 7");
    }

    /**
     * A new leader replays the changes above the high watermark into the pre-write buffer. Flushing
     * them later writes their pending deletes, for versions in RocksDB as well as in the buffer.
     */
    @Test
    void testReplayedUncommittedChangesWritePendingDeletes() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        // +I at 0, -U/+U at 1 and 2, -D at 3
        put(upsert(1, "v1"));
        put(upsert(1, "v2"));
        put(delete(1));
        kv.close();
        log.updateHighWatermark(1);

        openNewLeader();
        assertThat(kv.getFlushedLogOffset()).isEqualTo(1);

        log.updateHighWatermark(4);
        flushAndWait(kv, 4);
        assertThat(stored(kv.getDeletionVectorManager().pendingDeletesStore()))
                .containsExactly("[1]@2 supersedes 0", "[1]@3 supersedes 2");
    }

    /**
     * The previous leader can have acknowledged changes that are above the new leader's high
     * watermark, so reads wait for them.
     */
    @Test
    void testReadsOfANewLeaderWaitForItsWholeLog() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        put(upsert(1, "v1"));
        put(upsert(1, "v2"));
        kv.close();

        openNewLeader();
        DeletionVectorManager manager = kv.getDeletionVectorManager();
        assertThatThrownBy(() -> manager.getDeletionVectors(null))
                .isInstanceOf(DeletionVectorsNotReadyException.class)
                .hasMessageContaining("reads must reach 3");

        log.updateHighWatermark(3);
        // a retried write is committed, but not covered yet
        assertThat(manager.canAcknowledge(3)).isFalse();
        flushAndWait(kv, 3);
        manager.applyNextBatch();
        assertThat(manager.getDeletionVectors(null).getLogDeletionVector().toArray())
                .containsExactly(0);
    }

    @Test
    void testReadersReturnPlainValues() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        put(upsert(1, "a"), upsert(2, "b"), upsert(3, "c"));
        put(upsert(1, "a2"), delete(2));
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

    /** A RETRACT inserts on a key without a value and updates a key with one, like an upsert. */
    @Test
    void testRetractRecordsTheVersionItSupersedes() throws Exception {
        Configuration tableConf = tableConf(ChangelogImage.FULL);
        tableConf.set(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION);
        open(tableConf, SUM_SCHEMA);
        KvRecordFactory sums = KvRecordFactory.of(SUM_SCHEMA.getRowType());

        // +I k1 at 0
        kv.putAsLeader(batches.ofRecords(sums.ofRecord(key(1), new Object[] {1, 10L})), null);
        kv.putAsLeader(
                batches.ofRecordsWithMutationType(
                        Arrays.asList(
                                // -U/+U k1 at 1 and 2
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(1), new Object[] {1, 3L})),
                                // +I k2 at 3: the key has no value
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(2), new Object[] {2, 4L})),
                                // -U/+U k1 at 4 and 5
                                MutationRecordEntry.of(
                                        MutationType.RETRACT,
                                        sums.ofRecord(key(1), new Object[] {1, 2L})))),
                null);

        assertThat(flushedPendingDeletes())
                .containsExactly("[1]@2 supersedes 0", "[1]@5 supersedes 2");
    }

    /** The pending deletes are written before the KV, so nothing is in RocksDB if they fail. */
    @Test
    void testFailedPendingDeletesWriteFailsTheFlush() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        put(upsert(1, "v1"));
        put(upsert(1, "v2"));
        // a closed store fails every write
        kv.getDeletionVectorManager().pendingDeletesStore().close();

        long logEnd = log.localLogEndOffset();
        log.updateHighWatermark(logEnd);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        kv.requestFlush(logEnd, failure::set);
        waitUntil(() -> failure.get() != null, Duration.ofMinutes(1), "The flush did not fail.");

        assertThat(failure.get()).hasRootCauseInstanceOf(IOException.class);
        assertThat(kv.getFlushedLogOffset()).isLessThan(logEnd);
        assertThat(kv.getRocksDBKv().get(key(1))).isNull();
    }

    /**
     * A flush holds the KV lock, so it is retried if the pending deletes' RocksDB stalls. The write
     * of a rebuild waits.
     */
    @Test
    void testStalledPendingDeletesDelayTheFlush() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        put(upsert(1, "v1"));
        put(upsert(1, "v2"));
        long logEnd = log.localLogEndOffset();
        log.updateHighWatermark(logEnd);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        DeletionVectorManager deletionVectors = kv.getDeletionVectorManager();
        PendingDeletesStore store = deletionVectors.pendingDeletesStore();
        CompletableFuture<Void> waiting;

        store.db().pauseBackgroundWork();
        try {
            assertThat(CompletableFuture.runAsync(() -> fillMemtables(store, logEnd)))
                    .failsWithin(Duration.ofMinutes(1))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(StorageBackpressureException.class);
            assertThat(kv.currentPressure()).isZero();

            kv.requestFlush(logEnd, failure::set);
            waitUntil(
                    () -> kv.currentPressure() > 0,
                    Duration.ofMinutes(1),
                    "The flush was not rejected.");
            assertThat(kv.getFlushedLogOffset()).isLessThan(logEnd);
            waiting =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    store.write(pendingDelete(logEnd, new byte[1]));
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
        } finally {
            store.db().continueBackgroundWork();
        }
        assertThat(waiting).succeedsWithin(Duration.ofMinutes(1));

        waitUntil(
                () -> kv.getFlushedLogOffset() == logEnd && kv.currentPressure() == 0,
                Duration.ofMinutes(1),
                "The flush did not reach the log end or pressure did not clear.");
        assertThat(failure.get()).isNull();
        deletionVectors.applyNextBatch();
        assertThat(deletionVectors.getDeletionVectors(null).getLogDeletionVector().toArray())
                .containsExactly(0L);
    }

    @Test
    void testDuplicateBatchWritesNoPendingDelete() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
        long writerId = 100L;
        kv.putAsLeader(
                batches.ofRecords(Collections.singletonList(upsert(1, "v1")), writerId, 0), null);
        KvRecordBatch update =
                batches.ofRecords(Collections.singletonList(upsert(1, "v2")), writerId, 1);
        kv.putAsLeader(update, null);
        // the same batch again, with the same writer id and batch sequence
        kv.putAsLeader(update, null);

        assertThat(flushedPendingDeletes()).containsExactly("[1]@2 supersedes 0");
    }

    /** A partial delete that leaves other columns is an update. */
    @Test
    void testDeleteThatLeavesARowRecordsTheUpdate() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA2_SCHEMA);
        KvRecordFactory rows = KvRecordFactory.of(DATA2_SCHEMA.getRowType());
        // +I k1 at 0
        kv.putAsLeader(
                batches.ofRecords(rows.ofRecord(key(1), new Object[] {1, "b1", "c1"})), null);
        // deletes column b only, so c stays: -U at 1, +U at 2
        kv.putAsLeader(batches.ofRecords(rows.ofRecord(key(1), null)), new int[] {0, 1});

        assertThat(flushedPendingDeletes()).containsExactly("[1]@2 supersedes 0");
    }

    @Test
    void testHistoricalPartitionRefusesDeletionVectors() {
        PhysicalTablePath historical =
                PhysicalTablePath.of(
                        TablePath.of("db", "deletion_vectors"), HISTORICAL_PARTITION_VALUE);
        assertThatThrownBy(
                        () ->
                                open(
                                        tableConf(ChangelogImage.FULL),
                                        DATA1_SCHEMA_PK,
                                        new File(tempDir, "kv"),
                                        historical))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("historical partition");
    }

    @Test
    void testPendingDeletesShareTheKvBlockCache() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK);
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

    /** A RocksDB left open would lock its directory and fail the next open. */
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
        open(tableConf, DATA1_SCHEMA_PK, kvDir);
        put(upsert(1, "v1"));
        kv.close();
        DeletionVectorManager.open(
                        log.getTableBucket(), kvDir, null, null, () -> 0, null, null, null)
                .close();
    }

    /** Opens a KV tablet on another server's empty directory, and recovers it from the log. */
    private void openNewLeader() throws Exception {
        open(tableConf(ChangelogImage.FULL), DATA1_SCHEMA_PK, new File(tempDir, "new-leader"));
        new KvRecoverHelper(
                        kv,
                        log,
                        newLogReader(),
                        0,
                        null,
                        null,
                        DATA1_TABLE_INFO_PK,
                        new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, SCHEMA_ID)),
                        false)
                .recover();
    }

    private KvLogReader newLogReader() {
        return new KvLogReader(
                log,
                null, // the whole log is local
                new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, SCHEMA_ID)),
                DATA1_TABLE_INFO_PK.getTableConfig(),
                Integer.MAX_VALUE,
                1,
                1);
    }

    /** Returns the pending deletes of the committed changes from {@code startOffset} on. */
    private List<String> rebuildPendingDeletes(long startOffset) throws Exception {
        try (PendingDeletesStore store =
                PendingDeletesStore.open(new File(tempDir, "rebuilt"), null, null)) {
            new PendingDeletesRebuilder(newLogReader(), DATA1_TABLE_INFO_PK)
                    .rebuild(
                            store,
                            startOffset,
                            log.getHighWatermark(),
                            new File(tempDir, "rebuild"));
            return stored(store);
        }
    }

    private static List<String> stored(PendingDeletesStore store) throws IOException {
        return DeletionVectorsTestUtils.stored(store, Arrays::toString);
    }

    private void put(KvRecord... changes) throws Exception {
        kv.putAsLeader(batches.ofRecords(changes), null);
    }

    private KvRecord upsert(int k, String value) {
        return records.ofRecord(key(k), new Object[] {k, value});
    }

    private KvRecord delete(int k) {
        return records.ofRecord(key(k), null);
    }

    /** Commits and flushes everything in the log, and returns the pending deletes. */
    private List<String> flushedPendingDeletes() throws IOException {
        long logEnd = log.localLogEndOffset();
        log.updateHighWatermark(logEnd);
        flushAndWait(kv, logEnd);
        return stored(kv.getDeletionVectorManager().pendingDeletesStore());
    }

    /** Writes large pending deletes from {@code offset} on, more than the memtables hold. */
    private static void fillMemtables(PendingDeletesStore store, long offset) {
        byte[] largeKey = new byte[128 * 1024];
        for (int i = 0; i < 1000; i++) {
            try {
                store.write(pendingDelete(offset + i, largeKey), true);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static List<PendingDeletes.PendingDelete> pendingDelete(long offset, byte[] key) {
        return Collections.singletonList(new PendingDeletes.PendingDelete(offset, 0, key));
    }

    private static Configuration tableConf(ChangelogImage image) {
        Configuration tableConf = new Configuration();
        tableConf.set(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true);
        tableConf.set(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, KvValueLayout.TAGGED.version());
        tableConf.set(ConfigOptions.TABLE_CHANGELOG_IMAGE, image);
        return tableConf;
    }

    private void open(Configuration tableConf, Schema schema) throws Exception {
        open(tableConf, schema, new File(tempDir, "kv"));
    }

    private void open(Configuration tableConf, Schema schema, File kvDir) throws Exception {
        open(
                tableConf,
                schema,
                kvDir,
                PhysicalTablePath.of(TablePath.of("db", "deletion_vectors")));
    }

    private void open(Configuration tableConf, Schema schema, File kvDir, PhysicalTablePath path)
            throws Exception {
        if (log == null) {
            File logDir = new File(tempDir, "log");
            log =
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
                            true);
        }
        TestingSchemaGetter schemaGetter =
                new TestingSchemaGetter(new SchemaInfo(schema, SCHEMA_ID));
        TableConfig tableConfig = new TableConfig(tableConf);
        kv =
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
                        createDeletionVectorManagerFactory(tableConfig, log, kvDir),
                        new AutoIncrementManager(
                                schemaGetter,
                                path.getTablePath(),
                                new TableConfig(new Configuration()),
                                new TestingSequenceGeneratorFactory()),
                        SystemClock.getInstance(),
                        tableConfig);
    }

    private static byte[] plainValue(Schema schema, int k, String value) {
        return ValueEncoder.encodeValue(
                SCHEMA_ID, compactedRow(schema.getRowType(), new Object[] {k, value}));
    }

    private static byte[] bytes(ByteArraySlice slice) {
        return slice == null ? null : slice.toByteArray();
    }

    /** Encodes a key as the table does. A small one takes one byte, so k1 is [1]. */
    private static byte[] key(int k) {
        return KEY_ENCODER.encodeKey(row(k, ""));
    }
}
