/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.BoundedSegmentSequenceGenerator;
import org.apache.fluss.server.kv.autoinc.TestingSequenceIDCounter;
import org.apache.fluss.server.kv.rocksdb.RocksDBKvBuilder;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.snapshot.TabletState;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.zk.CuratorFrameworkWithUnhandledErrorListener;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.fluss.shaded.curator5.org.apache.curator.retry.RetryOneTime;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.types.Tuple2;

import io.github.fluss_contrib.rocksdb.Checkpoint;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecords;
import static org.apache.fluss.testutils.DataTestUtils.getKeyValuePairs;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises foreground operations while a scheduled flush owns the flushed storage view. */
class KvTabletLockConcurrencyTest {
    private final ExecutorService operations = Executors.newFixedThreadPool(2);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final BlockingQueue<Long> completed = new LinkedBlockingQueue<>();
    private final AtomicReference<Throwable> fatal = new AtomicReference<>();
    private final RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    private final TestingSequenceIDCounter idCounter =
            new TestingSequenceIDCounter(new AtomicLong());
    private LogTablet log;
    private final FlussScheduler logScheduler = new FlussScheduler(1);
    private KvTablet tablet;

    @TempDir Path root;
    private final Configuration conf = new Configuration();
    private final PhysicalTablePath path = PhysicalTablePath.of(TablePath.of("testDb", "t1"));
    private TestingSchemaGetter schema;
    private KvFlushScheduler scheduler;

    private void createTablet(Schema tableSchema) throws Exception {
        createTablet(
                tableSchema,
                new KvFlushScheduler(conf) {
                    @Override
                    public void retryLater(KvTablet ignored, long delayMs) {}
                });
    }

    private void createTablet(Schema tableSchema, KvFlushScheduler flushScheduler)
            throws Exception {
        schema = new TestingSchemaGetter(new SchemaInfo(tableSchema, DEFAULT_SCHEMA_ID));
        scheduler = flushScheduler;
        Path logRoot = root.resolve("log");
        log =
                LogTablet.create(
                        logRoot.toFile(),
                        path,
                        Files.createDirectories(logRoot.resolve("testDb/t1-1/log-0")).toFile(),
                        conf,
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        logScheduler,
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);
        tablet = openTablet(root.resolve("kv"));
        tablet.setFlushCompleteListener(() -> completed.add(tablet.getFlushedLogOffset()));
    }

    private KvTablet openTablet(Path directory) throws Exception {
        TableConfig tableConf = new TableConfig(conf);
        return KvTablet.create(
                path,
                log.getTableBucket(),
                log,
                directory.toFile(),
                conf,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                allocator,
                new TestingMemorySegmentPool(10 * 1024),
                KvFormat.COMPACTED,
                RowMerger.create(tableConf, KvFormat.COMPACTED, schema),
                DEFAULT_COMPRESSION,
                schema,
                tableConf.getChangelogImage(),
                KvManager.getDefaultRateLimiter(),
                null,
                scheduler,
                null,
                new AutoIncrementManager(
                        schema,
                        path.getTablePath(),
                        tableConf,
                        (tablePath, column, cacheSize) ->
                                new BoundedSegmentSequenceGenerator(
                                        tablePath,
                                        column.getColumnId(),
                                        column.getName(),
                                        idCounter,
                                        cacheSize,
                                        Integer.MAX_VALUE)),
                SystemClock.getInstance(),
                tableConf);
    }

    private void pauseFlush() throws Exception {
        createTablet(DATA1_SCHEMA_PK);
        tablet.putAsLeader(genKvRecordBatch(new Object[] {1, "before"}), null);
        pauseNextFlush(() -> {});
    }

    private void pauseNextFlush(Runnable onNativeWrite) throws Exception {
        CountDownLatch paused = new CountDownLatch(1);
        AtomicBoolean pausedOnce = new AtomicBoolean();
        tablet.setBeforeNativeWrite(
                () -> {
                    onNativeWrite.run();
                    if (pausedOnce.compareAndSet(false, true)) {
                        paused.countDown();
                        awaitResume();
                    }
                });
        tablet.requestFlush(tablet.localLogEndOffset(), fatal::set);
        assertThat(paused.await(10, SECONDS)).isTrue();
    }

    private void runAsync(ThrowingRunnable<Exception> action) throws Exception {
        callAsync(
                () -> {
                    action.run();
                    return null;
                });
    }

    private <T> T callAsync(Callable<T> action) throws Exception {
        return operations.submit(action).get(10, SECONDS);
    }

    private void awaitResume() {
        try {
            assertThat(resume.await(30, SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @AfterEach
    void releaseFlush() throws Exception {
        resume.countDown();
        operations.shutdownNow();
        try {
            assertThat(operations.awaitTermination(10, SECONDS)).isTrue();
        } finally {
            IOUtils.closeAll(
                    tablet == null ? null : tablet::close,
                    scheduler,
                    log == null ? null : log::close,
                    logScheduler::shutdown,
                    allocator);
        }
        assertThat(fatal.get()).isNull();
    }

    @Test
    void testBufferedLookupDuringNativeWrite() throws Exception {
        pauseFlush();
        runAsync(() -> assertBuffered(1, "before"));
    }

    @Test
    void testBackpressureDuringNativeWrite() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        pauseFlush();
        runAsync(this::assertBackpressure);
        assertThat(tablet.localLogEndOffset()).isEqualTo(1);
    }

    @Test
    void testBackpressureReleasesPreWriteLockBeforeSynchronousFlush() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        createTablet(
                DATA1_SCHEMA_PK,
                new KvFlushScheduler() {
                    @Override
                    public void enqueue(KvTablet queued) {
                        queued.runScheduledFlush();
                    }
                });
        tablet.putAsLeader(genKvRecordBatch(new Object[] {1, "before"}), null);
        log.updateHighWatermark(1);
        CountDownLatch paused = new CountDownLatch(1);
        tablet.setBeforeNativeWrite(
                () -> {
                    paused.countDown();
                    awaitResume();
                });
        Future<?> rejected = operations.submit(this::assertBackpressure);
        try {
            assertThat(paused.await(10, SECONDS)).isTrue();
            runAsync(() -> assertBuffered(1, "before"));
        } finally {
            resume.countDown();
        }
        rejected.get(10, SECONDS);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
    }

    private void assertBackpressure() {
        assertThatThrownBy(
                        () ->
                                tablet.putAsLeader(
                                        genKvRecordBatch(
                                                new Object[] {2, new String(new char[64 * 1024])}),
                                        null))
                .isInstanceOf(StorageBackpressureException.class);
    }

    @Test
    void testSameKeyUpdateSurvivesFlushCompletion() throws Exception {
        pauseFlush();
        callAsync(() -> tablet.putAsLeader(genKvRecordBatch(new Object[] {1, "after"}), null));
        resume.countDown();
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
        assertFlushed(1, "before");
        assertBuffered(1, "after");
        long target = tablet.localLogEndOffset();
        tablet.requestFlush(target, fatal::set);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(target);
        assertFlushed(1, "after");
        assertThat(tablet.getRowCount()).isEqualTo(1);
    }

    @Test
    void testRequestDuringWriteRequeuesNextTarget() throws Exception {
        pauseFlush();
        callAsync(() -> tablet.putAsLeader(genKvRecordBatch(new Object[] {2, "next"}), null));
        runAsync(() -> tablet.requestFlush(2, fatal::set));
        assertThat(tablet.getFlushedLogOffset()).isZero();
        resume.countDown();
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(2L);
        assertThat(tablet.getFlushState()).isEqualTo(KvTablet.FlushState.IDLE);
        assertFlushed(2, "next");
    }

    @Test
    void testGuardedSnapshotAndScanWaitForStorageAndOffset() throws Exception {
        pauseFlush();
        Tuple2<byte[], byte[]> before = pair(1, "before");
        CompletableFuture<Thread> snapshotThread = new CompletableFuture<>();
        CompletableFuture<Thread> scanThread = new CompletableFuture<>();
        Future<?> snapshot =
                operations.submit(
                        () -> {
                            snapshotThread.complete(Thread.currentThread());
                            tablet.getGuardedExecutor()
                                    .execute(
                                            () -> {
                                                TabletState state = tablet.getTabletState();
                                                assertThat(state.getFlushedLogOffset())
                                                        .isEqualTo(1);
                                                assertThat(state.getRowCount()).isEqualTo(1L);
                                                try {
                                                    assertThat(tablet.getRocksDBKv().get(before.f0))
                                                            .isNotNull();
                                                } catch (IOException e) {
                                                    throw new AssertionError(e);
                                                }
                                            });
                        });
        Future<?> scan =
                operations.submit(
                        () -> {
                            scanThread.complete(Thread.currentThread());
                            OpenScanResult result = tablet.openScan("paused-flush", -1L, 0L);
                            try (ScannerContext context = result.getContext()) {
                                assertThat(result.getLogOffset()).isEqualTo(1);
                                assertThat(context).isNotNull();
                                assertThat(context.isValid()).isTrue();
                                assertThat(context.currentValue()).isNotNull();
                            }
                            return null;
                        });
        Thread reader = snapshotThread.get(10, SECONDS);
        Thread scanner = scanThread.get(10, SECONDS);
        waitUntil(
                () -> {
                    Object blocker = LockSupport.getBlocker(reader);
                    return blocker != null
                            && blocker == LockSupport.getBlocker(scanner)
                            && !snapshot.isDone()
                            && !scan.isDone();
                },
                Duration.ofSeconds(10),
                "Readers did not wait for flush");
        assertThat(snapshot.isDone()).isFalse();
        assertThat(scan.isDone()).isFalse();
        resume.countDown();
        snapshot.get(10, SECONDS);
        scan.get(10, SECONDS);
    }

    @Test
    void testCloseDrainsSuccessfulNativeWrite() throws Exception {
        pauseFlush();
        Future<?> closing =
                operations.submit(
                        () -> {
                            tablet.close();
                            return null;
                        });
        waitUntil(
                () -> tablet.getFlushState() == KvTablet.FlushState.IDLE,
                Duration.ofSeconds(10),
                "Close did not stop admission");
        assertThat(closing.isDone()).isFalse();
        assertThatThrownBy(
                        () -> tablet.putAsLeader(genKvRecordBatch(new Object[] {2, "late"}), null))
                .isExactlyInstanceOf(FlussRuntimeException.class)
                .hasMessage("The KV tablet for " + tablet.getTableBucket() + " is already closed.");
        resume.countDown();
        closing.get(10, SECONDS);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
        assertThat(tablet.getKvPreWriteBuffer().pendingFlushBytes()).isZero();
        assertThatThrownBy(() -> tablet.getGuardedExecutor().execute(tablet::getTabletState))
                .isExactlyInstanceOf(FlussRuntimeException.class)
                .hasMessage("The KV tablet for " + tablet.getTableBucket() + " is already closed.");
        assertThatThrownBy(() -> tablet.multiGet(Collections.singletonList(pair(1, "before").f0)))
                .isInstanceOf(IOException.class)
                .hasMessage("KV tablet is closing: " + tablet.getTableBucket());
    }

    @Test
    void testDuplicateWriteTruncateDuringPausedFlush() throws Exception {
        createTablet(DATA1_SCHEMA_PK);
        KvRecordBatchFactory batches = KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);
        tablet.putAsLeader(
                batches.ofRecords(genKvRecords(new Object[] {1, "before"}), 1L, 0), null);
        pauseNextFlush(() -> {});
        LogAppendInfo duplicate =
                callAsync(
                        () ->
                                tablet.putAsLeader(
                                        batches.ofRecords(
                                                genKvRecords(new Object[] {1, "dup"}), 1L, 0),
                                        null));
        assertThat(duplicate.duplicated()).isTrue();
        assertThat(tablet.localLogEndOffset()).isEqualTo(1);
        assertBuffered(1, "before");
        resume.countDown();
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
        assertFlushed(1, "before");
        assertThat(tablet.getRowCount()).isEqualTo(1);
        assertThat(tablet.getKvPreWriteBuffer().pendingFlushBytes()).isZero();
    }

    @Test
    void testPartialBackpressureRejectionWithConcurrentSameKeyWrite() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BATCH_SIZE, new MemorySize(1));
        createTablet(DATA1_SCHEMA_PK);
        tablet.putAsLeader(genKvRecordBatch(new Object[] {1, "v1"}), null);
        long firstEnd = tablet.localLogEndOffset();
        tablet.putAsLeader(genKvRecordBatch(new Object[] {2, "v2"}), null);
        AtomicInteger writes = new AtomicInteger();
        pauseNextFlush(
                () -> {
                    if (writes.incrementAndGet() == 2) {
                        throw new StorageBackpressureException("injected");
                    }
                });
        callAsync(
                () ->
                        tablet.putAsLeader(
                                genKvRecordBatch(new Object[] {1, "v3"}, new Object[] {2, "v4"}),
                                null));
        resume.countDown();
        assertThat(completed.poll(10, SECONDS)).isEqualTo(firstEnd);
        assertThat(tablet.getFlushState()).isEqualTo(KvTablet.FlushState.STORAGE_BLOCKED);
        assertFlushed(1, "v1");
        assertThat(tablet.getRocksDBKv().get(pair(2, "v2").f0)).isNull();
        assertBuffered(1, "v3");
        assertBuffered(2, "v4");
        tablet.setBeforeNativeWrite(null);
        long target = tablet.localLogEndOffset();
        tablet.requestFlush(target, fatal::set);
        tablet.requestFlushRetry();
        assertThat(completed.poll(10, SECONDS)).isEqualTo(target);
        assertFlushed(1, "v3");
        assertFlushed(2, "v4");
        assertThat(tablet.getRowCount()).isEqualTo(2);
        assertThat(tablet.getKvPreWriteBuffer().pendingFlushBytes()).isZero();
    }

    @Test
    void testConcurrentPutDuringGuardedSnapshotAndAutoIncRecovery() throws Exception {
        Schema autoSchema =
                Schema.newBuilder()
                        .column("key", DataTypes.INT())
                        .column("uid", DataTypes.INT())
                        .primaryKey("key")
                        .enableAutoIncrement("uid")
                        .build();
        conf.set(ConfigOptions.TABLE_AUTO_INCREMENT_CACHE_SIZE, 2L);
        createTablet(autoSchema);
        RowType input = autoSchema.getRowType().project(Collections.singletonList("key"));
        putAutoInc(input, 1);
        tablet.requestFlush(1, fatal::set);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(1L);
        log.updateHighWatermark(1);

        Path restored = Files.createDirectory(root.resolve("restored"));
        Path checkpointPath = RocksDBKvBuilder.getInstanceRocksDBPath(restored.toFile()).toPath();
        CompletableFuture<TabletState> captured = new CompletableFuture<>();
        Future<?> snapshot =
                operations.submit(
                        () ->
                                tablet.getGuardedExecutor()
                                        .execute(
                                                () -> {
                                                    captured.complete(tablet.getTabletState());
                                                    awaitResume();
                                                    try (Checkpoint checkpoint =
                                                            Checkpoint.create(
                                                                    tablet.getRocksDBKv()
                                                                            .getDb())) {
                                                        checkpoint.createCheckpoint(
                                                                checkpointPath.toString());
                                                    } catch (RocksDBException failure) {
                                                        throw new AssertionError(failure);
                                                    }
                                                }));
        TabletState state = captured.get(10, SECONDS);
        assertThat(state.getFlushedLogOffset()).isEqualTo(1);
        assertThat(state.getRowCount()).isEqualTo(1L);
        runAsync(
                () -> {
                    for (int key = 2; key <= 4; key++) {
                        putAutoInc(input, key);
                    }
                });
        assertThat(idCounter.getCurrent()).isEqualTo(4);
        resume.countDown();
        snapshot.get(10, SECONDS);

        long target = tablet.localLogEndOffset();
        tablet.requestFlush(target, fatal::set);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(target);
        log.updateHighWatermark(target);
        recoverFromSnapshot(restored, autoSchema, state);
        assertThat(tablet.getFlushedLogOffset()).isEqualTo(target);
        assertThat(tablet.getRowCount()).isEqualTo(4);
        for (int key = 1; key <= 4; key++) {
            assertAutoIncRow(autoSchema, key);
        }
        putAutoInc(input, 5);
        tablet.setFlushCompleteListener(() -> completed.add(tablet.getFlushedLogOffset()));
        tablet.requestFlush(tablet.localLogEndOffset(), fatal::set);
        assertThat(completed.poll(10, SECONDS)).isEqualTo(5L);
        assertAutoIncRow(autoSchema, 5);
        assertThat(tablet.getRowCount()).isEqualTo(5);
    }

    private void recoverFromSnapshot(Path restored, Schema autoSchema, TabletState state)
            throws Exception {
        tablet.close();
        tablet = openTablet(restored);
        assertThat(tablet.limitScan(10)).hasSize(1);
        assertAutoIncRow(autoSchema, 1);
        try (ZooKeeperClient metadata = recoveryMetadata(autoSchema)) {
            new KvRecoverHelper(
                            tablet,
                            log,
                            state.getFlushedLogOffset(),
                            state.getRowCount(),
                            state.getAutoIncIDRanges().get(0),
                            new KvRecoverHelper.KvRecoverContext(
                                    path.getTablePath(), metadata, Integer.MAX_VALUE),
                            new TableConfig(conf),
                            schema,
                            null,
                            false)
                    .recover();
        }
    }

    private void putAutoInc(RowType input, int key) throws Exception {
        tablet.putAsLeader(
                genKvRecordBatch(DEFAULT_SCHEMA_ID, input, new Object[] {key}), new int[] {0});
    }

    private void assertAutoIncRow(Schema autoSchema, int key) throws Exception {
        Tuple2<byte[], byte[]> expected =
                getKeyValuePairs(genKvRecords(autoSchema.getRowType(), new Object[] {key, key}))
                        .get(0);
        assertThat(tablet.multiGet(Collections.singletonList(expected.f0)).get(0).toByteArray())
                .containsExactly(expected.f1);
    }

    private ZooKeeperClient recoveryMetadata(Schema autoSchema) {
        String remoteDir = root.toUri().toString();
        // Intentionally unstarted Curator client; only satisfies ZooKeeperClient's non-null check
        // since all metadata methods used during local recovery are overridden below.
        return new ZooKeeperClient(
                new CuratorFrameworkWithUnhandledErrorListener(
                        CuratorFrameworkFactory.newClient("localhost:2181", new RetryOneTime(0)),
                        (message, error) -> {}),
                new Configuration().set(ConfigOptions.REMOTE_DATA_DIR, remoteDir)) {
            @Override
            public int getCurrentSchemaId(TablePath tablePath) {
                return DEFAULT_SCHEMA_ID;
            }

            @Override
            public Optional<SchemaInfo> getSchemaById(TablePath tablePath, int schemaId) {
                return Optional.of(schema.getLatestSchemaInfo());
            }

            @Override
            public Optional<TableRegistration> getTable(TablePath tablePath) {
                return Optional.of(
                        TableRegistration.newTable(
                                1L,
                                remoteDir,
                                TableDescriptor.builder()
                                        .schema(autoSchema)
                                        .distributedBy(1)
                                        .build()));
            }
        };
    }

    private void assertBuffered(int key, String value) throws Exception {
        Tuple2<byte[], byte[]> expected = pair(key, value);
        assertThat(
                        tablet.multiGetFromBufferOrKv(Collections.singletonList(expected.f0))
                                .get(0)
                                .toByteArray())
                .containsExactly(expected.f1);
    }

    private void assertFlushed(int key, String value) throws Exception {
        Tuple2<byte[], byte[]> expected = pair(key, value);
        assertThat(tablet.multiGet(Collections.singletonList(expected.f0)).get(0).toByteArray())
                .containsExactly(expected.f1);
    }

    private static Tuple2<byte[], byte[]> pair(int key, String value) throws Exception {
        return getKeyValuePairs(genKvRecords(new Object[] {key, value})).get(0);
    }
}
