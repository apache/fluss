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

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.concurrent.ScheduledFuture;

import static org.apache.fluss.server.kv.deletionvectors.DeletionVectorsTestUtils.deserialize;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeGetDeletionVectorsResponse;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Base for tests of the {@link DeletionVectorManager}. They write and commit the changes of one
 * bucket, register its lake snapshots, and run the background tasks one by one.
 */
abstract class DeletionVectorManagerTestBase {

    private static final TableBucket BUCKET = new TableBucket(1, 0);
    private static final byte[] VALUE = new byte[] {1};

    protected final ManualScheduler scheduler = new ManualScheduler();
    protected final ManualScheduler loadScheduler = new ManualScheduler();
    protected final ManualScheduler rebuildScheduler = new ManualScheduler();
    protected final ManualScheduler checkpointScheduler = new ManualScheduler();
    // the offset of each key's live version
    protected final Map<String, Long> liveVersions = new HashMap<>();
    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);

    protected @TempDir File tempDir;
    protected TestingLocalBucketDeltas bucketDeltas;
    protected DeletionVectorManager manager;
    protected long logEndOffset;
    protected long highWatermark;
    // runs once, after the next load read the registered snapshots
    protected Runnable duringNextLoad = () -> {};
    // runs once, after the next rebuild read a change
    protected Runnable duringNextRebuild = () -> {};
    private TestingKvLog log;

    @BeforeEach
    void beforeEach() throws Exception {
        bucketDeltas = new TestingLocalBucketDeltas(BUCKET, tempDir);
        log = new TestingKvLog(new File(tempDir, "log"));
        manager = openManager();
    }

    @AfterEach
    void afterEach() {
        manager.close();
        log.close();
    }

    private DeletionVectorManager openManager() throws IOException {
        return DeletionVectorManager.open(
                BUCKET,
                new File(tempDir, "kv"),
                null,
                null,
                () -> highWatermark,
                new DeletionVectorScheduler(
                        scheduler, loadScheduler, rebuildScheduler, checkpointScheduler),
                new PositionIndexLoader(
                        BUCKET, bucketDeltas.store(), this::readRegisteredSnapshots),
                new PendingDeletesRebuilder(
                        log.newReader(this::runDuringNextRebuild), TestingKvLog.TABLE_INFO));
    }

    /** Opens the bucket on a new leader, which has the log but no pending deletes. */
    protected void changeLeader() throws IOException {
        manager.close();
        runAllTasks();
        manager = openManager();
        manager.setReadBarrierOffset(logEndOffset);
        manager.markNeedsRebuild(highWatermark);
    }

    private void runDuringNextRebuild() {
        Runnable callback = duringNextRebuild;
        duringNextRebuild = () -> {};
        callback.run();
    }

    private Optional<LakeTable> readRegisteredSnapshots() {
        Optional<LakeTable> lakeTable = bucketDeltas.lakeTable();
        Runnable callback = duringNextLoad;
        duringNextLoad = () -> {};
        callback.run();
        return lakeTable;
    }

    protected void upsert(String key) throws Exception {
        Long previous = liveVersions.put(key, logEndOffset);
        if (previous == null) {
            log.append(ChangeType.INSERT, key);
            buffer.insert(bufferKey(key), VALUE, logEndOffset++);
        } else {
            log.append(ChangeType.UPDATE_AFTER, key);
            buffer.update(bufferKey(key), VALUE, logEndOffset++, previous);
        }
    }

    protected void delete(String key) throws Exception {
        log.append(ChangeType.DELETE, key);
        buffer.delete(bufferKey(key), logEndOffset++, liveVersions.remove(key));
    }

    /** Flushes the changes before {@code offset}, then moves the high watermark there. */
    protected void commit(long offset) throws Exception {
        KvPreWriteBuffer.PreparedFlush flush = buffer.prepareFlush(offset);
        manager.writePendingDeletes(flush.entries());
        buffer.completeFlush(flush);
        highWatermark = offset;
        log.updateHighWatermark(offset);
        manager.requestApplyCommittedDeletes();
    }

    protected void runNextAndAssertCaughtUp() {
        scheduler.runNext();
        assertThat(manager.appliedEndOffset()).isEqualTo(highWatermark);
    }

    /** Runs the apply tasks until none is left. A failed one would be retried forever. */
    protected void runAllTasks() {
        while (!scheduler.delays.isEmpty()) {
            assertThat(scheduler.delays).containsExactly(0L);
            scheduler.runNext();
        }
    }

    /**
     * Registers a lake snapshot with one new data file, and returns its id.
     *
     * @param rows the positions of the keys in the new file, or null for deleted keys
     */
    protected long registerSnapshot(
            String dataFile, long readableOffset, SortedMap<String, FilePos> rows) {
        try {
            return bucketDeltas
                    .register(
                            rows,
                            Collections.singletonList(dataFile),
                            Collections.emptyList(),
                            readableOffset)
                    .getSnapshotId();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    protected void loadLatestSnapshot() {
        manager.requestLoadLatestSnapshot();
        loadScheduler.runNext();
    }

    protected GetDeletionVectorsResponse read() throws IOException {
        return makeGetDeletionVectorsResponse(manager.getDeletionVectors(null));
    }

    protected long[] logDeletionVector() throws IOException {
        GetDeletionVectorsResponse response = read();
        return response.hasLogDvBitmap()
                ? deserialize(response.getLogDvBitmap()).toArray()
                : new long[0];
    }

    protected Map<String, Roaring64Bitmap> lakeDeletionVectors() throws IOException {
        Map<String, Roaring64Bitmap> lakeDeletionVectors = new HashMap<>();
        for (PbLakeDvEntry entry : read().getLakeDvEntriesList()) {
            lakeDeletionVectors.put(
                    entry.getFilePath(), deserialize(entry.getDeletedPositionsBitmap()));
        }
        return lakeDeletionVectors;
    }

    private static KvPreWriteBuffer.Key bufferKey(String key) {
        return KvPreWriteBuffer.Key.of(key.getBytes(StandardCharsets.UTF_8));
    }

    /** Keeps the scheduled tasks until the test runs them. */
    protected static final class ManualScheduler implements Scheduler {
        private final List<Runnable> tasks = new ArrayList<>();
        protected final List<Long> delays = new ArrayList<>();

        /** Runs the oldest task, if there is one. */
        protected void runNext() {
            if (!tasks.isEmpty()) {
                delays.remove(0);
                tasks.remove(0).run();
            }
        }

        @Override
        public ScheduledFuture<?> schedule(
                String name, Runnable task, long delayMs, long periodMs) {
            tasks.add(task);
            delays.add(delayMs);
            return null;
        }

        @Override
        public void startup() {}

        @Override
        public void shutdown() {}
    }
}
