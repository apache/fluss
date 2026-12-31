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

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/** Checks the {@link DeletionVectorManager} against the history of random changes. */
class DeletionVectorManagerRandomizedTest extends DeletionVectorManagerTestBase {

    // every version written, by its offset
    private final TreeMap<Long, Version> versions = new TreeMap<>();
    // the version of each row, by data file
    private final Map<String, List<Version>> lakeRows = new HashMap<>();
    // by lake snapshot id
    private final Map<Long, Long> readableOffsets = new HashMap<>();
    private long lakeSnapshotId = -1;
    private long readableOffset;

    /**
     * Writes, commits and tiers random changes. After every task, the deletion vectors must leave
     * exactly the versions that are live at the offset they are applied up to.
     */
    @Test
    void testDeletionVectorsLeaveTheLiveVersions() throws Exception {
        Random random = new Random(42); // fixed seed for reproducible tests
        int droppedSnapshots = 0;
        for (int step = 0; step < 2000; step++) {
            String key = "k" + random.nextInt(50);
            if (liveVersions.containsKey(key) && random.nextInt(4) == 0) {
                delete(key);
            } else {
                upsert(key);
            }
            if (random.nextInt(5) == 0) {
                commit(highWatermark + random.nextInt((int) (logEndOffset - highWatermark) + 1));
            }
            if (random.nextInt(5) == 0) {
                runNextAndAssertCaughtUp();
                assertOnlyLiveVersionsAreVisible();
            }
            if (random.nextInt(100) == 0) {
                // a load can find several new snapshots
                for (int i = random.nextInt(3); i >= 0; i--) {
                    long tiered = highWatermark - readableOffset;
                    tier(readableOffset + random.nextInt((int) tiered + 1));
                }
                BucketDeletionVectors previous = read();
                loadLatestSnapshot();
                if (manager.appliedEndOffset() < previous.getLogEndOffset()) {
                    assertOnlyLiveVersionsAreVisible(
                            previous.getLakeSnapshotId(), previous.getLogEndOffset());
                }
                runNextAndAssertCaughtUp();
                assertOnlyLiveVersionsAreVisible();
            }
            if (random.nextInt(100) == 0) {
                checkpointScheduler.runNext();
                droppedSnapshots += lakeIndex.dropSnapshotsBeforeTheLatestCheckpoint();
            }
            if (random.nextInt(400) == 0) {
                changeLeader();
                loadLatestSnapshot();
                rebuildScheduler.runNext();
                // reads wait for the whole log of the new leader
                commit(logEndOffset);
                runAllTasks();
                assertOnlyLiveVersionsAreVisible();
            }
        }
        commit(logEndOffset);
        runNextAndAssertCaughtUp();
        assertOnlyLiveVersionsAreVisible();
        // the test covered both kinds of deletion vectors
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLakeDeletionVectors()).isNotEmpty();
        assertThat(deletionVectors.getLogDeletionVector().toArray()).isNotEmpty();
        assertThat(droppedSnapshots).isPositive();
    }

    @Override
    protected void upsert(String key) throws Exception {
        endLiveVersion(key);
        versions.put(logEndOffset, new Version(key, logEndOffset));
        super.upsert(key);
    }

    @Override
    protected void delete(String key) throws Exception {
        endLiveVersion(key);
        super.delete(key);
    }

    private void endLiveVersion(String key) {
        Long offset = liveVersions.get(key);
        if (offset != null) {
            versions.get(offset).supersededAt = logEndOffset;
        }
    }

    /** Tiers the changes before {@code offset} into a new data file, and registers the snapshot. */
    private void tier(long offset) {
        String dataFile = "file" + lakeRows.size();
        List<Version> newRows = new ArrayList<>();
        TreeMap<String, FilePos> positions = new TreeMap<>();
        for (Version version : versions.headMap(offset).values()) {
            if (version.isLiveAt(readableOffset) && !version.isLiveAt(offset)) {
                positions.put(version.key, null);
            } else if (version.offset >= readableOffset && version.isLiveAt(offset)) {
                positions.put(version.key, new FilePos(0, newRows.size()));
                newRows.add(version);
            }
        }
        // the lake deletes its superseded rows itself
        lakeRows.put(dataFile, newRows);
        readableOffset = offset;
        lakeSnapshotId = registerSnapshot(dataFile, readableOffset, positions);
        readableOffsets.put(lakeSnapshotId, readableOffset);
    }

    private void assertOnlyLiveVersionsAreVisible() {
        assertOnlyLiveVersionsAreVisible(lakeSnapshotId, manager.appliedEndOffset());
    }

    private void assertOnlyLiveVersionsAreVisible(long snapshotId, long endOffset) {
        BucketDeletionVectors deletionVectors = read();
        assertThat(deletionVectors.getLakeSnapshotId()).isEqualTo(snapshotId);
        assertThat(deletionVectors.getLogEndOffset()).isEqualTo(endOffset);
        long readableOffset = readableOffsets.getOrDefault(snapshotId, 0L);
        assertThat(deletionVectors.getLogStartOffset()).isEqualTo(readableOffset);
        TreeSet<Long> visible = new TreeSet<>();
        for (Map.Entry<String, List<Version>> file : lakeRows.entrySet()) {
            Roaring64NavigableMap deleted =
                    deletionVectors
                            .getLakeDeletionVectors()
                            .getOrDefault(file.getKey(), new Roaring64NavigableMap());
            for (int row = 0; row < file.getValue().size(); row++) {
                Version version = file.getValue().get(row);
                if (version.isLiveAt(readableOffset) && !deleted.contains(row)) {
                    visible.add(version.offset);
                }
            }
        }
        visible.addAll(versions.subMap(readableOffset, endOffset).keySet());
        for (long offset : deletionVectors.getLogDeletionVector().toArray()) {
            assertThat(visible.remove(offset)).isTrue();
        }

        TreeSet<Long> expected = new TreeSet<>();
        for (Version version : versions.headMap(endOffset).values()) {
            if (version.isLiveAt(endOffset)) {
                expected.add(version.offset);
            }
        }
        assertThat(visible).isEqualTo(expected);
    }

    /** A value of a key, by the log offset that wrote it. */
    private static final class Version {
        private final String key;
        private final long offset;
        private long supersededAt = Long.MAX_VALUE;

        private Version(String key, long offset) {
            this.key = key;
            this.offset = offset;
        }

        /**
         * Whether this is the key's value once the changes before {@code endOffset} are applied.
         */
        private boolean isLiveAt(long endOffset) {
            return offset < endOffset && supersededAt >= endOffset;
        }
    }
}
