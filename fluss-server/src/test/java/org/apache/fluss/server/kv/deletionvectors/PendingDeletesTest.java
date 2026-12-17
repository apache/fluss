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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PendingDeletes} and their {@link PendingDeletesStore}. */
class PendingDeletesTest {

    private static final long READABLE_OFFSET = 10;

    private @TempDir File tempDir;
    private PendingDeletesStore store;

    @BeforeEach
    void beforeEach() throws Exception {
        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
    }

    @AfterEach
    void afterEach() {
        store.close();
    }

    /**
     * Applying a change below the high watermark stores an update or delete with the version it
     * supersedes. A superseded version at or after the readable offset is dead in the log; an
     * earlier one names the key's lake row. Changes before the readable offset, inserts, and
     * changes already applied store nothing.
     */
    @Test
    void testApplyStoresUpdatesAndDeletesBelowTheHighWatermark() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        pendingDeletes.enqueue(
                Arrays.asList(
                        // in the lake snapshot
                        change("a", 8, 3),
                        // inserts supersede nothing
                        insert("b", 10),
                        // an update and a delete of versions in the log
                        change("b", 12, 10),
                        change("b", 13, 12),
                        // of versions in the lake, or unknown
                        change("c", 14, 4),
                        change("d", 15, -1),
                        // above the high watermark
                        change("c", 20, 14)));
        List<ByteBuffer> lakeKeys = new ArrayList<>();
        pendingDeletes.applyUpTo(16, READABLE_OFFSET, lakeKeys);

        assertThat(stored(0))
                .containsExactly(
                        "b@12 supersedes 10",
                        "b@13 supersedes 12",
                        "c@14 supersedes 4",
                        "d@15 supersedes unknown");
        assertThat(pendingDeletes.deadVersions()).containsExactly(10L, 12L);
        assertThat(lakeKeys).containsExactly(ByteBuffer.wrap(key("c")), ByteBuffer.wrap(key("d")));
    }

    /** A change delivered again, below the high watermark already applied, is applied once. */
    @Test
    void testChangeDeliveredAgainIsAppliedOnce() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        pendingDeletes.enqueue(Collections.singletonList(change("b", 12, 10)));
        pendingDeletes.applyUpTo(13, READABLE_OFFSET, null);

        pendingDeletes.enqueue(Arrays.asList(change("b", 12, 10), change("e", 21, 15)));
        List<ByteBuffer> lakeKeys = new ArrayList<>();
        pendingDeletes.applyUpTo(22, READABLE_OFFSET, lakeKeys);
        assertThat(stored(0)).containsExactly("b@12 supersedes 10", "e@21 supersedes 15");
        assertThat(pendingDeletes.deadVersions()).containsExactly(10L, 15L);
        assertThat(lakeKeys).isEmpty();
    }

    /** Changes beyond one write batch are all stored. */
    @Test
    void testApplyStoresChangesBeyondOneWriteBatch() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        int changes = PendingDeletes.WRITE_BATCH + 100;
        List<KeyChange> handedOver = new ArrayList<>();
        for (int i = 0; i < changes; i++) {
            handedOver.add(change(String.format("k%05d", i), i, i - 1));
        }
        pendingDeletes.enqueue(handedOver);
        pendingDeletes.applyUpTo(changes, 0, null);

        assertThat(stored(0)).hasSize(changes);
        assertThat(pendingDeletes.deadVersions()).hasSize(changes - 1);
    }

    /**
     * A newer lake snapshot holds the changes and versions before its readable offset, so they are
     * removed. A kept change may still supersede a version the snapshot holds.
     */
    @Test
    void testRetainFromRemovesTheChangesAndDeadVersionsBelowIt() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        pendingDeletes.enqueue(
                Arrays.asList(
                        change("a", 11, 10),
                        change("a", 13, 11),
                        change("b", 15, 12),
                        change("a", 16, 13)));
        pendingDeletes.applyUpTo(17, READABLE_OFFSET, null);

        pendingDeletes.retainFrom(13);
        assertThat(stored(0))
                .containsExactly("a@13 supersedes 11", "b@15 supersedes 12", "a@16 supersedes 13");
        assertThat(pendingDeletes.deadVersions()).containsExactly(13L);

        // nothing below the dead versions: they stay
        pendingDeletes.retainFrom(12);
        assertThat(pendingDeletes.deadVersions()).containsExactly(13L);
    }

    /** A drop empties the list, in the store and on the heap, and the list can be built again. */
    @Test
    void testDropEmptiesTheList() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        List<KeyChange> changes = Arrays.asList(change("a", 12, 10), change("b", 13, 11));
        pendingDeletes.enqueue(changes);
        pendingDeletes.applyUpTo(14, READABLE_OFFSET, null);
        pendingDeletes.enqueue(Collections.singletonList(change("a", 20, 12)));

        pendingDeletes.drop();
        assertThat(stored(0)).isEmpty();
        assertThat(pendingDeletes.deadVersions()).isEmpty();
        // the waiting change is gone too
        pendingDeletes.applyUpTo(21, READABLE_OFFSET, null);
        assertThat(stored(0)).isEmpty();

        // rebuilt from the log, the same changes apply again
        pendingDeletes.enqueue(changes);
        pendingDeletes.applyUpTo(14, READABLE_OFFSET, null);
        assertThat(stored(0)).containsExactly("a@12 supersedes 10", "b@13 supersedes 11");
        assertThat(pendingDeletes.deadVersions()).containsExactly(10L, 11L);
    }

    /**
     * A close waits for an open cursor instead of freeing the RocksDB under it, and calls after the
     * close fail instead of reaching the closed RocksDB.
     */
    @Test
    void testCloseWaitsForAnOpenCursorAndRejectsLaterCalls() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        pendingDeletes.enqueue(Collections.singletonList(change("a", 12, 10)));
        pendingDeletes.applyUpTo(13, READABLE_OFFSET, null);
        PendingDeletesStore.Cursor cursor = store.cursor(0, Long.MAX_VALUE);
        Thread closer = new Thread(store::close);
        closer.start();
        waitUntil(
                () -> closer.getState() == Thread.State.WAITING,
                Duration.ofMinutes(1),
                "The close did not wait for the open cursor.");

        // the cursor still reads while the close waits
        List<Long> read = new ArrayList<>();
        assertThat(cursor.next(10, (offset, superseded, key) -> read.add(offset))).isTrue();
        assertThat(read).containsExactly(12L);
        cursor.close();
        closer.join();

        assertThatThrownBy(
                        () ->
                                store.write(
                                        Collections.singletonList(
                                                new PendingDeletes.Pending(30, 12, key("a")))))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.deleteBelow(20)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.cursor(0, 20)).isInstanceOf(IOException.class);
    }

    /** The store opens empty: the log has every change. */
    @Test
    void testStoreOpensEmpty() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        pendingDeletes.enqueue(Arrays.asList(change("a", 12, 10), change("b", 13, 11)));
        pendingDeletes.applyUpTo(14, READABLE_OFFSET, null);
        assertThat(stored(13)).containsExactly("b@13 supersedes 11");
        store.close();

        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        assertThat(stored(0)).isEmpty();
    }

    /**
     * Returns the stored changes from {@code fromOffset} on, as {@link
     * DeletionVectorsTestUtils#describe(String, long, long)} describes them.
     */
    private List<String> stored(long fromOffset) throws IOException {
        List<String> stored = new ArrayList<>();
        try (PendingDeletesStore.Cursor cursor = store.cursor(fromOffset, Long.MAX_VALUE)) {
            while (cursor.next(
                    3,
                    (offset, superseded, key) ->
                            stored.add(
                                    DeletionVectorsTestUtils.describe(
                                            new String(key, StandardCharsets.UTF_8),
                                            offset,
                                            superseded)))) {
                // reads them all, three at a time
            }
        }
        return stored;
    }

    /** An update or delete of {@code key} at {@code offset} that supersedes {@code superseded}. */
    private static KeyChange change(String key, long offset, long superseded) {
        return new KeyChange(key(key), offset, false, superseded);
    }

    private static KeyChange insert(String key, long offset) {
        return new KeyChange(key(key), offset, true, -1);
    }

    private static byte[] key(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }
}
