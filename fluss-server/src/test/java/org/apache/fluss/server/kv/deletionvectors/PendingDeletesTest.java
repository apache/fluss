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

import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;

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
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PendingDeletes} and their {@link PendingDeletesStore}. */
class PendingDeletesTest {

    private static final long READABLE_OFFSET = 10;

    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);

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
     * A flush writes its updates and deletes with the versions they supersede. Inserts supersede
     * nothing, and an entry whose superseded version is not tracked, such as one replayed by
     * recovery, is left out.
     */
    @Test
    void testWriteStoresTheUpdatesAndDeletesOfAFlush() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.insert(key("b"), value("b"), 10);
        buffer.update(key("b"), value("b"), 12, 10);
        buffer.delete(key("b"), 13, 12);
        buffer.update(key("c"), value("c"), 14, 4);
        buffer.update(key("d"), value("d"), 15, NO_SUPERSEDED_VERSION);
        pendingDeletes.write(flush(16));

        assertThat(stored())
                .containsExactly("b@12 supersedes 10", "b@13 supersedes 12", "c@14 supersedes 4");
    }

    /**
     * Applying the pending deletes below the high watermark puts a superseded version at or after
     * the readable offset into the log deletion vector, and the key of an earlier one, in the lake,
     * into the keys to delete from the lake. Pending deletes before the readable offset are in the
     * lake snapshot already.
     */
    @Test
    void testApplySplitsTheSupersededVersionsBetweenLogAndLake() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        // in the lake snapshot
        buffer.update(key("a"), value("a"), 8, 3);
        // an update and a delete of versions in the log
        buffer.update(key("b"), value("b"), 12, 10);
        buffer.delete(key("b"), 13, 12);
        // of a version in the lake
        buffer.update(key("c"), value("c"), 14, 4);
        // above the high watermark
        buffer.update(key("c"), value("c"), 20, 14);
        pendingDeletes.write(flush(21));

        List<ByteBuffer> keysToDeleteFromLake = new ArrayList<>();
        pendingDeletes.applyUpTo(16, READABLE_OFFSET, keysToDeleteFromLake);
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(10L, 12L);
        assertThat(keysToDeleteFromLake).containsExactly(ByteBuffer.wrap(key("c").get()));

        keysToDeleteFromLake.clear();
        pendingDeletes.applyUpTo(21, READABLE_OFFSET, keysToDeleteFromLake);
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(10L, 12L, 14L);
        assertThat(keysToDeleteFromLake).isEmpty();
    }

    /** A flush written again, as a retried flush does, is stored and applied once. */
    @Test
    void testFlushWrittenAgainIsAppliedOnce() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.update(key("b"), value("b"), 12, 10);
        buffer.update(key("e"), value("e"), 21, 15);
        List<KvEntry> flushed = flush(22);
        pendingDeletes.write(flushed);
        pendingDeletes.applyUpTo(13, READABLE_OFFSET, null);

        pendingDeletes.write(flushed);
        List<ByteBuffer> keysToDeleteFromLake = new ArrayList<>();
        pendingDeletes.applyUpTo(22, READABLE_OFFSET, keysToDeleteFromLake);
        pendingDeletes.applyUpTo(22, READABLE_OFFSET, keysToDeleteFromLake);
        assertThat(stored()).containsExactly("b@12 supersedes 10", "e@21 supersedes 15");
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(10L, 15L);
        assertThat(keysToDeleteFromLake).isEmpty();
    }

    /** Applying reads all the pending deletes, beyond one read batch. */
    @Test
    void testApplyReadsBeyondOneReadBatch() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        int count = PendingDeletes.READ_BATCH + 100;
        for (int i = 1; i <= count; i++) {
            buffer.update(key(String.format("k%05d", i)), value("v"), i, i - 1);
        }
        pendingDeletes.write(flush(count + 1));
        pendingDeletes.applyUpTo(count + 1, 0, null);

        assertThat(stored()).hasSize(count);
        assertThat(pendingDeletes.logDeletionVector()).hasSize(count);
    }

    /**
     * A newer lake snapshot holds the pending deletes and versions before its readable offset, so
     * they are removed. A kept pending delete may still supersede a version the snapshot holds.
     */
    @Test
    void testRetainFromRemovesThePendingDeletesBelowIt() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.update(key("a"), value("a"), 11, 10);
        buffer.update(key("a"), value("a"), 13, 11);
        buffer.update(key("b"), value("b"), 15, 12);
        buffer.update(key("a"), value("a"), 16, 13);
        pendingDeletes.write(flush(17));
        pendingDeletes.applyUpTo(17, READABLE_OFFSET, null);

        pendingDeletes.retainFrom(13);
        assertThat(stored())
                .containsExactly("a@13 supersedes 11", "b@15 supersedes 12", "a@16 supersedes 13");
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(13L);

        // nothing of the log deletion vector is below it: it stays
        pendingDeletes.retainFrom(12);
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(13L);
    }

    /** A drop empties the list, in the store and on the heap, and the list can be built again. */
    @Test
    void testDropEmptiesTheList() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.update(key("a"), value("a"), 12, 10);
        buffer.update(key("b"), value("b"), 13, 11);
        List<KvEntry> flushed = flush(14);
        pendingDeletes.write(flushed);
        pendingDeletes.applyUpTo(14, READABLE_OFFSET, null);

        pendingDeletes.drop();
        assertThat(stored()).isEmpty();
        assertThat(pendingDeletes.logDeletionVector()).isEmpty();

        // written again, the same pending deletes apply again
        pendingDeletes.write(flushed);
        pendingDeletes.applyUpTo(14, READABLE_OFFSET, null);
        assertThat(stored()).containsExactly("a@12 supersedes 10", "b@13 supersedes 11");
        assertThat(pendingDeletes.logDeletionVector()).containsExactly(10L, 11L);
    }

    /**
     * A close waits for an open cursor instead of freeing the RocksDB under it, and calls after the
     * close fail instead of reaching the closed RocksDB.
     */
    @Test
    void testCloseWaitsForAnOpenCursorAndRejectsLaterCalls() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.update(key("a"), value("a"), 12, 10);
        pendingDeletes.write(flush(13));
        PendingDeletesStore.Cursor cursor = store.cursor(0, Long.MAX_VALUE);
        Thread closer = new Thread(store::close);
        closer.start();
        waitUntil(
                () -> closer.getState() == Thread.State.WAITING,
                Duration.ofMinutes(1),
                "The close did not wait for the open cursor.");

        // the cursor still reads while the close waits
        List<Long> read = new ArrayList<>();
        assertThat(cursor.next(10, (offset, supersededVersionOffset, key) -> read.add(offset)))
                .isTrue();
        assertThat(read).containsExactly(12L);
        cursor.close();
        closer.join();

        assertThatThrownBy(
                        () ->
                                store.write(
                                        Collections.singletonList(
                                                new PendingDeletes.PendingDelete(
                                                        30, 12, key("a").get()))))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.deleteBelow(20)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.cursor(0, 20)).isInstanceOf(IOException.class);
    }

    /** The store opens empty: the log has every change. */
    @Test
    void testStoreOpensEmpty() throws Exception {
        PendingDeletes pendingDeletes = new PendingDeletes(store);
        buffer.update(key("a"), value("a"), 12, 10);
        buffer.update(key("b"), value("b"), 13, 11);
        pendingDeletes.write(flush(14));
        assertThat(stored()).hasSize(2);
        store.close();

        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        assertThat(stored()).isEmpty();
    }

    /** Returns the buffer's entries below {@code end}, as a KV flush prepares them. */
    private List<KvEntry> flush(long end) {
        return buffer.prepareFlush(end).entries();
    }

    private List<String> stored() throws IOException {
        return DeletionVectorsTestUtils.stored(
                store, key -> new String(key, StandardCharsets.UTF_8));
    }

    private static KvPreWriteBuffer.Key key(String key) {
        return KvPreWriteBuffer.Key.of(key.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] value(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
