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

import org.apache.fluss.server.kv.deletionvectors.PendingDeletes.Batch;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PendingDeletes} and their {@link PendingDeletesStore}. */
class PendingDeletesTest {

    private static final long READABLE_OFFSET = 10;

    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);

    private @TempDir File tempDir;
    private PendingDeletesStore store;
    private PendingDeletes pendingDeletes;

    @BeforeEach
    void beforeEach() throws Exception {
        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        pendingDeletes = new PendingDeletes(store);
    }

    @AfterEach
    void afterEach() {
        store.close();
    }

    /**
     * A flush writes its updates and deletes with the versions they supersede. Entries that
     * supersede none, such as inserts, are left out.
     */
    @Test
    void testWriteStoresTheUpdatesAndDeletesOfAFlush() throws Exception {
        buffer.insert(key("b"), value("b"), 10);
        update("b", 12, 10);
        buffer.delete(key("b"), 13, 12);
        update("c", 14, 4);
        update("d", 15, NO_SUPERSEDED_VERSION);
        pendingDeletes.write(flush(16));

        assertThat(stored())
                .containsExactly("b@12 supersedes 10", "b@13 supersedes 12", "c@14 supersedes 4");
    }

    /** Superseded versions before the readable offset are in the lake, the others in the log. */
    @Test
    void testReadBatchFromLogAndLake() throws Exception {
        // in the lake snapshot
        update("a", 8, 3);
        // an update and a delete of versions in the log
        update("b", 12, 10);
        buffer.delete(key("b"), 13, 12);
        // of a version in the lake
        update("c", 14, 4);
        // above the high watermark
        update("c", 20, 14);
        pendingDeletes.write(flush(21));

        Batch batch = pendingDeletes.readBatch(READABLE_OFFSET, 16, READABLE_OFFSET);
        assertThat(batch.offsetsInLog.toArray()).containsExactly(10L, 12L);
        assertThat(batch.keysInLake).containsExactly(key("c").get());
        assertThat(batch.endOffset).isEqualTo(16);

        batch = pendingDeletes.readBatch(16, 21, READABLE_OFFSET);
        assertThat(batch.offsetsInLog.toArray()).containsExactly(14L);
        assertThat(batch.keysInLake).isEmpty();
        assertThat(batch.endOffset).isEqualTo(21);
    }

    /** A lake snapshot can be ahead of the high watermark of a new leader. */
    @Test
    void testReadBatchAboveHighWatermark() throws Exception {
        update("b", 12, 10);
        pendingDeletes.write(flush(13));

        Batch batch = pendingDeletes.readBatch(12, 11, 12);
        assertThat(batch.offsetsInLog.toArray()).isEmpty();
        assertThat(batch.endOffset).isEqualTo(12);
    }

    /** A retried flush can write its pending deletes again. */
    @Test
    void testRetriedFlushIsStoredOnce() throws Exception {
        update("b", 12, 10);
        update("e", 21, 15);
        List<KvEntry> flushed = flush(22);
        pendingDeletes.write(flushed);
        pendingDeletes.write(flushed);
        assertThat(stored()).containsExactly("b@12 supersedes 10", "e@21 supersedes 15");
    }

    /** After a switch to a newer lake snapshot, more of the superseded versions are in the lake. */
    @Test
    void testReadBatchAfterSnapshotSwitch() throws Exception {
        update("a", 11, 10);
        update("a", 13, 11);
        update("b", 15, 12);
        update("a", 16, 13);
        pendingDeletes.write(flush(17));

        pendingDeletes.cleanupBefore(13);
        assertThat(stored())
                .containsExactly("a@13 supersedes 11", "b@15 supersedes 12", "a@16 supersedes 13");
        Batch batch = pendingDeletes.readBatch(13, 17, 13);
        assertThat(batch.keysInLake).containsExactly(key("a").get(), key("b").get());
        assertThat(batch.offsetsInLog.toArray()).containsExactly(13L);
    }

    /** A failed cleanup must not fail the snapshot switch. */
    @Test
    void testCleanupIgnoresFailures() {
        store.close();
        assertThatCode(() -> pendingDeletes.cleanupBefore(12)).doesNotThrowAnyException();
    }

    /** A close waits for a running read, and calls after the close fail. */
    @Test
    void testCloseWaitsForARunningReadAndRejectsLaterCalls() throws Exception {
        update("a", 12, 10);
        update("b", 13, 11);
        pendingDeletes.write(flush(14));
        Thread closer = new Thread(store::close);
        List<Long> read = new ArrayList<>();
        store.read(
                0,
                Long.MAX_VALUE,
                10,
                (offset, supersededVersionOffset, key) -> {
                    if (read.isEmpty()) {
                        closer.start();
                        waitUntil(
                                () -> closer.getState() == Thread.State.WAITING,
                                Duration.ofMinutes(1),
                                "The close did not wait for the read.");
                    }
                    read.add(offset);
                });
        assertThat(read).containsExactly(12L, 13L);
        waitUntil(
                () -> !closer.isAlive(),
                Duration.ofMinutes(1),
                "The close did not finish after the read.");

        assertThatThrownBy(
                        () ->
                                store.write(
                                        Collections.singletonList(
                                                new PendingDeletes.PendingDelete(
                                                        30, 12, key("a").get()))))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.deleteBelow(20)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> pendingDeletes.readBatch(0, 20, 0))
                .isInstanceOf(IOException.class);
    }

    /** The store opens empty: the log has every change. */
    @Test
    void testStoreOpensEmpty() throws Exception {
        update("a", 12, 10);
        update("b", 13, 11);
        pendingDeletes.write(flush(14));
        assertThat(stored()).hasSize(2);
        store.close();

        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        assertThat(stored()).isEmpty();
    }

    private void update(String key, long offset, long supersededVersionOffset) {
        buffer.update(key(key), value("v"), offset, supersededVersionOffset);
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
