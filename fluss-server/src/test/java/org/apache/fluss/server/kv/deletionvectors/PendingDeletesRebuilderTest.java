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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.apache.fluss.server.kv.deletionvectors.PendingDeletes.BATCH_SIZE;
import static org.apache.fluss.server.kv.deletionvectors.TestingKvLog.TABLE_INFO;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PendingDeletesRebuilder}. */
class PendingDeletesRebuilderTest {

    private @TempDir File tempDir;
    private TestingKvLog log;
    private PendingDeletesStore store;
    private Runnable afterBatch = () -> {};
    private PendingDeletesRebuilder rebuilder;

    @BeforeEach
    void beforeEach() throws Exception {
        log = new TestingKvLog(new File(tempDir, "log"));
        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        rebuilder = new PendingDeletesRebuilder(log.newReader(() -> afterBatch.run()), TABLE_INFO);
    }

    @AfterEach
    void afterEach() {
        store.close();
        log.close();
    }

    /** Each change supersedes the key's previous version, or one in the lake if it's the first. */
    @Test
    void testRebuild() throws Exception {
        log.append(INSERT, "a");
        log.append(UPDATE_BEFORE, "a");
        // the rebuild starts here, at offset 2
        log.append(UPDATE_AFTER, "a");
        log.append(INSERT, "b");
        log.append(DELETE, "a");
        log.append(UPDATE_BEFORE, "b");
        log.append(UPDATE_AFTER, "b");
        log.append(INSERT, "a");
        log.append(DELETE, "a");
        // it ends here, at offset 9
        log.append(DELETE, "b");
        log.updateHighWatermark(10);

        assertThat(rebuild(2, 9)).isEqualTo(4);
        assertThat(stored())
                .containsExactly(
                        "a@2 supersedes 1",
                        "a@4 supersedes 2",
                        "b@6 supersedes 3",
                        "a@8 supersedes 7");
    }

    /** The changes of a key stay together if the key is the start of another one. */
    @Test
    void testKeysOfDifferentLengths() throws Exception {
        String key = "\1";
        // sorts between the two changes of the other key if only the bytes are compared
        String longerKey = "\1\0\0\0\0\0\0\0\1";
        log.append(INSERT, key);
        log.append(INSERT, longerKey);
        log.append(DELETE, key);
        log.updateHighWatermark(3);
        rebuild(0, 3);

        assertThat(stored()).containsExactly(key + "@2 supersedes 0");
    }

    @Test
    void testRebuildWritesSeveralBatches() throws Exception {
        int updates = 2 * BATCH_SIZE + 10;
        log.append(INSERT, "a");
        log.append(UPDATE_AFTER, Collections.nCopies(updates, "a").toArray(new String[0]));
        log.updateHighWatermark(updates + 1);

        List<String> expected = new ArrayList<>();
        for (int offset = 1; offset <= updates; offset++) {
            expected.add("a@" + offset + " supersedes " + (offset - 1));
        }
        assertThat(rebuild(0, updates + 1)).isEqualTo(updates);
        assertThat(stored()).isEqualTo(expected);
    }

    @Test
    void testRebuildFailsIfLogEndsEarlier() throws Exception {
        log.append(INSERT, "a");
        log.append(DELETE, "a");
        log.updateHighWatermark(1);

        assertThatThrownBy(() -> rebuild(0, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("The log ends at offset 1, before 2.");
        assertThat(stored()).isEmpty();
    }

    /** With one batch, the close comes after the log was read. */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testCloseStopsRunningRebuild(int batches) throws Exception {
        for (int i = 0; i < batches; i++) {
            log.append(DELETE, "a");
        }
        log.updateHighWatermark(batches);
        AtomicInteger batchesRead = new AtomicInteger();
        afterBatch =
                () -> {
                    batchesRead.incrementAndGet();
                    rebuilder.close();
                };

        assertThatThrownBy(() -> rebuild(0, batches))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The bucket is closed.");
        assertThat(batchesRead).hasValue(1);
        assertThat(stored()).isEmpty();
    }

    private long rebuild(long startOffset, long endOffset) throws Exception {
        return rebuilder.rebuild(store, startOffset, endOffset, new File(tempDir, "rebuild"));
    }

    private List<String> stored() throws Exception {
        return DeletionVectorsTestUtils.stored(store, String::new);
    }
}
