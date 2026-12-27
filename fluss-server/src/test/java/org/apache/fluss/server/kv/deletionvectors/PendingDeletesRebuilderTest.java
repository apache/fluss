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

import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.server.kv.deletionvectors.PendingDeletes.BATCH_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PendingDeletesRebuilder}. */
class PendingDeletesRebuilderTest {

    private @TempDir File tempDir;
    private File rebuildDir;
    private PendingDeletesStore store;
    private PendingDeletesRebuilder rebuilder;

    @BeforeEach
    void beforeEach() throws Exception {
        rebuildDir = new File(tempDir, "rebuild");
        store = PendingDeletesStore.open(new File(tempDir, "pending-deletes"), null, null);
        rebuilder = new PendingDeletesRebuilder(store);
    }

    @AfterEach
    void afterEach() {
        store.close();
    }

    /** Each change supersedes the key's previous version, or one in the lake if it's the first. */
    @Test
    void testRebuild() throws Exception {
        byte[] a = {1};
        byte[] b = {2};
        long rebuilt =
                rebuilder.rebuild(
                        (startOffset, endOffset, dir, consumer) -> {
                            assertThat(startOffset).isEqualTo(10);
                            assertThat(endOffset).isEqualTo(20);
                            consumer.accept(ChangeType.UPDATE_AFTER, a, 11);
                            consumer.accept(ChangeType.INSERT, b, 12);
                            consumer.accept(ChangeType.DELETE, a, 13);
                            consumer.accept(ChangeType.UPDATE_AFTER, b, 15);
                            consumer.accept(ChangeType.INSERT, a, 16);
                            consumer.accept(ChangeType.DELETE, a, 17);
                        },
                        10,
                        20,
                        rebuildDir);

        assertThat(rebuilt).isEqualTo(4);
        assertThat(stored())
                .containsExactly(
                        "[1]@11 supersedes 9",
                        "[1]@13 supersedes 11",
                        "[2]@15 supersedes 12",
                        "[1]@17 supersedes 16");
    }

    /** The changes of a key stay together if the key is the start of another one. */
    @Test
    void testKeysOfDifferentLengths() throws Exception {
        byte[] key = {1};
        // sorts between the two changes of the other key if only the bytes are compared
        byte[] longerKey = {1, 0, 0, 0, 0, 0, 0, 0, 1};
        rebuilder.rebuild(
                (startOffset, endOffset, dir, consumer) -> {
                    consumer.accept(ChangeType.INSERT, key, 0);
                    consumer.accept(ChangeType.INSERT, longerKey, 1);
                    consumer.accept(ChangeType.DELETE, key, 2);
                },
                0,
                3,
                rebuildDir);

        assertThat(stored()).containsExactly("[1]@2 supersedes 0");
    }

    @Test
    void testRebuildWritesSeveralBatches() throws Exception {
        int updates = 2 * BATCH_SIZE + 10;
        long rebuilt =
                rebuilder.rebuild(
                        (startOffset, endOffset, dir, consumer) -> {
                            consumer.accept(ChangeType.INSERT, new byte[] {1}, 0);
                            for (int offset = 1; offset <= updates; offset++) {
                                consumer.accept(ChangeType.UPDATE_AFTER, new byte[] {1}, offset);
                            }
                        },
                        0,
                        updates + 1,
                        rebuildDir);

        List<String> expected = new ArrayList<>();
        for (int offset = 1; offset <= updates; offset++) {
            expected.add("[1]@" + offset + " supersedes " + (offset - 1));
        }
        assertThat(rebuilt).isEqualTo(updates);
        assertThat(stored()).isEqualTo(expected);
    }

    @Test
    void testCloseStopsARunningRebuild() throws Exception {
        assertThatThrownBy(
                        () ->
                                rebuilder.rebuild(
                                        (startOffset, endOffset, dir, consumer) -> {
                                            consumer.accept(ChangeType.INSERT, new byte[] {1}, 0);
                                            rebuilder.close();
                                            consumer.accept(ChangeType.DELETE, new byte[] {1}, 1);
                                        },
                                        0,
                                        2,
                                        rebuildDir))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The bucket is closed.");
        assertThat(stored()).isEmpty();
    }

    private List<String> stored() throws Exception {
        return DeletionVectorsTestUtils.stored(store, Arrays::toString);
    }
}
