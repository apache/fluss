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

import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link ChangeHandOff}. */
class ChangeHandOffTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    /**
     * Past its limit, the hand-off queues one overflow marker and drops batches, which then exist
     * only in the log. A drain never returns an end past a dropped batch.
     */
    @Test
    void testDroppedBatchesAreNotCountedAsHandedOver() {
        long overflowThreshold = 2;
        ChangeHandOff handOff = new ChangeHandOff(BUCKET, overflowThreshold);
        handOff.add(Arrays.asList(insert("a", 10), insert("b", 11)), 12);
        // a batch without changes moves the end
        handOff.add(Collections.emptyList(), 13);
        handOff.add(Collections.singletonList(insert("c", 13)), 14);
        // three changes queued: the hand-off overflows
        handOff.add(Collections.singletonList(insert("d", 14)), 15);
        handOff.add(Collections.emptyList(), 16);

        List<ChangeHandOff.Batch> drained = new ArrayList<>();
        assertThat(handOff.drain(drained::add)).isEqualTo(14L);
        // the two batches with changes, then the overflow marker
        assertThat(drained).extracting(batch -> batch.changes.size()).containsExactly(2, 1, 0);
        assertThat(drained).extracting(batch -> batch.overflow).containsExactly(false, false, true);

        // it stays overflowed once drained, without another marker
        handOff.add(Collections.singletonList(insert("e", 16)), 17);
        assertThat(handOff.drain(drained::add)).isEqualTo(14L);
        assertThat(drained).hasSize(3);
    }

    /**
     * A drain returns the end it read before it polled. A batch queued after the drain found the
     * queue empty is above that end, so nothing derived up to that end skips an undrained batch.
     */
    @Test
    void testDrainNeverReturnsTheEndOfABatchItDidNotTake() throws Exception {
        ChangeHandOff handOff = new ChangeHandOff(BUCKET, ChangeHandOff.OVERFLOW_THRESHOLD);
        AtomicBoolean written = new AtomicBoolean();
        handOff.setAfterEmptyPoll(
                () -> {
                    if (written.compareAndSet(false, true)) {
                        // a write lands right after the drain found the queue empty
                        handOff.add(Collections.singletonList(insert("b", 11)), 12);
                    }
                });
        handOff.add(Collections.singletonList(insert("a", 10)), 11);

        List<ChangeHandOff.Batch> drained = new ArrayList<>();
        assertThat(handOff.drain(drained::add)).isEqualTo(11L);
        assertThat(drained).hasSize(1);
        assertThat(written).isTrue();
        // the next drain takes it
        assertThat(handOff.drain(drained::add)).isEqualTo(12L);
        assertThat(drained).hasSize(2);
    }

    private static KeyChange insert(String key, long offset) {
        return new KeyChange(key.getBytes(StandardCharsets.UTF_8), offset, true, -1);
    }
}
