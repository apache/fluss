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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RoundMask}. */
class RoundMaskTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    @Test
    void testSkipsMaskedVersionsAndBeforeImages() throws Exception {
        // k1 at 0 and k2 at 1, k1 updated at 2/3, k2 deleted at 4, k3 at 5
        RoundMask mask = mask(0L, 1L);
        assertThat(mask.pass(0, ChangeType.INSERT)).isFalse();
        assertThat(mask.pass(1, ChangeType.INSERT)).isFalse();
        assertThat(mask.pass(2, ChangeType.UPDATE_BEFORE)).isFalse();
        assertThat(mask.pass(3, ChangeType.UPDATE_AFTER)).isTrue();
        assertThat(mask.pass(4, ChangeType.DELETE)).isTrue();
        assertThat(mask.pass(5, ChangeType.INSERT)).isTrue();
        mask.finish();
        assertThat(mask.maskedOffsets()).isEqualTo(2);
    }

    /**
     * A masked -U or -D is not a version, and neither is a masked offset the round doesn't read.
     */
    @Test
    void testMaskedOffsetsMustBeVersionsOfTheRound() throws Exception {
        assertThatThrownBy(() -> mask(0L).pass(0, ChangeType.UPDATE_BEFORE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-U");
        assertThatThrownBy(() -> mask(0L).pass(0, ChangeType.DELETE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-D");
        RoundMask mask = mask(0L, 7L);
        assertThat(mask.pass(0, ChangeType.INSERT)).isFalse();
        assertThat(mask.pass(1, ChangeType.INSERT)).isTrue();
        assertThatThrownBy(mask::finish)
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("masks 2 offsets, but the round read 1 of them");
    }

    /**
     * Random rounds over a few keys, read through the exact mask or one that misses versions: the
     * reader passes the versions the mask keeps, and the deletes.
     */
    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4})
    void testRandomRounds(long seed) throws Exception {
        Random random = new Random(seed);
        for (int trial = 0; trial < 200; trial++) {
            int keys = 1 + random.nextInt(20);
            int changes = random.nextInt(200);
            List<ChangeType> changeTypes = new ArrayList<>();
            // the offset of the latest version of each key
            Map<Integer, Long> live = new HashMap<>();
            Roaring64Bitmap exact = new Roaring64Bitmap();
            long first = 100;
            for (int c = 0; c < changes; c++) {
                int key = random.nextInt(keys);
                Long previous = live.get(key);
                long offset = first + changeTypes.size();
                if (previous == null) {
                    changeTypes.add(ChangeType.INSERT);
                    live.put(key, offset);
                } else if (random.nextInt(10) < 2) {
                    changeTypes.add(ChangeType.DELETE);
                    exact.addLong(previous);
                    live.remove(key);
                } else {
                    changeTypes.add(ChangeType.UPDATE_BEFORE);
                    changeTypes.add(ChangeType.UPDATE_AFTER);
                    exact.addLong(previous);
                    live.put(key, offset + 1);
                }
            }
            Roaring64Bitmap missing = exact.clone();
            for (long version : exact.toArray()) {
                if (random.nextInt(3) == 0) {
                    missing.removeLong(version);
                }
            }
            for (Roaring64Bitmap offsets : new Roaring64Bitmap[] {exact, missing}) {
                RoundMask mask = new RoundMask(BUCKET, offsets.clone());
                for (int i = 0; i < changeTypes.size(); i++) {
                    long offset = first + i;
                    ChangeType changeType = changeTypes.get(i);
                    assertThat(mask.pass(offset, changeType))
                            .as("trial %d, offset %d", trial, offset)
                            .isEqualTo(
                                    changeType != ChangeType.UPDATE_BEFORE
                                            && !offsets.contains(offset));
                }
                mask.finish();
            }
        }
    }

    private static RoundMask mask(Long... offsets) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long offset : offsets) {
            bitmap.addLong(offset);
        }
        return new RoundMask(BUCKET, bitmap);
    }
}
