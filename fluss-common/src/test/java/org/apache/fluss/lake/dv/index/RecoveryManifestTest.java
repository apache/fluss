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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RecoveryManifest}. */
class RecoveryManifestTest {

    private static final RecoveryManifest MANIFEST = new RecoveryManifest(100, 7, buckets());

    @Test
    void testEqualsAndToString() {
        assertThat(new RecoveryManifest(100, 7, buckets()))
                .isEqualTo(MANIFEST)
                .hasSameHashCodeAs(MANIFEST)
                .hasToString("RecoveryManifest{base=100, maxFileId=7, buckets={-1=[0, 2], 5=[1]}}");
    }

    @Test
    void testTouchesTheBucketsItNames() {
        assertThat(MANIFEST.touches(new TableBucket(1L, 0))).isTrue();
        assertThat(MANIFEST.touches(new TableBucket(1L, 1))).isFalse();
        assertThat(MANIFEST.touches(new TableBucket(1L, 5L, 1))).isTrue();
        assertThat(MANIFEST.touches(new TableBucket(1L, 6L, 1))).isFalse();
        assertThat(MANIFEST.buckets().get(-1L)).containsExactly(0, 2);
    }

    @Test
    void testRegistrationOfItsSnapshot() {
        LakeIndexRegistration registration = MANIFEST.registration("rowPos/10/recovery.manifest");

        assertThat(registration.manifest()).isEqualTo("rowPos/10/recovery.manifest");
        assertThat(registration.baseSnapshotId()).isEqualTo(100);
        assertThat(registration.maxFileId()).isEqualTo(7);
    }

    @Test
    void testManifestWithoutVersionIsRejected() {
        byte[] json =
                "{\"base_snapshot_id\":100,\"max_file_id\":7,\"partitions\":[]}"
                        .getBytes(StandardCharsets.UTF_8);

        assertThatThrownBy(() -> RecoveryManifest.fromJsonBytes(json))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Cannot read a position index recovery manifest: its format version -1 is"
                                + " unknown; this Fluss version reads format versions up to 1.");
    }

    private static Map<Long, Set<Integer>> buckets() {
        Map<Long, Set<Integer>> buckets = new HashMap<>();
        buckets.put(-1L, new HashSet<>(Arrays.asList(2, 0)));
        buckets.put(5L, Collections.singleton(1));
        return buckets;
    }
}
