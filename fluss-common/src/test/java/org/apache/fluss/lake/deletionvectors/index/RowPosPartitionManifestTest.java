/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.BucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link RowPosPartitionManifest}. */
class RowPosPartitionManifestTest {

    @Test
    void testBucketsOfAManifest() {
        Map<Integer, BucketDelta> buckets = new HashMap<>();
        buckets.put(
                5,
                new BucketDelta(
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Arrays.asList("b.parquet", "c.parquet")));
        buckets.put(
                0,
                new BucketDelta(
                        Collections.singletonList(new SstFileEntry("sst_0.sst", 12)),
                        Collections.singletonMap(7L, "a.parquet"),
                        Collections.emptyList()));
        RowPosPartitionManifest manifest = new RowPosPartitionManifest(buckets);

        assertThat(manifest.getBuckets()).containsOnlyKeys(0, 5);
        BucketDelta b0 = manifest.getBuckets().get(0);
        assertThat(b0.getSsts()).containsExactly(new SstFileEntry("sst_0.sst", 12));
        assertThat(b0.getAddedFiles()).containsOnly(entry(7L, "a.parquet"));
        assertThat(b0.getRemovedFiles()).isEmpty();
        assertThat(b0.isEmpty()).isFalse();
        // a bucket whose delta only removes files
        BucketDelta b5 = manifest.getBuckets().get(5);
        assertThat(b5.getSsts()).isEmpty();
        assertThat(b5.getRemovedFiles()).containsExactly("b.parquet", "c.parquet");
        assertThat(b5.isEmpty()).isFalse();
        assertThat(
                        new BucketDelta(
                                        Collections.emptyList(),
                                        Collections.emptyMap(),
                                        Collections.emptyList())
                                .isEmpty())
                .isTrue();
    }

    @Test
    void testSstFileEntryEqualsAndToString() {
        SstFileEntry entry = new SstFileEntry("sst_0.sst", 12);

        assertThat(entry)
                .isEqualTo(new SstFileEntry("sst_0.sst", 12))
                .hasSameHashCodeAs(new SstFileEntry("sst_0.sst", 12))
                .isNotEqualTo(new SstFileEntry("sst_1.sst", 12))
                .isNotEqualTo(new SstFileEntry("sst_0.sst", 13))
                .hasToString("SstFileEntry{name='sst_0.sst', size=12}");
    }

    @Test
    void testNewerVersionIsRejected() {
        assertThatThrownBy(() -> parse("{\"version\":2,\"sst_value_version\":1,\"buckets\":{}}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported position index partition manifest version: 2");
    }

    @Test
    void testNewerSstValueVersionIsRejected() {
        assertThatThrownBy(() -> parse("{\"version\":1,\"sst_value_version\":2,\"buckets\":{}}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported position index SST value version: 2");
    }

    @Test
    void testManifestWithoutSstValueVersionIsRejected() {
        assertThatThrownBy(() -> parse("{\"version\":1,\"buckets\":{}}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported position index SST value version: -1");
    }

    private static RowPosPartitionManifest parse(String json) {
        return RowPosPartitionManifest.fromJsonBytes(json.getBytes(StandardCharsets.UTF_8));
    }
}
