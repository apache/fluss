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
import org.apache.fluss.utils.json.JsonSerdeTestBase;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RowPosPartitionManifestJsonSerde}. */
class RowPosPartitionManifestJsonSerdeTest extends JsonSerdeTestBase<RowPosPartitionManifest> {

    RowPosPartitionManifestJsonSerdeTest() {
        super(RowPosPartitionManifestJsonSerde.INSTANCE);
    }

    @Override
    protected RowPosPartitionManifest[] createObjects() {
        Map<Integer, BucketDelta> buckets = new HashMap<>();
        buckets.put(
                0,
                new BucketDelta(
                        Arrays.asList(
                                new SstFileEntry("sst_0.sst", 12345),
                                new SstFileEntry("sst_1.sst", 67890)),
                        Collections.singletonMap(7L, "a.parquet"),
                        Collections.emptyList()));
        buckets.put(
                3,
                new BucketDelta(
                        Collections.singletonList(new SstFileEntry("sst_0.sst", 11)),
                        Collections.emptyMap(),
                        Collections.emptyList()));
        buckets.put(
                5,
                new BucketDelta(
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Arrays.asList("b.parquet", "c.parquet")));
        return new RowPosPartitionManifest[] {
            new RowPosPartitionManifest(Collections.emptyMap()),
            new RowPosPartitionManifest(buckets)
        };
    }

    @Override
    protected void assertEquals(RowPosPartitionManifest actual, RowPosPartitionManifest expected) {
        assertThat(actual.getBuckets()).containsOnlyKeys(expected.getBuckets().keySet());
        for (Map.Entry<Integer, BucketDelta> e : expected.getBuckets().entrySet()) {
            BucketDelta delta = actual.getBuckets().get(e.getKey());
            assertThat(delta.getSsts()).isEqualTo(e.getValue().getSsts());
            assertThat(delta.getAddedFiles()).isEqualTo(e.getValue().getAddedFiles());
            assertThat(delta.getRemovedFiles()).isEqualTo(e.getValue().getRemovedFiles());
        }
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":1,\"sst_value_version\":1,\"buckets\":{}}",
            "{\"version\":1,\"sst_value_version\":1,\"buckets\":{"
                    + "\"0\":{\"sst_files\":[{\"name\":\"sst_0.sst\",\"size\":12345},"
                    + "{\"name\":\"sst_1.sst\",\"size\":67890}],"
                    + "\"added_files\":[{\"file_id\":7,\"name\":\"a.parquet\"}],\"removed_files\":[]},"
                    + "\"3\":{\"sst_files\":[{\"name\":\"sst_0.sst\",\"size\":11}],"
                    + "\"added_files\":[],\"removed_files\":[]},"
                    + "\"5\":{\"sst_files\":[],\"added_files\":[],"
                    + "\"removed_files\":[\"b.parquet\",\"c.parquet\"]}}}"
        };
    }
}
