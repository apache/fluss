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

package org.apache.fluss.lake.dv;

import org.apache.fluss.utils.json.JsonSerdeTestBase;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RowPosSstIndexJsonSerde}. */
class RowPosSstIndexJsonSerdeTest extends JsonSerdeTestBase<RowPosSstIndex> {

    RowPosSstIndexJsonSerdeTest() {
        super(RowPosSstIndexJsonSerde.INSTANCE);
    }

    @Override
    protected RowPosSstIndex[] createObjects() {
        Map<Integer, List<RowPosSstIndex.SstFileEntry>> ssts = new TreeMap<>();
        ssts.put(
                0,
                Arrays.asList(
                        new RowPosSstIndex.SstFileEntry("sst_0.sst", 12345),
                        new RowPosSstIndex.SstFileEntry("sst_1.sst", 67890)));
        ssts.put(3, Collections.singletonList(new RowPosSstIndex.SstFileEntry("sst_0.sst", 11)));
        return new RowPosSstIndex[] {
            RowPosSstIndex.manifest(
                    Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap()),
            RowPosSstIndex.manifest(
                    ssts,
                    Collections.singletonMap(0, Collections.singletonMap(7L, "a.parquet")),
                    Collections.singletonMap(5, Arrays.asList("b.parquet", "c.parquet")))
        };
    }

    @Override
    protected void assertEquals(RowPosSstIndex actual, RowPosSstIndex expected) {
        assertThat(actual.getBucketIds()).isEqualTo(expected.getBucketIds());
        for (int bucket : expected.getBucketIds()) {
            assertThat(actual.getFiles(bucket)).isEqualTo(expected.getFiles(bucket));
            assertThat(actual.getAddedFiles(bucket)).isEqualTo(expected.getAddedFiles(bucket));
            assertThat(actual.getRemovedFiles(bucket)).isEqualTo(expected.getRemovedFiles(bucket));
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
