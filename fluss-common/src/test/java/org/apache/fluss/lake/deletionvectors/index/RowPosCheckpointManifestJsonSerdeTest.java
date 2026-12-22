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

import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.utils.json.JsonSerdeTestBase;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RowPosCheckpointManifestJsonSerde}. */
class RowPosCheckpointManifestJsonSerdeTest extends JsonSerdeTestBase<RowPosCheckpointManifest> {

    RowPosCheckpointManifestJsonSerdeTest() {
        super(RowPosCheckpointManifestJsonSerde.INSTANCE);
    }

    @Override
    protected RowPosCheckpointManifest[] createObjects() {
        Map<Long, String> files = new HashMap<>();
        files.put(0L, "data-0.parquet");
        files.put(3L, "data-3.parquet");
        return new RowPosCheckpointManifest[] {
            new RowPosCheckpointManifest(Collections.emptyList(), Collections.emptyMap()),
            new RowPosCheckpointManifest(
                    Arrays.asList(
                            new SstFileEntry("000001.sst", 10), new SstFileEntry("000002.sst", 20)),
                    files)
        };
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":1,\"sst_value_version\":1,\"sst_files\":[],\"files\":[]}",
            "{\"version\":1,\"sst_value_version\":1,"
                    + "\"sst_files\":[{\"name\":\"000001.sst\",\"size\":10},"
                    + "{\"name\":\"000002.sst\",\"size\":20}],"
                    + "\"files\":[{\"file_id\":0,\"name\":\"data-0.parquet\"},"
                    + "{\"file_id\":3,\"name\":\"data-3.parquet\"}]}"
        };
    }

    /** A manifest whose lists are null or missing is refused, not read as an empty index. */
    @ParameterizedTest
    @ValueSource(
            strings = {
                "\"sst_files\":null,\"files\":[]",
                "\"sst_files\":[],\"files\":null",
                "\"files\":[]",
                "\"sst_files\":[]"
            })
    void testManifestWithoutItsListsIsRefused(String lists) {
        byte[] json =
                ("{\"version\":1,\"sst_value_version\":1," + lists + "}")
                        .getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(
                        () ->
                                JsonSerdeUtils.readValue(
                                        json, RowPosCheckpointManifestJsonSerde.INSTANCE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must list its SSTs and data files");
    }
}
