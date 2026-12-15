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

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Test for {@link RowPosSstIndex}. */
class RowPosSstIndexTest {

    @Test
    void testBucketsOfAManifest() {
        Map<Integer, List<RowPosSstIndex.SstFileEntry>> ssts = new HashMap<>();
        ssts.put(0, Collections.singletonList(new RowPosSstIndex.SstFileEntry("sst_0.sst", 12)));
        // a bucket whose change only removes files
        RowPosSstIndex manifest =
                RowPosSstIndex.manifest(
                        ssts,
                        Collections.singletonMap(0, Collections.singletonMap(7L, "a.parquet")),
                        Collections.singletonMap(5, Arrays.asList("b.parquet", "c.parquet")));

        assertThat(manifest.getBucketIds()).containsExactly(0, 5);
        assertThat(manifest.getFiles(5)).isEmpty();
        assertThat(manifest.getAddedFiles(0)).containsOnly(entry(7L, "a.parquet"));
        assertThat(manifest.getAddedFiles(5)).isEmpty();
        assertThat(manifest.getRemovedFiles(5)).containsExactly("b.parquet", "c.parquet");
        assertThat(manifest.getRemovedFiles(0)).isEmpty();
        // a bucket the change does not touch
        assertThat(manifest.getFiles(999)).isEmpty();
    }

    @Test
    void testNewerVersionIsRejected() {
        byte[] json = "{\"version\":2,\"buckets\":{}}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> RowPosSstIndex.fromJsonBytes(json))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Cannot read a position index manifest: its format version 2 is unknown;"
                                + " this Fluss version reads format versions up to 1.");
    }

    @Test
    void testNewerSstValueVersionIsRejected() {
        byte[] json =
                "{\"version\":1,\"sst_value_version\":2,\"buckets\":{}}"
                        .getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> RowPosSstIndex.fromJsonBytes(json))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Cannot read the SST values of a position index manifest: its format"
                                + " version 2 is unknown; this Fluss version reads format versions"
                                + " up to 1.");
    }

    @Test
    void testManifestWithoutSstValueVersionIsRejected() {
        byte[] json = "{\"version\":1,\"buckets\":{}}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> RowPosSstIndex.fromJsonBytes(json))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Cannot read the SST values of a position index manifest: its format"
                                + " version -1 is unknown; this Fluss version reads format versions"
                                + " up to 1.");
    }
}
