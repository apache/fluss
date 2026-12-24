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

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.roaringbitmap.longlong.Roaring64Bitmap.bitmapOf;

/** Tests for {@link PositionIndex}. */
class PositionIndexTest {

    private final TreeMap<String, FilePos> rows = new TreeMap<>();

    private @TempDir File tempDir;
    private TestingLocalBucketDeltas bucketDeltas;
    private PositionIndex index;

    @BeforeEach
    void beforeEach() throws Exception {
        bucketDeltas = new TestingLocalBucketDeltas(new TableBucket(1, 0), tempDir);
        index = PositionIndex.open(new File(tempDir, "index"), null, null);
        rows.put("a", new FilePos(0, 0));
        rows.put("b", new FilePos(0, 1));
        rows.put("c", new FilePos(0, 2));
        ingest("file1", Collections.emptyList());
    }

    @AfterEach
    void afterEach() {
        index.close();
    }

    @Test
    void testLookupReturnsTheRowsOfTheLatestSnapshot() throws Exception {
        assertThat(lookup("c", "a", "b")).containsOnly(entry("file1", bitmapOf(0, 1, 2)));

        rows.put("b", new FilePos(0, 0));
        rows.put("c", null);
        rows.put("d", new FilePos(0, 1));
        ingest("file2", Collections.emptyList());
        assertThat(lookup("d", "a", "b"))
                .containsOnly(entry("file1", bitmapOf(0)), entry("file2", bitmapOf(0, 1)));
        assertThatThrownBy(() -> lookup("a", "c"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no row for a key");
    }

    /** A compaction writes the rows of a data file again and removes the file. */
    @Test
    void testRemovedDataFile() throws Exception {
        rows.put("a", new FilePos(0, 1));
        rows.put("b", new FilePos(0, 0));
        ingest("compacted", Collections.singletonList("file1"));

        assertThat(lookup("a")).containsOnly(entry("compacted", bitmapOf(1)));
        assertThat(lookup("b")).containsOnly(entry("compacted", bitmapOf(0)));
        // not written again
        assertThatThrownBy(() -> lookup("c"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no data file");
    }

    /** Ingests a delta with {@link #rows}, whose positions are in {@code addedFile}. */
    private void ingest(String addedFile, List<String> removedFiles) throws IOException {
        try (LocalBucketDelta delta =
                bucketDeltas.next(rows, Collections.singletonList(addedFile), removedFiles)) {
            index.ingest(delta);
        }
        rows.clear();
    }

    private Map<String, Roaring64Bitmap> lookup(String... keys) throws IOException {
        return index.lookup(
                Arrays.stream(keys)
                        .map(key -> key.getBytes(StandardCharsets.UTF_8))
                        .collect(Collectors.toList()));
    }
}
