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

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexBuffer.RowPositionProvider;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.WriterMemoryPool;

import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

/** Tests for {@link PositionIndexBuffer}. */
class PositionIndexBufferTest {

    @TempDir File tempDir;

    private WriterMemoryPool pool = new WriterMemoryPool(128);
    private final TestingStagedBucketWriter writer = new TestingStagedBucketWriter();

    @AfterEach
    void checkCleanup() {
        assertThat(pool.used()).isZero();
        assertThat(tempDir).isEmptyDirectory();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWritePositionIndexAcrossFiles(boolean spill) throws IOException {
        if (!spill) {
            pool = new WriterMemoryPool(1024);
        }
        try (PositionIndexBuffer buffer = new PositionIndexBuffer(pool, tempDir)) {
            buffer.addRow(key(255), 1, row("data/first", 0));
            buffer.addRow(key(128), 2, row("data/first", 1));
            buffer.addRow(key(0), 5, row("data/second", 0));
            // The earlier delete must sort before the live row even when added later.
            buffer.add(key(0), 3, -1, -1);
            buffer.add(key(1), 4, -1, -1);
            buffer.add(key(1), 6, -1, -1);
            assertThat(tempDir.listFiles()).hasSize(spill ? 1 : 0);

            buffer.writeTo(writer);
            assertThat(writer.files).containsOnly(entry(0L, "first"), entry(1L, "second"));
            assertThat(writer.entries)
                    .containsExactly(
                            tuple(key(0), new FilePos(1, 0)),
                            tuple(key(1), null),
                            tuple(key(128), new FilePos(0, 1)),
                            tuple(key(255), new FilePos(0, 0)));
        }
    }

    @Test
    void testSpillWhenBuffersShareMemory() throws IOException {
        try (PositionIndexBuffer first = new PositionIndexBuffer(pool, tempDir);
                PositionIndexBuffer second = new PositionIndexBuffer(pool, tempDir)) {
            first.add(key(0), 1, first.addFile("first"), 0);
            long oneEntry = pool.used();
            assertThat(oneEntry).isPositive();
            second.add(key(1), 2, second.addFile("second"), 0);
            assertThat(first.spillableBytes()).isZero();
            assertThat(pool.used()).isEqualTo(oneEntry);

            first.writeTo(writer);
            assertThat(writer.entries).containsExactly(tuple(key(0), new FilePos(0, 0)));
            assertThat(pool.used()).isEqualTo(oneEntry);
            TestingStagedBucketWriter other = new TestingStagedBucketWriter();
            second.writeTo(other);
            assertThat(other.entries).containsExactly(tuple(key(1), new FilePos(0, 0)));
        }
    }

    @Test
    void testMergeSpilledAndInMemoryEntries() throws IOException {
        pool = new WriterMemoryPool(512);
        try (PositionIndexBuffer buffer = new PositionIndexBuffer(pool, tempDir);
                PositionIndexBuffer rewrite = buffer.split(256)) {
            int original = buffer.addFile("original");
            int replacement = rewrite.addFile("replacement");
            buffer.add(key(1), 1, original, 0);
            rewrite.add(key(2), 2, replacement, 0);
            rewrite.spill();
            rewrite.add(key(0), 3, replacement, 1);

            buffer.mergeFrom(rewrite);
            buffer.writeTo(writer);
            assertThat(writer.files).containsOnly(entry(0L, "original"), entry(1L, "replacement"));
            assertThat(writer.entries)
                    .containsExactly(
                            tuple(key(0), new FilePos(replacement, 1)),
                            tuple(key(1), new FilePos(original, 0)),
                            tuple(key(2), new FilePos(replacement, 0)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDuplicateLiveKeyAcrossMergePasses(boolean delete) throws IOException {
        // Each entry exceeds the budget, producing more runs than a single merge can open.
        pool = new WriterMemoryPool(1);
        try (PositionIndexBuffer buffer = new PositionIndexBuffer(pool, tempDir)) {
            int file = buffer.addFile("data");
            for (int i = 0; i < 100; i++) {
                buffer.add(key(i), i, file, i);
                assertThat(pool.used()).isZero();
            }
            buffer.add(key(0), 100, delete ? -1 : file, delete ? -1 : 100);
            assertThatThrownBy(() -> buffer.writeTo(writer))
                    .isInstanceOf(DuplicatePrimaryKeyException.class)
                    .hasMessage("Duplicate live key at offsets 0 and 100");
        }
    }

    @Test
    void testEmptyPositionIndex() throws IOException {
        try (PositionIndexBuffer buffer = new PositionIndexBuffer(pool, tempDir)) {
            buffer.writeTo(writer);
            assertThat(writer.files).isEmpty();
            assertThat(writer.entries).isEmpty();
        }
    }

    @Test
    void testCloseWithoutWrite() throws IOException {
        try (PositionIndexBuffer buffer = new PositionIndexBuffer(pool, tempDir)) {
            int file = buffer.addFile("data");
            buffer.add(key(0), 0, file, 0);
            buffer.add(key(1), 1, file, 1);
            assertThat(pool.used()).isPositive();
            assertThat(tempDir.listFiles()).hasSize(1);
        }
    }

    private static byte[] key(int value) {
        return new byte[] {(byte) value};
    }

    private static RowPositionProvider row(String path, long position) {
        return new RowPositionProvider() {
            @Override
            public CharSequence currentPath() {
                return path;
            }

            @Override
            public long currentRows() {
                return position;
            }
        };
    }

    private static class TestingStagedBucketWriter implements StagedBucketWriter {
        private final Map<Long, String> files = new HashMap<>();
        private final List<Tuple> entries = new ArrayList<>();

        @Override
        public void put(byte[] key, FilePos pos) {
            entries.add(tuple(key, pos));
        }

        @Override
        public void delete(byte[] key) {
            entries.add(tuple(key, null));
        }

        @Override
        public void addFile(long fileId, String fileName) {
            files.put(fileId, fileName);
        }

        @Override
        public void removeFile(String fileName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StagedBucketDelta finish() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }
}
