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

package org.apache.fluss.row.arrow;

import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;

import static org.apache.fluss.compression.ArrowCompressionInfo.NO_COMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests Arrow batch size estimation and checks when row sizes change. */
class ArrowWriterTest {
    private static final int BUFFER_SIZE = 1024 * 1024;
    private static final RowType ROW_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("flat", DataTypes.BYTES()),
                    DataTypes.FIELD(
                            "nested",
                            DataTypes.ROW(DataTypes.FIELD("payload", DataTypes.BYTES()))));

    @Test
    void testRejectsNullMapKeys() throws IOException {
        RowType schema = DataTypes.ROW(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        GenericRow row = GenericRow.of(new GenericMap(Collections.singletonMap(null, 1)));

        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, schema, NO_COMPRESSION)) {
            assertThatThrownBy(() -> writer.writeRow(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("MAP keys cannot be null");
        }
    }

    @Test
    void testFlatSizeChecksMatchIpcWithoutSettingRowCount() throws IOException {
        RowType schema =
                DataTypes.ROW(
                        DataTypes.BOOLEAN(),
                        DataTypes.BINARY(3),
                        DataTypes.BYTES(),
                        DataTypes.STRING());
        GenericRow value =
                GenericRow.of(true, new byte[3], new byte[13], BinaryString.fromString("abc"));
        GenericRow nulls = GenericRow.of(null, null, null, null);
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, schema, NO_COMPRESSION)) {
            // Exercise all padding remainders, bitmap boundaries and vector reallocation.
            for (int count :
                    new int[] {
                        1, 2, 3, 4, 5, 6, 7, 8, 63, 64, 65, ArrowWriter.INITIAL_CAPACITY + 1
                    }) {
                writer.reset(BUFFER_SIZE);
                assertThat(writer.estimatedSizeInBytes()).isEqualTo(writer.getMetadataLength());
                for (int i = 0; i < count; i++) {
                    writer.writeRow(i % 3 == 0 && i < count - 1 ? value : nulls);
                }
                assertThat(writer.isFull()).isFalse();
                int estimate = writer.estimatedSizeInBytes();
                assertThat(writer.root.getRowCount()).isZero();
                assertThat(serialize(writer)).as("row count %s", count).isEqualTo(estimate);
            }
            writer.reset(BUFFER_SIZE);
            writer.writeRow(GenericRow.of(null, null, new byte[BUFFER_SIZE], null));
            assertThat(writer.isFull()).isTrue();
            assertFullBatchSize(writer, BUFFER_SIZE + 4096);
        }
    }

    @Test
    void testFixedWidthBatchFillsAtIpcSizeLimit() throws IOException {
        RowType schema = DataTypes.ROW(DataTypes.INT(), DataTypes.BIGINT(), DataTypes.DOUBLE());
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, 64 * 1024, schema, NO_COMPRESSION)) {
            GenericRow row = GenericRow.of(1, 2L, 3.0);
            for (int i = 0; i < 4096 && !writer.isFull(); i++) {
                writer.writeRow(row);
            }
            assertThat(writer.isFull()).isTrue();
            assertThat(writer.root.getRowCount()).isZero();
            assertFullBatchSize(writer, 64 * 1024);
        }
    }

    @Test
    void testFlatSizeExcludesPartiallyWrittenRow() throws IOException {
        RowType schema = DataTypes.ROW(DataTypes.BYTES(), DataTypes.INT());
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, schema, NO_COMPRESSION)) {
            writer.writeRow(GenericRow.of(new byte[11], 1));
            int estimate = writer.estimatedSizeInBytes();
            assertThatThrownBy(() -> writer.writeRow(GenericRow.of(new byte[BUFFER_SIZE], "bad")))
                    .isInstanceOf(ClassCastException.class);
            assertThat(writer.estimatedSizeInBytes()).isEqualTo(estimate);
            assertThat(serialize(writer)).isEqualTo(estimate);
        }
    }

    @Test
    void testSmallRowsDoNotDelayNestedBatchSizeCheck() throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION)) {
            writer.writeRow(
                    GenericRow.of(new byte[128 * 1024], GenericRow.of(new byte[128 * 1024])));
            GenericRow small = GenericRow.of(new byte[0], GenericRow.of(new byte[0]));
            for (int i = 0; i < 3; i++) {
                writer.writeRow(small);
            }
            // The first four rows occupy about 256 KiB. Subsequent rows are 256 KiB each.
            GenericRow large = GenericRow.of(new byte[256 * 1024], GenericRow.of(new byte[0]));
            while (!writer.isFull() && writer.getRecordsCount() < 16) {
                writer.writeRow(large);
            }
            assertThat(writer.isFull()).isTrue();
            assertThat(writer.getRecordsCount()).isLessThanOrEqualTo(8);
            assertFullBatchSize(writer, BUFFER_SIZE + 256 * 1024 + 4096);
            assertThatThrownBy(() -> writer.writeRow(large))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testSizeCheckAfterManySmallRows() throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION)) {
            GenericRow small = GenericRow.of(new byte[0], GenericRow.of(new byte[0]));
            for (int i = 0; i < 256; i++) {
                writer.writeRow(small);
            }
            // Sixty-four 16 KiB values fill the batch despite the earlier tiny average row size.
            GenericRow large = GenericRow.of(new byte[0], GenericRow.of(new byte[16 * 1024]));
            for (int i = 0; i < 64 && !writer.isFull(); i++) {
                writer.writeRow(large);
            }
            assertThat(writer.isFull()).isTrue();
            assertFullBatchSize(writer, BUFFER_SIZE + 4096);
        }
    }

    @Test
    void testResetChecksFirstRowOfNewBatch() throws IOException {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION)) {
            GenericRow small = GenericRow.of(new byte[0], GenericRow.of(new byte[0]));
            for (int i = 0; i < 128; i++) {
                writer.writeRow(small);
            }
            writer.reset(BUFFER_SIZE);
            assertThat(writer.getRecordsCount()).isZero();
            assertThat(writer.isFull()).isFalse();
            writer.writeRow(GenericRow.of(new byte[0], GenericRow.of(new byte[BUFFER_SIZE])));
            assertThat(writer.isFull()).isTrue();
            assertThat(writer.getRecordsCount()).isEqualTo(1);
            assertFullBatchSize(writer, BUFFER_SIZE + 4096);
        }
    }

    private static void assertFullBatchSize(ArrowWriter writer, int maximumSize)
            throws IOException {
        int estimatedSize = writer.estimatedSizeInBytes();
        assertThat(serialize(writer))
                .isEqualTo(estimatedSize)
                .isBetween(writer.getWriteLimitInBytes(), maximumSize);
    }

    private static int serialize(ArrowWriter writer) throws IOException {
        ManagedPagedOutputView output =
                new ManagedPagedOutputView(new TestingMemorySegmentPool(64 * 1024));
        return writer.serializeToOutputView(output, 0);
    }
}
