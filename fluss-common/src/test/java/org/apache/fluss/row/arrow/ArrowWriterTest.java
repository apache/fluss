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
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.apache.fluss.compression.ArrowCompressionInfo.NO_COMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests Arrow batch size checks when row sizes change. */
class ArrowWriterTest {
    private static final int BUFFER_SIZE = 1024 * 1024;
    private static final RowType ROW_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("flat", DataTypes.BYTES()),
                    DataTypes.FIELD(
                            "nested",
                            DataTypes.ROW(DataTypes.FIELD("payload", DataTypes.BYTES()))));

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
        ManagedPagedOutputView output =
                new ManagedPagedOutputView(new TestingMemorySegmentPool(64 * 1024));
        int serializedSize = writer.serializeToOutputView(output, 0);
        assertThat(serializedSize)
                .isEqualTo(estimatedSize)
                .isBetween(writer.getWriteLimitInBytes(), maximumSize);
    }
}
