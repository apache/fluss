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

package org.apache.fluss.record;

import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.TestInternalRowGenerator;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.spi.AbstractInterruptibleChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_LEADER_EPOCH;
import static org.apache.fluss.record.LogRecordBatchFormat.lastOffsetDeltaOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.statisticsLengthOffset;
import static org.apache.fluss.record.LogRecordReadContext.createArrowReadContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DefaultLogRecordBatch}. */
public class DefaultLogRecordBatchTest extends LogTestBase {

    @Test
    void testChangeTypeVectorRejectsInvalidBatchLayout() throws Exception {
        byte magic = LOG_MAGIC_VALUE_V2;
        byte[] vector = {ChangeType.APPEND_ONLY.toByteValue(), ChangeTypeVector.SKIPPED_BYTE};
        MemoryLogRecords records = arrowBatch(magic, 2);
        records.getMemorySegment().putInt(records.getPosition() + lastOffsetDeltaOffset(magic), 0);
        assertThatThrownBy(
                        () ->
                                ((DefaultLogRecordBatch) records.batchIterator().next())
                                        .withChangeTypeVector(vector))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Expected dense offset delta matching record count");
        for (int length : new int[] {-1, 1_000_000}) {
            MemoryLogRecords invalid = arrowBatch(magic, 2);
            invalid.getMemorySegment()
                    .putInt(invalid.getPosition() + statisticsLengthOffset(magic), length);
            assertThatThrownBy(
                            () ->
                                    ((DefaultLogRecordBatch) invalid.batchIterator().next())
                                            .withChangeTypeVector(vector))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid records data offset");
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testWithChangeTypeVector(byte magic, @TempDir Path tempDir) throws Exception {
        MemoryLogRecords source =
                magic == LOG_MAGIC_VALUE_V1
                        ? LogRecordBatchStatisticsTestUtils.createLogRecordsWithStatistics(
                                TestData.DATA1.subList(0, 3),
                                TestData.DATA1_ROW_TYPE,
                                0L,
                                TestData.DEFAULT_SCHEMA_ID,
                                true)
                        : arrowBatch(magic, 3);
        byte[] padded = new byte[source.sizeInBytes() + 7];
        source.getMemorySegment().get(source.getPosition(), padded, 7, source.sizeInBytes());
        byte[] snapshot = padded.clone();
        source = MemoryLogRecords.pointToBytes(padded, 7, source.sizeInBytes());
        DefaultLogRecordBatch original = (DefaultLogRecordBatch) source.batchIterator().next();
        byte[] changeTypes = {
            ChangeTypeVector.SKIPPED_BYTE,
            ChangeType.APPEND_ONLY.toByteValue(),
            ChangeTypeVector.SKIPPED_BYTE
        };
        MultiBytesView rewritten = original.withChangeTypeVector(changeTypes);
        assertThat(rewritten.getBytesViews())
                .hasSize(2)
                .hasOnlyElementsOfType(MemorySegmentBytesView.class);
        MemorySegmentBytesView prefix = (MemorySegmentBytesView) rewritten.getBytesView(0);
        MemorySegmentBytesView payload = (MemorySegmentBytesView) rewritten.getBytesView(1);
        int headerSize = recordBatchHeaderSize(magic);
        assertThat(prefix.getMemorySegment().size()).isEqualTo(headerSize + changeTypes.length);
        assertThat(payload.getMemorySegment()).isSameAs(source.getMemorySegment());
        int payloadStart = 7 + headerSize + original.getStatisticsLength();
        assertThat(payload.getPosition()).isEqualTo(payloadStart);
        int expectedSize =
                source.sizeInBytes() - original.getStatisticsLength() + changeTypes.length;
        ByteBuffer expected = ByteBuffer.allocate(expectedSize);
        expected.put(prefix.getByteBuffer()).position(headerSize);
        expected.put(changeTypes).put(snapshot, payloadStart, snapshot.length - payloadStart);
        ByteBuffer bytes = ByteBuffer.allocate(expectedSize);
        try (FileLogRecords file = FileLogRecords.open(tempDir.resolve("batch.log").toFile())) {
            assertThat(file.append(rewritten)).isEqualTo(expectedSize);
            assertThat(file.sizeInBytes()).isEqualTo(expectedSize);
            file.readInto(bytes, 0);
        }
        assertThat(bytes.array()).isEqualTo(expected.array());
        assertThat(padded).isEqualTo(snapshot);
        DefaultLogRecordBatch batch =
                (DefaultLogRecordBatch)
                        MemoryLogRecords.pointToByteBuffer(bytes).batchIterator().next();
        batch.ensureValid();
        assertThat(original.isAppendOnly()).isTrue();
        if (magic == LOG_MAGIC_VALUE_V1) {
            assertThat(original.getStatisticsLength()).isPositive();
        }
        assertThat(batch.getStatisticsLength()).isZero();
        assertThat(batch.isAppendOnly()).isFalse();
        assertThat(batch.magic()).isEqualTo(magic);
        try (LogRecordReadContext context =
                        createArrowReadContext(
                                TestData.DATA1_ROW_TYPE,
                                TestData.DEFAULT_SCHEMA_ID,
                                TestData.TEST_SCHEMA_GETTER);
                CloseableIterator<LogRecord> records = batch.records(context)) {
            LogRecord record = records.next();
            assertThat(record.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
            assertThat(record.logOffset()).isEqualTo(batch.baseLogOffset() + 1);
            assertThat(records.hasNext()).isFalse();
            assertThatThrownBy(records::next).isInstanceOf(NoSuchElementException.class);
        }
    }

    @Test
    void testGatheringWrites() throws IOException {
        MemorySegment data = MemorySegment.wrap(new byte[] {1, 2, 3});
        MultiBytesView view =
                MultiBytesView.builder()
                        .addBytes(data, 1, 2)
                        .addBytes(data, 0, 1)
                        .addBytes(data, 3, 0)
                        .build();
        try (PartialChannel channel = new PartialChannel()) {
            assertThat(view.writeFullyTo(channel)).isEqualTo(3);
            assertThat(view.writeFullyTo(channel)).isEqualTo(3);
            assertThat(channel.output.array()).containsExactly(2, 3, 1, 2, 3, 1);
            assertThatThrownBy(() -> view.writeFullyTo(channel))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("no progress");
            assertThatThrownBy(
                            () ->
                                    MultiBytesView.builder()
                                            .addBytes(new byte[1])
                                            .build()
                                            .writeFullyTo(channel))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    private static class PartialChannel extends AbstractInterruptibleChannel
            implements GatheringByteChannel {
        private final ByteBuffer output = ByteBuffer.allocate(6);

        @Override
        public long write(ByteBuffer[] buffers) {
            return write(buffers, 0, buffers.length);
        }

        @Override
        public long write(ByteBuffer[] buffers, int offset, int length) {
            for (int i = offset; i < offset + length; i++) {
                if (buffers[i].hasRemaining() && output.hasRemaining()) {
                    output.put(buffers[i].get());
                    return 1;
                }
            }
            return 0;
        }

        @Override
        public int write(ByteBuffer buffer) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void implCloseChannel() {}
    }

    @Test
    void testSkippedSlotIsNotAChangeType() {
        byte[] bytes = {ChangeTypeVector.SKIPPED_BYTE};
        ChangeTypeVector vector = new ChangeTypeVector(MemorySegment.wrap(bytes), 0, 1);
        assertThat(vector.toString()).isEqualTo("[SKIPPED]");
        assertThatThrownBy(() -> ChangeType.fromByteValue(ChangeTypeVector.SKIPPED_BYTE))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static MemoryLogRecords arrowBatch(byte magic, int count) throws Exception {
        return DataTestUtils.createRecordsWithoutBaseLogOffset(
                TestData.DATA1_ROW_TYPE,
                TestData.DEFAULT_SCHEMA_ID,
                0L,
                0L,
                magic,
                TestData.DATA1.subList(0, count),
                LogFormat.ARROW,
                true);
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testEmptyRecordBatchPreservesWriterStateAndConsumesOneOffset(byte magic) throws Exception {
        short schemaId = TestData.DEFAULT_SCHEMA_ID;
        MemoryLogRecords source =
                DataTestUtils.createBasicMemoryLogRecords(
                        TestData.DATA1_ROW_TYPE,
                        schemaId,
                        30L,
                        10L,
                        magic,
                        42L,
                        7,
                        Collections.singletonList(ChangeType.APPEND_ONLY),
                        TestData.DATA1.subList(0, 1),
                        LogFormat.ARROW,
                        DEFAULT_COMPRESSION,
                        true);
        MemoryLogRecords empty =
                ((DefaultLogRecordBatch) source.batchIterator().next()).toEmptyRecordBatch();
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) empty.batchIterator().next();
        assertThat(batch.magic()).isEqualTo(magic);
        assertThat(batch.sizeInBytes()).isEqualTo(recordBatchHeaderSize(magic));
        assertThat(batch.baseLogOffset()).isZero();
        assertThat(batch.commitTimestamp()).isZero();
        assertThat(batch.leaderEpoch()).isEqualTo(NO_LEADER_EPOCH);
        batch.setBaseLogOffset(100L);
        batch.ensureValid();
        assertThat(batch.getRecordCount()).isZero();
        assertThat(batch.lastLogOffset()).isEqualTo(100L);
        assertThat(batch.nextLogOffset()).isEqualTo(101L);
        assertThat(batch.writerId()).isEqualTo(42L);
        assertThat(batch.batchSequence()).isEqualTo(7);
        assertThat(batch.schemaId()).isEqualTo(schemaId);
        try (LogRecordReadContext context =
                        createArrowReadContext(
                                TestData.DATA1_ROW_TYPE, schemaId, TestData.TEST_SCHEMA_GETTER);
                CloseableIterator<LogRecord> records = batch.records(context)) {
            assertThat(records.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1})
    void testRecordBatchSize(byte magic) throws Exception {
        MemoryLogRecords memoryLogRecords =
                DataTestUtils.genMemoryLogRecordsByObject(magic, TestData.DATA1);
        int totalSize = 0;
        for (LogRecordBatch logRecordBatch : memoryLogRecords.batches()) {
            totalSize += logRecordBatch.sizeInBytes();
        }
        assertThat(totalSize).isEqualTo(memoryLogRecords.sizeInBytes());
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1})
    void testIndexedRowWriteAndReadBatch(byte magic) throws Exception {
        int recordNumber = 50;
        RowType allRowType = TestInternalRowGenerator.createAllRowType();
        MemoryLogRecordsIndexedBuilder builder =
                MemoryLogRecordsIndexedBuilder.builder(
                        baseLogOffset,
                        schemaId,
                        Integer.MAX_VALUE,
                        magic,
                        new UnmanagedPagedOutputView(100));

        List<IndexedRow> rows = new ArrayList<>();
        for (int i = 0; i < recordNumber; i++) {
            IndexedRow row = TestInternalRowGenerator.genIndexedRowForAllType();
            builder.append(ChangeType.INSERT, row);
            rows.add(row);
        }

        MemoryLogRecords memoryLogRecords = MemoryLogRecords.pointToBytesView(builder.build());
        Iterator<LogRecordBatch> iterator = memoryLogRecords.batches().iterator();

        assertThat(iterator.hasNext()).isTrue();
        LogRecordBatch logRecordBatch = iterator.next();

        logRecordBatch.ensureValid();

        assertThat(logRecordBatch.getRecordCount()).isEqualTo(recordNumber);
        assertThat(logRecordBatch.baseLogOffset()).isEqualTo(baseLogOffset);
        assertThat(logRecordBatch.lastLogOffset()).isEqualTo(baseLogOffset + recordNumber - 1);
        assertThat(logRecordBatch.nextLogOffset()).isEqualTo(baseLogOffset + recordNumber);
        assertThat(logRecordBatch.magic()).isEqualTo(magic);
        assertThat(logRecordBatch.isValid()).isTrue();
        assertThat(logRecordBatch.schemaId()).isEqualTo(schemaId);

        SchemaGetter schemaGetter = new TestingSchemaGetter(schemaId, allRowType);
        // verify record.
        int i = 0;
        try (LogRecordReadContext readContext =
                        LogRecordReadContext.createIndexedReadContext(
                                allRowType, schemaId, schemaGetter);
                CloseableIterator<LogRecord> iter = logRecordBatch.records(readContext)) {
            while (iter.hasNext()) {
                LogRecord record = iter.next();
                assertThat(record.logOffset()).isEqualTo(i);
                assertThat(record.getChangeType()).isEqualTo(ChangeType.INSERT);
                assertThat(record.getRow()).isEqualTo(rows.get(i));
                i++;
            }
        }

        builder.close();
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1})
    void testNoRecordAppend(byte magic) throws Exception {
        // 1. no record append with baseOffset as 0.
        MemoryLogRecordsIndexedBuilder builder =
                MemoryLogRecordsIndexedBuilder.builder(
                        0L, schemaId, Integer.MAX_VALUE, magic, new UnmanagedPagedOutputView(100));
        MemoryLogRecords memoryLogRecords = MemoryLogRecords.pointToBytesView(builder.build());
        Iterator<LogRecordBatch> iterator = memoryLogRecords.batches().iterator();
        // only contains batch header.
        assertThat(memoryLogRecords.sizeInBytes()).isEqualTo(recordBatchHeaderSize(magic));

        assertThat(iterator.hasNext()).isTrue();
        LogRecordBatch logRecordBatch = iterator.next();
        assertThat(iterator.hasNext()).isFalse();

        logRecordBatch.ensureValid();
        assertThat(logRecordBatch.getRecordCount()).isEqualTo(0);
        assertThat(logRecordBatch.lastLogOffset()).isEqualTo(0);
        assertThat(logRecordBatch.nextLogOffset()).isEqualTo(1);
        assertThat(logRecordBatch.baseLogOffset()).isEqualTo(0);
        SchemaGetter schemaGetter =
                new TestingSchemaGetter(
                        new SchemaInfo(
                                Schema.newBuilder().fromRowType(baseRowType).build(), schemaId));
        try (LogRecordReadContext readContext =
                        LogRecordReadContext.createIndexedReadContext(
                                baseRowType, schemaId, schemaGetter);
                CloseableIterator<LogRecord> iter = logRecordBatch.records(readContext)) {
            assertThat(iter.hasNext()).isFalse();
        }

        // 2. no record append with baseOffset as 100.
        builder =
                MemoryLogRecordsIndexedBuilder.builder(
                        100L,
                        schemaId,
                        Integer.MAX_VALUE,
                        magic,
                        new UnmanagedPagedOutputView(100));
        memoryLogRecords = MemoryLogRecords.pointToBytesView(builder.build());
        iterator = memoryLogRecords.batches().iterator();
        // only contains batch header.
        assertThat(memoryLogRecords.sizeInBytes()).isEqualTo(recordBatchHeaderSize(magic));

        assertThat(iterator.hasNext()).isTrue();
        logRecordBatch = iterator.next();
        assertThat(iterator.hasNext()).isFalse();

        logRecordBatch.ensureValid();
        assertThat(logRecordBatch.getRecordCount()).isEqualTo(0);
        assertThat(logRecordBatch.lastLogOffset()).isEqualTo(100);
        assertThat(logRecordBatch.nextLogOffset()).isEqualTo(101);
        assertThat(logRecordBatch.baseLogOffset()).isEqualTo(100);

        try (LogRecordReadContext readContext =
                        LogRecordReadContext.createIndexedReadContext(
                                baseRowType, schemaId, schemaGetter);
                CloseableIterator<LogRecord> iter = logRecordBatch.records(readContext)) {
            assertThat(iter.hasNext()).isFalse();
        }
    }
}
