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

import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.row.TestInternalRowGenerator;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.crc.Crc32C;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DefaultLogRecordBatch}. */
public class DefaultLogRecordBatchTest extends LogTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSystemTrailerKeepsNativeDataAndOffsets(boolean arrow) throws Exception {
        LogFormat format = arrow ? LogFormat.ARROW : LogFormat.COMPACTED;
        byte[] state = new byte[] {99};
        for (boolean empty : new boolean[] {false, true}) {
            MemoryLogRecords records =
                    DataTestUtils.createMemoryLogRecordsWithSystemState(
                            baseRowType,
                            schemaId,
                            empty
                                    ? Collections.emptyList()
                                    : Collections.singletonList(new Object[] {1, "a"}),
                            format,
                            1,
                            state,
                            false);
            LogRecordBatch batch = records.batches().iterator().next();
            batch.ensureValid();
            assertThat(batch.getRecordCount()).isEqualTo(empty ? 0 : 1);
            assertThat(batch.nextLogOffset()).isEqualTo(empty ? 1L : 2L);
            assertThat(batch.systemStateBytes()).isEqualTo(state);
            try (LogRecordReadContext context =
                            arrow
                                    ? LogRecordReadContext.createArrowReadContext(
                                            baseRowType, schemaId, TestData.TEST_SCHEMA_GETTER)
                                    : LogRecordReadContext.createCompactedRowReadContext(
                                            baseRowType, schemaId, TestData.TEST_SCHEMA_GETTER);
                    CloseableIterator<LogRecord> iter = batch.records(context)) {
                if (!empty) {
                    assertThat(iter.next().getRow().getInt(0)).isEqualTo(1);
                }
                assertThat(iter.hasNext()).isFalse();
            }
            int lastByte = records.sizeInBytes() - 1;
            records.getMemorySegment()
                    .put(lastByte, (byte) (records.getMemorySegment().get(lastByte) ^ 1));
            assertThatThrownBy(batch::ensureValid).isInstanceOf(CorruptMessageException.class);
        }
    }

    @ParameterizedTest
    @CsvSource({"-1,0,0", "1000,0,0", "12,-1,0", "12,0,-1", "12,2,0"})
    void testInvalidSystemTrailerLength(int length, int recordCount, int lastDelta)
            throws Exception {
        MemoryLogRecordsCompactedBuilder builder =
                MemoryLogRecordsCompactedBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(128),
                        false,
                        LogRecordBatchFormat.LOG_MAGIC_VALUE_V3);
        byte[] state =
                ByteBuffer.allocate(12)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .putInt(1)
                        .putLong(0L)
                        .array();
        builder.setSystemState(1, state);
        int pendingSize = builder.getSizeInBytes();
        MemoryLogRecords records = MemoryLogRecords.pointToBytesView(builder.build());
        assertThat(records.sizeInBytes()).isEqualTo(pendingSize);
        builder.resetWriterState(4L, 1);
        MemoryLogRecords rebuilt = MemoryLogRecords.pointToBytesView(builder.build());
        assertThat(rebuilt.sizeInBytes()).isEqualTo(pendingSize);
        assertThat(rebuilt.batches().iterator().next().systemStateBytes()).isEqualTo(state);
        records.getMemorySegment()
                .putInt(LogRecordBatchFormat.V3_SYSTEM_STATE_LENGTH_OFFSET, length);
        records.getMemorySegment()
                .putInt(
                        LogRecordBatchFormat.recordsCountOffset(
                                LogRecordBatchFormat.LOG_MAGIC_VALUE_V3),
                        recordCount);
        records.getMemorySegment()
                .putInt(
                        LogRecordBatchFormat.lastOffsetDeltaOffset(
                                LogRecordBatchFormat.LOG_MAGIC_VALUE_V3),
                        lastDelta);
        int start = LogRecordBatchFormat.schemaIdOffset(LogRecordBatchFormat.LOG_MAGIC_VALUE_V3);
        records.getMemorySegment()
                .putInt(
                        LogRecordBatchFormat.crcOffset(LogRecordBatchFormat.LOG_MAGIC_VALUE_V3),
                        (int)
                                Crc32C.compute(
                                        records.getMemorySegment().wrap(0, records.sizeInBytes()),
                                        start,
                                        records.sizeInBytes() - start));
        assertThatThrownBy(() -> records.batches().iterator().next().ensureValid())
                .isInstanceOf(CorruptMessageException.class);
        builder.close();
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
