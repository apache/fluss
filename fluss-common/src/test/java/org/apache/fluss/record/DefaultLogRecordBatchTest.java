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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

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
    void testChangeTypeVectorRejectsNonDenseOffsets() throws Exception {
        MemoryLogRecords records =
                DataTestUtils.createRecordsWithoutBaseLogOffset(
                        TestData.DATA1_ROW_TYPE,
                        TestData.DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        LOG_MAGIC_VALUE_V2,
                        TestData.DATA1,
                        LogFormat.ARROW,
                        true);
        records.getMemorySegment()
                .putInt(records.getPosition() + lastOffsetDeltaOffset(LOG_MAGIC_VALUE_V2), 0);
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) records.batchIterator().next();

        assertThatThrownBy(() -> batch.withChangeTypeVector(new byte[TestData.DATA1.size()]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Expected dense offset delta matching record count");
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testWithChangeTypeVector(byte magic) throws Exception {
        MemoryLogRecords source =
                DataTestUtils.createRecordsWithoutBaseLogOffset(
                        TestData.DATA1_ROW_TYPE,
                        TestData.DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        magic,
                        TestData.DATA1.subList(0, 2),
                        LogFormat.ARROW,
                        true);
        DefaultLogRecordBatch original = (DefaultLogRecordBatch) source.batchIterator().next();
        byte[] changeTypes = {
            ChangeType.APPEND_ONLY.toByteValue(), ChangeType.DELETE.toByteValue()
        };
        DefaultLogRecordBatch batch =
                (DefaultLogRecordBatch)
                        original.withChangeTypeVector(changeTypes).batchIterator().next();
        batch.ensureValid();
        assertThat(original.isAppendOnly()).isTrue();
        assertThat(batch.isAppendOnly()).isFalse();
        assertThat(batch.magic()).isEqualTo(magic);
        try (LogRecordReadContext context =
                        createArrowReadContext(
                                TestData.DATA1_ROW_TYPE,
                                TestData.DEFAULT_SCHEMA_ID,
                                TestData.TEST_SCHEMA_GETTER);
                CloseableIterator<LogRecord> records = batch.records(context)) {
            assertThat(records.next().getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
            assertThat(records.next().getChangeType()).isEqualTo(ChangeType.DELETE);
            assertThat(records.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 1_000_000})
    void testChangeTypeVectorRejectsInvalidRecordsOffset(int statisticsLength) throws Exception {
        MemoryLogRecords records =
                DataTestUtils.createRecordsWithoutBaseLogOffset(
                        TestData.DATA1_ROW_TYPE,
                        TestData.DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        LOG_MAGIC_VALUE_V2,
                        TestData.DATA1.subList(0, 1),
                        LogFormat.ARROW,
                        true);
        records.getMemorySegment()
                .putInt(
                        records.getPosition() + statisticsLengthOffset(LOG_MAGIC_VALUE_V2),
                        statisticsLength);
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) records.batchIterator().next();
        assertThatThrownBy(
                        () ->
                                batch.withChangeTypeVector(
                                        new byte[] {ChangeType.APPEND_ONLY.toByteValue()}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid records data offset");
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testEmptyRecordBatchPreservesWriterStateAndConsumesOneOffset(byte magic) {
        short schemaId = TestData.DEFAULT_SCHEMA_ID;
        DefaultLogRecordBatch batch =
                (DefaultLogRecordBatch)
                        DefaultLogRecordBatch.emptyRecordBatch(magic, schemaId, 42L, 7)
                                .batchIterator()
                                .next();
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
