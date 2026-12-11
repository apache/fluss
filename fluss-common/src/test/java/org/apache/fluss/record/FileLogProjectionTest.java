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

import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.compression.ArrowCompressionType;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.record.send.ByteBufWritableOutput;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.crc.Crc32C;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.stream.Stream;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.V0_RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.V1_RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.statisticsLengthOffset;
import static org.apache.fluss.record.LogRecordBatchStatisticsTestUtils.createLogRecordsWithStatistics;
import static org.apache.fluss.record.LogRecordReadContext.createArrowReadContext;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/** Tests for {@link FileLogProjection}. */
class FileLogProjectionTest {

    private @TempDir File tempDir;
    private TestingSchemaGetter testingSchemaGetter;

    @BeforeEach
    void beforeEach() {
        testingSchemaGetter = new TestingSchemaGetter(new SchemaInfo(TestData.DATA1_SCHEMA, 1));
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(TestData.DATA2_SCHEMA, 2));
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testDeduplicatedArrowBatchPreservesSlotsThroughProjection(byte magic) throws Exception {
        int schemaId = 2;
        long baseOffset = 100L;
        int[] columns = {0, 2};
        RowType rowType = TestData.DATA2_ROW_TYPE;
        List<Object[]> rows = TestData.DATA2.subList(0, 5);
        MemoryLogRecords original =
                createRecordsWithoutBaseLogOffset(
                        rowType, schemaId, baseOffset, 1234L, magic, rows, LogFormat.ARROW, true);
        if (magic >= LOG_MAGIC_VALUE_V1) {
            original = addStatisticsToAppendOnlyRecords(original, rowType, schemaId, rows);
        }
        DefaultLogRecordBatch source = (DefaultLogRecordBatch) original.batchIterator().next();
        byte append = ChangeType.APPEND_ONLY.toByteValue();
        byte delete = ChangeType.DELETE.toByteValue();
        byte[] changeTypes = {delete, append, delete, append, delete};
        MemoryLogRecords deduplicated = source.withChangeTypeVector(changeTypes);
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) deduplicated.batchIterator().next();
        assertThat(batch.magic()).isEqualTo(magic);
        batch.ensureValid();
        assertThat(batch.getStatisticsLength()).isZero();
        int headerSize = recordBatchHeaderSize(magic);
        int sourcePayloadOffset = headerSize + source.getStatisticsLength();
        byte[] sourcePayload = new byte[original.sizeInBytes() - sourcePayloadOffset];
        original.getMemorySegment()
                .get(original.getPosition() + sourcePayloadOffset, sourcePayload);
        byte[] deduplicatedPayload =
                new byte[deduplicated.sizeInBytes() - headerSize - changeTypes.length];
        deduplicated.getMemorySegment().get(headerSize + changeTypes.length, deduplicatedPayload);
        assertThat(deduplicatedPayload).isEqualTo(sourcePayload);

        try (FileLogRecords file = FileLogRecords.open(new File(tempDir, "deduplicated.log"));
                LogRecordReadContext fullContext =
                        createArrowReadContext(rowType, schemaId, testingSchemaGetter);
                LogRecordReadContext fileContext =
                        LogRecordReadContext.createReadContext(
                                TableInfo.of(
                                        TestData.DATA2_TABLE_PATH,
                                        TestData.DATA2_TABLE_ID,
                                        schemaId,
                                        TestData.DATA2_TABLE_DESCRIPTOR,
                                        TestData.DEFAULT_REMOTE_DATA_DIR,
                                        0L,
                                        0L),
                                true,
                                LogRecordReadContext.SchemaResolution.TARGET,
                                Projection.of(columns),
                                testingSchemaGetter,
                                null);
                LogRecordReadContext clientContext =
                        createArrowReadContext(
                                rowType.project(columns), schemaId, testingSchemaGetter, true)) {
            assertDeduplicatedCounts(batch);
            assertRowsWithChangeTypes(batch, fullContext);

            file.append(deduplicated);
            LogRecordBatch fileBatch =
                    new FileLogInputStream(file, 0, file.sizeInBytes()).nextBatch();
            assertThat(fileContext.getArrowReadPlan(schemaId).isProjected()).isTrue();
            assertDeduplicatedCounts(fileBatch);
            assertRowsWithChangeTypes(fileBatch, fileContext);
            fileBatch.ensureValid();
            assertDeduplicatedCounts(fileBatch);

            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            projection.setCurrentProjection(
                    1L, testingSchemaGetter, DEFAULT_COMPRESSION, columns, Collections.emptyMap());
            BytesViewLogRecords projected =
                    projection.project(file.channel(), 0, file.sizeInBytes(), Integer.MAX_VALUE);
            ByteBuf projectedBytes = Unpooled.buffer(projected.sizeInBytes());
            try {
                new ByteBufWritableOutput(projectedBytes).writeBytes(projected.getBytesView());
                byte[] projectedChangeTypes = new byte[changeTypes.length];
                projectedBytes.getBytes(headerSize, projectedChangeTypes);
                assertThat(projectedChangeTypes).isEqualTo(changeTypes);
            } finally {
                projectedBytes.release();
            }
            LogRecordBatch projectedBatch = projected.batches().iterator().next();
            assertDeduplicatedCounts(projectedBatch);
            assertRowsWithChangeTypes(projectedBatch, clientContext);
        }
    }

    private static MemoryLogRecords addStatisticsToAppendOnlyRecords(
            MemoryLogRecords original, RowType rowType, int schemaId, List<Object[]> rows)
            throws Exception {
        MemoryLogRecords statsRecords =
                createLogRecordsWithStatistics(rows, rowType, 100L, schemaId);
        DefaultLogRecordBatch statsBatch =
                (DefaultLogRecordBatch) statsRecords.batchIterator().next();
        int statsLength = statsBatch.getStatisticsLength();
        assertThat(statsLength).isPositive();
        byte magic = original.batchIterator().next().magic();
        int headerSize = recordBatchHeaderSize(magic);
        int size = original.sizeInBytes() + statsLength;
        MemorySegment result = MemorySegment.allocateHeapMemory(size);
        MemorySegment source = original.getMemorySegment();
        int position = original.getPosition();
        source.copyTo(position, result, 0, headerSize);
        statsRecords
                .getMemorySegment()
                .copyTo(
                        statsRecords.getPosition() + recordBatchHeaderSize(statsBatch.magic()),
                        result,
                        headerSize,
                        statsLength);
        source.copyTo(
                position + headerSize,
                result,
                headerSize + statsLength,
                original.sizeInBytes() - headerSize);
        result.putInt(statisticsLengthOffset(magic), statsLength);
        result.putInt(LENGTH_OFFSET, size - LOG_OVERHEAD);
        int schemaOffset = schemaIdOffset(magic);
        result.putInt(
                crcOffset(magic),
                (int) Crc32C.compute(result.wrap(0, size), schemaOffset, size - schemaOffset));
        MemoryLogRecords withStatistics = MemoryLogRecords.pointToMemory(result, 0, size);
        withStatistics.batchIterator().next().ensureValid();
        return withStatistics;
    }

    private static void assertDeduplicatedCounts(LogRecordBatch batch) {
        assertThat(batch.getRecordCount()).isEqualTo(5);
        assertThat(batch.nextLogOffset()).isEqualTo(105L);
    }

    private static void assertRowsWithChangeTypes(
            LogRecordBatch batch, LogRecordReadContext context) {
        try (CloseableIterator<LogRecord> records = batch.records(context)) {
            assertRow(records.next(), 100L, 1, ChangeType.DELETE);
            assertRow(records.next(), 101L, 2, ChangeType.APPEND_ONLY);
            assertRow(records.next(), 102L, 3, ChangeType.DELETE);
            assertRow(records.next(), 103L, 4, ChangeType.APPEND_ONLY);
            assertRow(records.next(), 104L, 5, ChangeType.DELETE);
            assertThat(records.hasNext()).isFalse();
            assertThatThrownBy(records::next).isInstanceOf(NoSuchElementException.class);
        }
    }

    private static void assertRow(LogRecord record, long offset, int value, ChangeType changeType) {
        assertThat(record.logOffset()).isEqualTo(offset);
        assertThat(record.timestamp()).isEqualTo(1234L);
        assertThat(record.getChangeType()).isEqualTo(changeType);
        assertThat(record.getRow().getInt(0)).isEqualTo(value);
    }

    @Test
    void testSetCurrentProjection() throws Exception {
        short schemaId = (short) 2;
        FileLogRecords recordsOfData2RowType =
                createFileLogRecords(
                        schemaId,
                        LOG_MAGIC_VALUE_V1,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2,
                        TestData.DATA2);

        ProjectionPushdownCache cache = new ProjectionPushdownCache();
        FileLogProjection projection = new FileLogProjection(cache);
        // get schema during running.
        doProjection(
                1L,
                schemaId,
                projection,
                recordsOfData2RowType,
                new int[] {0, 2},
                recordsOfData2RowType.sizeInBytes());
        assertThat(cache.projectionCache.size()).isEqualTo(1);
        FileLogProjection.ProjectionInfo info1 =
                cache.getProjectionInfo(1L, schemaId, new int[] {0, 2});
        assertThat(info1).isNotNull();
        assertThat(info1.nodesProjection.stream().toArray()).isEqualTo(new int[] {0, 2});
        // a int: [0,1] ; b string: [2,3,4] ; c string: [5,6,7]
        assertThat(info1.buffersProjection.stream().toArray()).isEqualTo(new int[] {0, 1, 5, 6, 7});

        doProjection(
                2L,
                schemaId,
                projection,
                recordsOfData2RowType,
                new int[] {1},
                recordsOfData2RowType.sizeInBytes());
        assertThat(cache.projectionCache.size()).isEqualTo(2);
        FileLogProjection.ProjectionInfo info2 =
                cache.getProjectionInfo(2L, schemaId, new int[] {1});
        assertThat(info2).isNotNull();
        assertThat(info2.nodesProjection.stream().toArray()).isEqualTo(new int[] {1});
        // a int: [0,1] ; b string: [2,3,4] ; c string: [5,6,7]
        assertThat(info2.buffersProjection.stream().toArray()).isEqualTo(new int[] {2, 3, 4});
    }

    @Test
    void testIllegalSetCurrentProjection() throws Exception {
        long tableId = 1L;
        short schemaId = (short) 2;
        FileLogRecords recordsOfData2RowType =
                createFileLogRecords(
                        schemaId,
                        LOG_MAGIC_VALUE_V1,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2,
                        TestData.DATA2);
        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        assertThatThrownBy(
                        () ->
                                doProjection(
                                        tableId,
                                        schemaId,
                                        projection,
                                        recordsOfData2RowType,
                                        new int[] {3},
                                        recordsOfData2RowType.sizeInBytes()))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessage("Projected fields [3] is out of bound for schema with 3 fields.");

        assertThatThrownBy(
                        () ->
                                doProjection(
                                        tableId,
                                        schemaId,
                                        projection,
                                        recordsOfData2RowType,
                                        new int[] {1, 0},
                                        recordsOfData2RowType.sizeInBytes()))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessage("The projection indexes should be in field order, but is [1, 0]");

        assertThatThrownBy(
                        () ->
                                doProjection(
                                        tableId,
                                        schemaId,
                                        projection,
                                        recordsOfData2RowType,
                                        new int[] {0, 0, 0},
                                        recordsOfData2RowType.sizeInBytes()))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessage(
                        "The projection indexes should not contain duplicated fields, but is [0, 0, 0]");
    }

    /**
     * When the client pushes down an empty column projection (selectedFieldPositions = []), e.g.
     * for {@code COUNT(*)} / {@code COUNT(1)} aggregations, the server should reject it eagerly
     * with a clear {@link InvalidColumnProjectionException} instead of failing with an internal
     * {@code IllegalStateException("Invalid metadata length")} that callers would retry
     * indefinitely.
     */
    @Test
    void testEmptyProjectionRejectsWithClearError() throws Exception {
        long tableId = 1L;
        short schemaId = (short) 2;
        FileLogRecords recordsOfData2RowType =
                createFileLogRecords(
                        schemaId,
                        LOG_MAGIC_VALUE_V1,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2,
                        TestData.DATA2);
        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());

        // Empty projection - emulates Spark COUNT(*)/COUNT(1) optimisation.
        assertThatThrownBy(
                        () ->
                                doProjection(
                                        tableId,
                                        schemaId,
                                        projection,
                                        recordsOfData2RowType,
                                        new int[] {},
                                        recordsOfData2RowType.sizeInBytes()))
                .isInstanceOf(InvalidColumnProjectionException.class)
                .hasMessageContaining("Empty projection is not supported");
    }

    @Test
    void testMissingHistoricalColumnUsesCachedLatestSchema() throws Exception {
        testingSchemaGetter =
                new TestingSchemaGetter(new SchemaInfo(TestData.DATA1_SCHEMA, 1)) {
                    @Override
                    public SchemaInfo refreshLatestSchemaInfo() {
                        throw new AssertionError(
                                "A column present in the cached latest schema must not trigger a refresh");
                    }
                };
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(TestData.DATA2_SCHEMA, 2));
        try (FileLogRecords records =
                createFileLogRecords(
                        1, LOG_MAGIC_VALUE_V1, TestData.DATA1_ROW_TYPE, TestData.DATA1)) {
            List<Object[]> rows =
                    doProjection(
                            1L,
                            2,
                            new FileLogProjection(new ProjectionPushdownCache()),
                            records,
                            new int[] {0, 2},
                            Integer.MAX_VALUE);
            assertThat(rows).hasSize(TestData.DATA1.size());
            for (Object[] row : rows) {
                assertThat(row[1]).isNull();
            }
        }
    }

    @Test
    void testProjectionOldDataWithNewSchema() throws Exception {
        // Currently, we only support add column at last.
        short schemaId = 1;
        try (FileLogRecords records =
                createFileLogRecords(
                        schemaId, LOG_MAGIC_VALUE_V1, TestData.DATA1_ROW_TYPE, TestData.DATA1)) {

            ProjectionPushdownCache cache = new ProjectionPushdownCache();
            FileLogProjection projection = new FileLogProjection(cache);
            assertThat(
                            doProjection(
                                    2L,
                                    2,
                                    projection,
                                    records,
                                    new int[] {1},
                                    records.sizeInBytes()))
                    .containsExactly(
                            new Object[] {"a"},
                            new Object[] {"b"},
                            new Object[] {"c"},
                            new Object[] {"d"},
                            new Object[] {"e"},
                            new Object[] {"f"},
                            new Object[] {"g"},
                            new Object[] {"h"},
                            new Object[] {"i"},
                            new Object[] {"j"});

            for (int[] fields :
                    new int[][] {new int[] {0, 2}, new int[] {2}, new int[] {0, 1, 2}}) {
                List<Object[]> expected = new ArrayList<>();
                for (Object[] oldRow : TestData.DATA1) {
                    Object[] row = new Object[fields.length];
                    for (int i = 0; i < fields.length; i++) {
                        row[i] = fields[i] < oldRow.length ? oldRow[fields[i]] : null;
                    }
                    expected.add(row);
                }
                assertEquals(
                        doProjection(1L, 2, projection, records, fields, Integer.MAX_VALUE),
                        expected);
            }
        }
    }

    static Stream<Arguments> schemaEvolutionArgs() {
        List<Arguments> args = new ArrayList<>();
        for (byte magic : new byte[] {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2}) {
            for (ArrowCompressionType compression : ArrowCompressionType.values()) {
                for (boolean appendOnly : new boolean[] {false, true}) {
                    args.add(Arguments.of(magic, compression, appendOnly));
                }
            }
        }
        return args.stream();
    }

    @ParameterizedTest
    @MethodSource("schemaEvolutionArgs")
    void testProjectionAcrossSchemaVersions(
            byte magic, ArrowCompressionType compressionType, boolean appendOnly) throws Exception {
        ArrowCompressionInfo compression =
                new ArrowCompressionInfo(
                        compressionType, compressionType == ArrowCompressionType.ZSTD ? 3 : -1);
        Schema latestSchema =
                Schema.newBuilder()
                        .fromRowType(TestData.DATA2_ROW_TYPE)
                        .column("d", DataTypes.INT())
                        .build();
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(latestSchema, 3));
        List<ChangeType> changes =
                appendOnly
                        ? Collections.nCopies(4, ChangeType.APPEND_ONLY)
                        : Arrays.asList(
                                ChangeType.INSERT,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.DELETE);
        try (FileLogRecords file = FileLogRecords.open(new File(tempDir, "evolution.log"))) {
            for (int schemaId = 1; schemaId <= 3; schemaId++) {
                List<Object[]> rows = new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    rows.add(Arrays.copyOf(new Object[] {i, "b", "c", i + 10}, schemaId + 1));
                }
                file.append(
                        createBasicMemoryLogRecords(
                                testingSchemaGetter.getSchema(schemaId).getRowType(),
                                schemaId,
                                (schemaId - 1) * 4L,
                                123L,
                                magic,
                                7L,
                                schemaId - 1,
                                changes,
                                rows,
                                LogFormat.ARROW,
                                compression,
                                appendOnly));
            }
            file.flush();
            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            for (int[] fields : new int[][] {{0, 2, 3}, {2, 3}, {3, 2, 0}, {3}, {1, 3}}) {
                Projection requested = Projection.of(fields);
                projection.setCurrentProjection(
                        1L,
                        testingSchemaGetter,
                        compression,
                        requested.getProjectionInOrder(),
                        Collections.emptyMap());
                TableInfo tableInfo =
                        TableInfo.of(
                                TablePath.of("db", "evolution"),
                                1L,
                                3,
                                TableDescriptor.builder()
                                        .schema(latestSchema)
                                        .distributedBy(1)
                                        .logFormat(LogFormat.ARROW)
                                        .build(),
                                "file:///unused",
                                0L,
                                0L);
                // Both fetch paths must preserve offsets, change types and batch schema IDs.
                for (boolean singleBatch : new boolean[] {false, true}) {
                    List<LogRecordBatch> batches = new ArrayList<>();
                    if (singleBatch) {
                        for (LogRecordBatch batch : file.batches()) {
                            LogRecords projected =
                                    new BytesViewLogRecords(
                                            projection.projectRecordBatch(
                                                    (FileLogInputStream.FileChannelLogRecordBatch)
                                                            batch));
                            projected.batches().forEach(batches::add);
                        }
                    } else {
                        projection
                                .project(file.channel(), 0, file.sizeInBytes(), Integer.MAX_VALUE)
                                .batches()
                                .forEach(batches::add);
                    }
                    assertThat(batches).hasSize(3);
                    try (LogRecordReadContext context =
                            LogRecordReadContext.createReadContext(
                                    tableInfo,
                                    false,
                                    LogRecordReadContext.SchemaResolution.TARGET,
                                    requested,
                                    testingSchemaGetter,
                                    null)) {
                        int schemaId = 1;
                        for (LogRecordBatch batch : batches) {
                            assertThat(batch.schemaId()).isEqualTo((short) schemaId);
                            int count = 0;
                            try (CloseableIterator<LogRecord> records = batch.records(context)) {
                                while (records.hasNext()) {
                                    LogRecord record = records.next();
                                    assertThat(record.logOffset())
                                            .isEqualTo((schemaId - 1) * 4L + count);
                                    assertThat(record.getChangeType())
                                            .isEqualTo(changes.get(count));
                                    InternalRow row = record.getRow();
                                    assertThat(row.getFieldCount()).isEqualTo(fields.length);
                                    for (int i = 0; i < fields.length; i++) {
                                        Object actual =
                                                context.getSelectedFieldGetters(schemaId)[i]
                                                        .getFieldOrNull(row);
                                        String expected =
                                                fields[i] >= schemaId + 1
                                                        ? null
                                                        : fields[i] == 1
                                                                ? "b"
                                                                : fields[i] == 2
                                                                        ? "c"
                                                                        : Integer.toString(
                                                                                fields[i] == 0
                                                                                        ? count
                                                                                        : count
                                                                                                + 10);
                                        assertThat(actual == null ? null : actual.toString())
                                                .isEqualTo(expected);
                                    }
                                    count++;
                                }
                            }
                            assertThat(count).isEqualTo(4);
                            // The wire layout only contains columns present in this schema.
                            final int storedFieldCount = schemaId + 1;
                            assertThat(context.getRowType(schemaId).getFieldCount())
                                    .isEqualTo(
                                            (int)
                                                    Arrays.stream(fields)
                                                            .filter(
                                                                    field ->
                                                                            field
                                                                                    < storedFieldCount)
                                                            .count());
                            if (appendOnly) {
                                try (ArrowBatchData arrow = batch.loadArrowBatch(context)) {
                                    assertThat(arrow.getRecordCount()).isEqualTo(4);
                                    assertThat(arrow.getBaseLogOffset())
                                            .isEqualTo((schemaId - 1) * 4L);
                                    assertThat(arrow.getVectorSchemaRoot().getFieldVectors())
                                            .hasSize(fields.length);
                                    for (int r = 0; r < 4; r++) {
                                        for (int c = 0; c < fields.length; c++) {
                                            Object actual =
                                                    arrow.getVectorSchemaRoot()
                                                            .getVector(c)
                                                            .getObject(r);
                                            Object expected =
                                                    fields[c] >= storedFieldCount
                                                            ? null
                                                            : fields[c] == 1
                                                                    ? "b"
                                                                    : fields[c] == 2
                                                                            ? "c"
                                                                            : Integer.toString(
                                                                                    fields[c] == 0
                                                                                            ? r
                                                                                            : r
                                                                                                    + 10);
                                            assertThat(actual == null ? null : actual.toString())
                                                    .isEqualTo(expected);
                                        }
                                    }
                                }
                            }
                            schemaId++;
                        }
                    }
                }
                assertThat(
                                projection
                                        .project(file.channel(), 0, file.sizeInBytes(), 64)
                                        .sizeInBytes())
                        .isZero();
            }
        }
    }

    @Test
    void testProjectionMissingNestedColumns() throws Exception {
        Schema latestSchema =
                Schema.newBuilder()
                        .fromRowType(TestData.DATA1_ROW_TYPE)
                        .column("nested", DataTypes.ROW(DataTypes.INT(), DataTypes.STRING()))
                        .column("array", DataTypes.ARRAY(DataTypes.INT()))
                        .column("map", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
                        .build();
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(latestSchema, 3));
        try (FileLogRecords file =
                createFileLogRecords(
                        1, LOG_MAGIC_VALUE_V2, TestData.DATA1_ROW_TYPE, TestData.DATA1)) {
            List<Object[]> result =
                    doProjection(
                            1L,
                            3,
                            new FileLogProjection(new ProjectionPushdownCache()),
                            file,
                            new int[] {0, 2, 3, 4},
                            Integer.MAX_VALUE);
            List<Object[]> expected = new ArrayList<>();
            for (Object[] row : TestData.DATA1) {
                expected.add(new Object[] {row[0], null, null, null});
            }
            assertEquals(result, expected);
        }
    }

    static Stream<Arguments> projectedFieldsArgs() {
        return Stream.of(
                Arguments.of((Object) new int[] {0}, LOG_MAGIC_VALUE_V0, (short) 1),
                Arguments.arguments((Object) new int[] {1}, LOG_MAGIC_VALUE_V0, (short) 1),
                Arguments.arguments((Object) new int[] {0, 1}, LOG_MAGIC_VALUE_V0, (short) 1),
                Arguments.of((Object) new int[] {0}, LOG_MAGIC_VALUE_V1, (short) 1),
                Arguments.arguments((Object) new int[] {1}, LOG_MAGIC_VALUE_V1, (short) 1),
                Arguments.arguments((Object) new int[] {0, 1}, LOG_MAGIC_VALUE_V1, (short) 1),
                Arguments.of((Object) new int[] {0}, LOG_MAGIC_VALUE_V0, (short) 2),
                Arguments.arguments((Object) new int[] {1}, LOG_MAGIC_VALUE_V0, (short) 2),
                Arguments.arguments((Object) new int[] {0, 1}, LOG_MAGIC_VALUE_V0, (short) 2),
                Arguments.of((Object) new int[] {0}, LOG_MAGIC_VALUE_V1, (short) 2),
                Arguments.arguments((Object) new int[] {1}, LOG_MAGIC_VALUE_V1, (short) 2),
                Arguments.arguments((Object) new int[] {0, 1}, LOG_MAGIC_VALUE_V1, (short) 2));
    }

    @ParameterizedTest
    @MethodSource("projectedFieldsArgs")
    void testProject(int[] projectedFields, byte recordBatchMagic, short schemaId)
            throws Exception {
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(TestData.DATA1_SCHEMA, schemaId));
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        schemaId,
                        recordBatchMagic,
                        TestData.DATA1_ROW_TYPE,
                        TestData.DATA1,
                        TestData.ANOTHER_DATA1);
        List<Object[]> results =
                doProjection(
                        1L,
                        schemaId,
                        new FileLogProjection(new ProjectionPushdownCache()),
                        fileLogRecords,
                        projectedFields,
                        Integer.MAX_VALUE);
        List<Object[]> allData = new ArrayList<>();
        allData.addAll(TestData.DATA1);
        allData.addAll(TestData.ANOTHER_DATA1);
        List<Object[]> expected = new ArrayList<>();
        assertThat(results.size()).isEqualTo(allData.size());
        for (Object[] data : allData) {
            Object[] objs = new Object[projectedFields.length];
            for (int j = 0; j < projectedFields.length; j++) {
                objs[j] = data[projectedFields[j]];
            }
            expected.add(objs);
        }
        assertEquals(results, expected);
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1})
    void testIllegalByteOrder(byte recordBatchMagic) throws Exception {
        final FileLogRecords fileLogRecords =
                createFileLogRecords(
                        recordBatchMagic,
                        TestData.DATA1_ROW_TYPE,
                        TestData.DATA1,
                        TestData.ANOTHER_DATA1);
        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        // overwrite the wrong decoding byte order endian
        projection.getLogHeaderBuffer().order(ByteOrder.BIG_ENDIAN);
        assertThatThrownBy(
                        () ->
                                doProjection(
                                        projection,
                                        fileLogRecords,
                                        new int[] {0, 1},
                                        Integer.MAX_VALUE))
                .isInstanceOf(SchemaNotExistException.class);

        // The BIG_ENDIAN of schema will be read as 256 wronly. In this case, we use 256 to skip it.
        short schemaId = 256;
        testingSchemaGetter.updateLatestSchemaInfo(new SchemaInfo(TestData.DATA2_SCHEMA, schemaId));
        final FileLogRecords fileLogRecords2 =
                createFileLogRecords(
                        schemaId,
                        recordBatchMagic,
                        TestData.DATA1_ROW_TYPE,
                        TestData.DATA1,
                        TestData.ANOTHER_DATA1);

        assertThatThrownBy(
                        () ->
                                doProjection(
                                        1L,
                                        schemaId,
                                        projection,
                                        fileLogRecords2,
                                        new int[] {0, 1},
                                        Integer.MAX_VALUE))
                .isInstanceOf(EOFException.class)
                .hasMessageContaining("Failed to read `arrow header` from file channel");
        fileLogRecords2.close();
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1})
    void testProjectSizeLimited(byte recordBatchMagic) throws Exception {
        List<Object[]> allData = new ArrayList<>();
        allData.addAll(TestData.DATA1);
        allData.addAll(TestData.ANOTHER_DATA1);
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        recordBatchMagic,
                        TestData.DATA1_ROW_TYPE,
                        TestData.DATA1,
                        TestData.ANOTHER_DATA1);
        int totalSize = fileLogRecords.sizeInBytes();
        boolean hasEmpty = false;
        boolean hasHalf = false;
        boolean hasFull = false;
        for (int i = 4; i >= 1; i--) {
            int maxBytes = totalSize / i;
            List<Object[]> results =
                    doProjection(
                            new FileLogProjection(new ProjectionPushdownCache()),
                            fileLogRecords,
                            new int[] {0, 1},
                            maxBytes);
            if (results.isEmpty()) {
                hasEmpty = true;
            } else if (results.size() == TestData.DATA1.size()) {
                hasHalf = true;
                assertEquals(results, TestData.DATA1);
            } else if (results.size() == allData.size()) {
                hasFull = true;
                assertEquals(results, allData);
            } else {
                fail("Unexpected result size: " + results.size());
            }
        }
        assertThat(hasEmpty).isTrue();
        assertThat(hasHalf).isTrue();
        assertThat(hasFull).isTrue();
    }

    @Test
    void testReadLogHeaderFullyOrFail() throws Exception {
        ByteBuffer logHeaderBuffer = ByteBuffer.allocate(V1_RECORD_BATCH_HEADER_SIZE);

        // only V1 log header, should read fully
        try (FileLogRecords fileLogRecords =
                createFileWithLogHeader(LOG_MAGIC_VALUE_V1, V1_RECORD_BATCH_HEADER_SIZE)) {
            FileLogProjection.readLogHeaderFullyOrFail(
                    fileLogRecords.channel(), logHeaderBuffer, 0);
            assertThat(logHeaderBuffer.hasRemaining()).isFalse();
        }

        // V1 log header with data, should read fully
        try (FileLogRecords fileLogRecords = createFileWithLogHeader(LOG_MAGIC_VALUE_V1, 100)) {
            logHeaderBuffer.rewind();
            FileLogProjection.readLogHeaderFullyOrFail(
                    fileLogRecords.channel(), logHeaderBuffer, 0);
            assertThat(logHeaderBuffer.hasRemaining()).isFalse();
        }

        // only v0 log header, should only read 48 bytes
        try (FileLogRecords fileLogRecords =
                createFileWithLogHeader(LOG_MAGIC_VALUE_V0, V0_RECORD_BATCH_HEADER_SIZE)) {
            logHeaderBuffer.rewind();
            FileLogProjection.readLogHeaderFullyOrFail(
                    fileLogRecords.channel(), logHeaderBuffer, 0);
            assertThat(logHeaderBuffer.hasRemaining()).isTrue();
            assertThat(logHeaderBuffer.position()).isEqualTo(V0_RECORD_BATCH_HEADER_SIZE);
        }

        // v0 log header with data, should read fully
        try (FileLogRecords fileLogRecords = createFileWithLogHeader(LOG_MAGIC_VALUE_V0, 100)) {
            logHeaderBuffer.rewind();
            FileLogProjection.readLogHeaderFullyOrFail(
                    fileLogRecords.channel(), logHeaderBuffer, 0);
            assertThat(logHeaderBuffer.hasRemaining()).isFalse();
        }

        // v1 log header incomplete, should throw exception
        try (FileLogRecords fileLogRecords =
                createFileWithLogHeader(LOG_MAGIC_VALUE_V1, V0_RECORD_BATCH_HEADER_SIZE)) {
            logHeaderBuffer.rewind();
            assertThatThrownBy(
                            () ->
                                    FileLogProjection.readLogHeaderFullyOrFail(
                                            fileLogRecords.channel(), logHeaderBuffer, 0),
                            "Should throw exception if the log header is incomplete")
                    .isInstanceOf(EOFException.class)
                    .hasMessageContaining(
                            "Expected to read 52 bytes, but reached end of file after reading 48 bytes.");
        }

        // v0 log header incomplete, should throw exception
        try (FileLogRecords fileLogRecords =
                createFileWithLogHeader(LOG_MAGIC_VALUE_V0, V0_RECORD_BATCH_HEADER_SIZE - 1)) {
            logHeaderBuffer.rewind();
            assertThatThrownBy(
                            () ->
                                    FileLogProjection.readLogHeaderFullyOrFail(
                                            fileLogRecords.channel(), logHeaderBuffer, 0),
                            "Should throw exception if the log header is incomplete")
                    .isInstanceOf(EOFException.class)
                    .hasMessageContaining(
                            "Expected to read 48 bytes, but reached end of file after reading 47 bytes.");
        }
    }

    private FileLogRecords createFileWithLogHeader(byte magic, int length) throws Exception {
        ByteBuffer buffer = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
        buffer.position(MAGIC_OFFSET);
        buffer.put(magic);
        buffer.position(length);
        buffer.flip();
        File file = new File(tempDir, UUID.randomUUID() + ".log");
        FileLogRecords fileLogRecords = FileLogRecords.open(file);
        fileLogRecords.channel().write(buffer);
        fileLogRecords.flush();
        return fileLogRecords;
    }

    @SafeVarargs
    final FileLogRecords createFileLogRecords(
            byte recordBatchMagic, RowType rowType, List<Object[]>... inputs) throws Exception {
        return createFileLogRecords(DEFAULT_SCHEMA_ID, recordBatchMagic, rowType, inputs);
    }

    @SafeVarargs
    final FileLogRecords createFileLogRecords(
            int schemaId, byte recordBatchMagic, RowType rowType, List<Object[]>... inputs)
            throws Exception {
        FileLogRecords fileLogRecords = FileLogRecords.open(new File(tempDir, "test.tmp"));
        long offsetBase = 0L;
        for (List<Object[]> input : inputs) {
            fileLogRecords.append(
                    createRecordsWithoutBaseLogOffset(
                            rowType,
                            schemaId,
                            offsetBase,
                            System.currentTimeMillis(),
                            recordBatchMagic,
                            input,
                            LogFormat.ARROW));
            offsetBase += input.size();
        }
        fileLogRecords.flush();
        return fileLogRecords;
    }

    private List<Object[]> doProjection(
            FileLogProjection projection,
            FileLogRecords fileLogRecords,
            int[] projectedFields,
            int fetchMaxBytes)
            throws Exception {
        return doProjection(
                1L, DEFAULT_SCHEMA_ID, projection, fileLogRecords, projectedFields, fetchMaxBytes);
    }

    private List<Object[]> doProjection(
            long tableId,
            int schemaId,
            FileLogProjection projection,
            FileLogRecords fileLogRecords,
            int[] projectedFields,
            int fetchMaxBytes)
            throws Exception {
        projection.setCurrentProjection(
                tableId,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                projectedFields,
                Collections.emptyMap());
        LogRecords project =
                projection.project(
                        fileLogRecords.channel(), 0, fileLogRecords.sizeInBytes(), fetchMaxBytes);
        assertThat(project.sizeInBytes()).isLessThanOrEqualTo(fetchMaxBytes);
        RowType rowType = testingSchemaGetter.getSchema(schemaId).getRowType();
        RowType projectedType = rowType.project(projectedFields);
        List<Object[]> results = new ArrayList<>();
        long expectedOffset = 0L;
        try (LogRecordReadContext context =
                createArrowReadContext(projectedType, schemaId, testingSchemaGetter, true)) {
            for (LogRecordBatch batch : project.batches()) {
                try (CloseableIterator<LogRecord> records = batch.records(context)) {
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        assertThat(record.logOffset()).isEqualTo(expectedOffset);
                        assertThat(record.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
                        InternalRow row = record.getRow();
                        assertThat(row.getFieldCount()).isEqualTo(projectedFields.length);
                        Object[] objs = new Object[projectedFields.length];
                        for (int i = 0; i < projectedFields.length; i++) {
                            if (row.isNullAt(i)) {
                                objs[i] = null;
                                continue;
                            }
                            switch (projectedType.getTypeAt(i).getTypeRoot()) {
                                case INTEGER:
                                    objs[i] = row.getInt(i);
                                    break;
                                case STRING:
                                    objs[i] = row.getString(i).toString();
                                    break;
                                default:
                                    throw new IllegalArgumentException(
                                            "Unsupported type: " + projectedType.getTypeAt(i));
                            }
                        }
                        results.add(objs);
                        expectedOffset++;
                    }
                }
            }
        }
        return results;
    }

    private static void assertEquals(List<Object[]> actual, List<Object[]> expected) {
        assertThat(actual.size()).isEqualTo(expected.size());
        for (int i = 0; i < actual.size(); i++) {
            assertThat(actual.get(i)).isEqualTo(expected.get(i));
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatch(byte recordBatchMagic) throws Exception {
        // Use schemaId=2 which corresponds to DATA2_SCHEMA (3 columns) in testingSchemaGetter
        int schemaIdForData2 = 2;

        // Create test data with multiple batches
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        schemaIdForData2,
                        recordBatchMagic,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2,
                        TestData.DATA2); // Use DATA2 which has 3 columns: a(int), b(string),
        // c(string)

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0, 2},
                Collections.emptyMap()); // Project columns a and c

        // Get the first batch
        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();

        // Perform projection
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        // Verify the projected bytes are not empty
        assertThat(projectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify the projected data by reading it back
        LogRecords projectedRecords = new BytesViewLogRecords(projectedBytes);
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {0, 2});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, schemaIdForData2, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        // Verify projected row has correct number of fields
                        assertThat(row.getFieldCount()).isEqualTo(2);

                        // Verify the projected fields contain correct data
                        assertThat(row.getInt(0))
                                .isEqualTo(TestData.DATA2.get(recordCount)[0]); // column a
                        assertThat(row.getString(1).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[2]); // column c

                        recordCount++;
                    }
                    // Verify we got all records from the original batch
                    assertThat(recordCount).isEqualTo(TestData.DATA2.size());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatchEmptyBatch(byte recordBatchMagic) throws Exception {
        // Create an empty batch (this would be a CDC batch with no records)
        FileLogRecords fileLogRecords = FileLogRecords.open(new File(tempDir, "empty.tmp"));

        // Create an empty memory log records
        MemoryLogRecords emptyRecords =
                createRecordsWithoutBaseLogOffset(
                        TestData.DATA1_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0L,
                        System.currentTimeMillis(),
                        recordBatchMagic,
                        new ArrayList<>(), // Empty data
                        LogFormat.ARROW);

        fileLogRecords.append(emptyRecords);
        fileLogRecords.flush();

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0},
                Collections.emptyMap());

        // Get the batch (should be empty)
        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();

        // Perform projection on empty batch
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        // Should return empty bytes for empty batch
        assertThat(projectedBytes.getBytesLength()).isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatchSingleColumn(byte recordBatchMagic) throws Exception {
        // Use schemaId=2 which corresponds to DATA2_SCHEMA (3 columns) in testingSchemaGetter
        int schemaIdForData2 = 2;

        // Test projection to single column
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        schemaIdForData2,
                        recordBatchMagic,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2);

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {1},
                Collections.emptyMap()); // Project only column b

        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        assertThat(projectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify single column projection
        LogRecords projectedRecords = new BytesViewLogRecords(projectedBytes);
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {1});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, schemaIdForData2, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        assertThat(row.getFieldCount()).isEqualTo(1);
                        assertThat(row.getString(0).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[1]); // column b

                        recordCount++;
                    }
                    assertThat(recordCount).isEqualTo(TestData.DATA2.size());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatchAllColumns(byte recordBatchMagic) throws Exception {
        // Use schemaId=2 which corresponds to DATA2_SCHEMA (3 columns) in testingSchemaGetter
        int schemaIdForData2 = 2;

        // Test projection to all columns (should be equivalent to no projection)
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        schemaIdForData2,
                        recordBatchMagic,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2);

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0, 1, 2},
                Collections.emptyMap()); // Project all columns

        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        assertThat(projectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify all columns projection
        LogRecords projectedRecords = new BytesViewLogRecords(projectedBytes);
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {0, 1, 2});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, schemaIdForData2, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        assertThat(row.getFieldCount()).isEqualTo(3);
                        assertThat(row.getInt(0))
                                .isEqualTo(TestData.DATA2.get(recordCount)[0]); // column a
                        assertThat(row.getString(1).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[1]); // column b
                        assertThat(row.getString(2).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[2]); // column c

                        recordCount++;
                    }
                    assertThat(recordCount).isEqualTo(TestData.DATA2.size());
                }
            }
        }
    }

    @Test
    void testProjectRecordBatchNoProjectionSet() throws Exception {
        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());

        // Create a file with actual data so we can get a valid batch
        FileLogRecords fileLogRecords =
                createFileLogRecords(LOG_MAGIC_VALUE_V2, TestData.DATA2_ROW_TYPE, TestData.DATA2);
        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();

        // Should throw exception when no projection is set
        // getOrCreateProjectionInfo returns null because no projection has been registered,
        // causing a NullPointerException downstream. This is an implementation detail —
        // the key contract is that calling projectRecordBatch without setting a projection fails.
        assertThatThrownBy(() -> projection.projectRecordBatch(batch))
                .isInstanceOf(Exception.class);
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0, LOG_MAGIC_VALUE_V1, LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatchMultipleBatches(byte recordBatchMagic) throws Exception {
        // Test projection across multiple batches
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        recordBatchMagic,
                        TestData.DATA1_ROW_TYPE,
                        TestData.DATA1,
                        TestData.ANOTHER_DATA1);

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0},
                Collections.emptyMap()); // Project only column a

        // Test projection on first batch
        FileLogInputStream.FileChannelLogRecordBatch firstBatch =
                fileLogRecords.batchIterator(0, -1).next();
        BytesView firstProjectedBytes = projection.projectRecordBatch(firstBatch);
        assertThat(firstProjectedBytes.getBytesLength()).isGreaterThan(0);

        // Test projection on second batch
        FileLogInputStream.FileChannelLogRecordBatch secondBatch =
                fileLogRecords
                        .batchIterator(firstBatch.position() + firstBatch.sizeInBytes(), -1)
                        .next();
        BytesView secondProjectedBytes = projection.projectRecordBatch(secondBatch);
        assertThat(secondProjectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify both projections work correctly
        LogRecords firstProjectedRecords = new BytesViewLogRecords(firstProjectedBytes);
        LogRecords secondProjectedRecords = new BytesViewLogRecords(secondProjectedBytes);
        RowType projectedType = TestData.DATA1_ROW_TYPE.project(new int[] {0});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, DEFAULT_SCHEMA_ID, testingSchemaGetter, true)) {
            // Verify first batch
            int firstBatchCount = 0;
            for (LogRecordBatch projectedBatch : firstProjectedRecords.batches()) {
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();
                        assertThat(row.getInt(0)).isEqualTo(TestData.DATA1.get(firstBatchCount)[0]);
                        firstBatchCount++;
                    }
                }
            }
            assertThat(firstBatchCount).isEqualTo(TestData.DATA1.size());

            // Verify second batch
            int secondBatchCount = 0;
            for (LogRecordBatch projectedBatch : secondProjectedRecords.batches()) {
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();
                        assertThat(row.getInt(0))
                                .isEqualTo(TestData.ANOTHER_DATA1.get(secondBatchCount)[0]);
                        secondBatchCount++;
                    }
                }
            }
            assertThat(secondBatchCount).isEqualTo(TestData.ANOTHER_DATA1.size());
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V2})
    void testProjectRecordBatchStatisticsClearing(byte recordBatchMagic) throws Exception {
        // Test that statistics are properly cleared during projection for V2+ versions
        FileLogRecords fileLogRecords =
                createFileLogRecords(recordBatchMagic, TestData.DATA2_ROW_TYPE, TestData.DATA2);

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0, 1},
                Collections.emptyMap()); // Project columns a and b

        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        assertThat(projectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify the projected batch has statistics cleared
        LogRecords projectedRecords = new BytesViewLogRecords(projectedBytes);
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {0, 1});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, DEFAULT_SCHEMA_ID, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                // Verify that statistics are not available in projected batch
                assertThat(projectedBatch.getStatistics(context)).isEmpty();

                // Verify the projected data is correct
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        assertThat(row.getFieldCount()).isEqualTo(2);
                        assertThat(row.getInt(0))
                                .isEqualTo(TestData.DATA2.get(recordCount)[0]); // column a
                        assertThat(row.getString(1).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[1]); // column b

                        recordCount++;
                    }
                    assertThat(recordCount).isEqualTo(TestData.DATA2.size());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V0})
    void testProjectRecordBatchNoStatisticsClearing(byte recordBatchMagic) throws Exception {
        // Test that statistics clearing only happens for V1+ versions (V0 has no statistics)
        FileLogRecords fileLogRecords =
                createFileLogRecords(recordBatchMagic, TestData.DATA2_ROW_TYPE, TestData.DATA2);

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0, 1},
                Collections.emptyMap()); // Project columns a and b

        FileLogInputStream.FileChannelLogRecordBatch batch =
                fileLogRecords.batchIterator(0, -1).next();
        BytesView projectedBytes = projection.projectRecordBatch(batch);

        assertThat(projectedBytes.getBytesLength()).isGreaterThan(0);

        // Verify the projected batch for V0/V1 versions (no statistics to clear)
        LogRecords projectedRecords = new BytesViewLogRecords(projectedBytes);
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {0, 1});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, DEFAULT_SCHEMA_ID, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                // For V0/V1, statistics should be 0 (not supported)
                assertThat(projectedBatch.getStatistics(context)).isEmpty();

                // Verify the projected data is correct
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        assertThat(row.getFieldCount()).isEqualTo(2);
                        assertThat(row.getInt(0))
                                .isEqualTo(TestData.DATA2.get(recordCount)[0]); // column a
                        assertThat(row.getString(1).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[1]); // column b

                        recordCount++;
                    }
                    assertThat(recordCount).isEqualTo(TestData.DATA2.size());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {LOG_MAGIC_VALUE_V2})
    void testProjectStatisticsClearing(byte recordBatchMagic) throws Exception {
        // Use schemaId=2 which corresponds to DATA2_SCHEMA (3 columns) in testingSchemaGetter
        int schemaIdForData2 = 2;

        // Test that statistics are properly cleared during project() method for V2+ versions
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        schemaIdForData2,
                        recordBatchMagic,
                        TestData.DATA2_ROW_TYPE,
                        TestData.DATA2,
                        TestData.DATA2); // Multiple batches

        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        projection.setCurrentProjection(
                1L,
                testingSchemaGetter,
                DEFAULT_COMPRESSION,
                new int[] {0, 2},
                Collections.emptyMap()); // Project columns a and c

        // Use project() method instead of projectRecordBatch()
        BytesViewLogRecords projectedRecords =
                projection.project(
                        fileLogRecords.channel(),
                        0,
                        fileLogRecords.sizeInBytes(),
                        Integer.MAX_VALUE);

        assertThat(projectedRecords.sizeInBytes()).isGreaterThan(0);

        // Verify all projected batches have statistics cleared
        RowType projectedType = TestData.DATA2_ROW_TYPE.project(new int[] {0, 2});

        try (LogRecordReadContext context =
                createArrowReadContext(
                        projectedType, schemaIdForData2, testingSchemaGetter, true)) {
            for (LogRecordBatch projectedBatch : projectedRecords.batches()) {
                // Verify that statistics are not available in projected batch
                assertThat(projectedBatch.getStatistics(context)).isEmpty();

                // Verify the projected data is correct
                try (CloseableIterator<LogRecord> records = projectedBatch.records(context)) {
                    int recordCount = 0;
                    while (records.hasNext()) {
                        LogRecord record = records.next();
                        InternalRow row = record.getRow();

                        assertThat(row.getFieldCount()).isEqualTo(2);
                        // Verify projected columns contain correct data (columns a and c)
                        assertThat(row.getInt(0)).isEqualTo(TestData.DATA2.get(recordCount)[0]);
                        assertThat(row.getString(1).toString())
                                .isEqualTo(TestData.DATA2.get(recordCount)[2]);
                        recordCount++;
                    }
                }
            }
        }
    }
}
