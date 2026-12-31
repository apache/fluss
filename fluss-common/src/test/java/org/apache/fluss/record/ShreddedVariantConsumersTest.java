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
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.PreAllocatedPagedOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.UnshadedArrowReadUtils;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Regression tests for consumers of batches with changing physical Variant layouts. */
class ShreddedVariantConsumersTest {
    private static final RowType ROW_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("v", DataTypes.VARIANT()),
                    DataTypes.FIELD("tail", DataTypes.INT()));
    private static final Variant VALUE = Variant.fromJson("{\"x\":7,\"extra\":[{},null]}");
    private static final int BUFFER_SIZE = 1024 * 1024;

    @TempDir private Path tempDir;

    static Stream<Arguments> formats() {
        List<Arguments> result = new ArrayList<>();
        for (ArrowCompressionType compression : ArrowCompressionType.values()) {
            for (boolean appendOnly : new boolean[] {true, false}) {
                for (byte magic : new byte[] {0, 1, 2}) {
                    result.add(Arguments.of(compression, appendOnly, magic));
                }
            }
        }
        return result.stream();
    }

    @ParameterizedTest
    @MethodSource("formats")
    void testServerProjectionAcrossPhysicalLayouts(
            ArrowCompressionType compression, boolean appendOnly, byte magic) throws Exception {
        ArrowCompressionInfo info = new ArrowCompressionInfo(compression, -1);
        TestingSchemaGetter getter = new TestingSchemaGetter(1, ROW_TYPE);
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                FileLogRecords file =
                        FileLogRecords.open(tempDir.resolve("layouts.log").toFile())) {
            for (Map<String, ShreddingSchema> layout : layouts()) {
                file.append(writeBatch(pool, info, layout, appendOnly, magic));
            }
            file.flush();
            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            for (int[] fields : new int[][] {{2}, {1}, {1, 2}, {0, 2}, {0, 1, 2}}) {
                projection.setCurrentProjection(1, getter, info, fields, Collections.emptyMap());
                FileLogInputStream.FileChannelLogRecordBatch first =
                        (FileLogInputStream.FileChannelLogRecordBatch)
                                file.batches().iterator().next();
                int firstSize = projection.projectRecordBatch(first).getBytesLength();
                assertThat(
                                projection
                                        .project(
                                                file.channel(),
                                                0,
                                                file.sizeInBytes(),
                                                firstSize - 1)
                                        .batches())
                        .isEmpty();
                assertThat(
                                projection
                                        .project(file.channel(), 0, file.sizeInBytes(), firstSize)
                                        .sizeInBytes())
                        .isEqualTo(firstSize);
                RowType projectedType = ROW_TYPE.project(fields);
                try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                projectedType, 1, getter, true)) {
                    for (boolean single : new boolean[] {false, true}) {
                        List<LogRecordBatch> batches = new ArrayList<>();
                        if (single) {
                            for (LogRecordBatch batch : file.batches()) {
                                new BytesViewLogRecords(
                                                projection.projectRecordBatch(
                                                        (FileLogInputStream
                                                                        .FileChannelLogRecordBatch)
                                                                batch))
                                        .batches()
                                        .forEach(batches::add);
                            }
                        } else {
                            projection
                                    .project(
                                            file.channel(),
                                            0,
                                            file.sizeInBytes(),
                                            Integer.MAX_VALUE)
                                    .batches()
                                    .forEach(batches::add);
                        }
                        assertThat(batches).hasSize(layouts().size());
                        for (LogRecordBatch batch : batches) {
                            try (CloseableIterator<LogRecord> records = batch.records(context)) {
                                LogRecord record = records.next();
                                assertRow(record.getRow(), fields);
                                assertThat(record.getChangeType())
                                        .isEqualTo(
                                                appendOnly
                                                        ? ChangeType.APPEND_ONLY
                                                        : ChangeType.INSERT);
                                assertThat(records.hasNext()).isFalse();
                            }
                            if (appendOnly) {
                                try (ArrowBatchData data = batch.loadArrowBatch(context)) {
                                    assertArrowRoot(
                                            data.getVectorSchemaRoot(), projectedType, fields);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testUnshadedReadsAndProjectsPhysicalSchema(ArrowCompressionType compression)
            throws Exception {
        ArrowCompressionInfo info = new ArrowCompressionInfo(compression, -1);
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                ROW_TYPE, 1, new TestingSchemaGetter(1, ROW_TYPE))) {
            for (Map<String, ShreddingSchema> layout : layouts()) {
                LogRecordBatch batch =
                        writeBatch(pool, info, layout, true, (byte) 2).batches().iterator().next();
                try (ArrowBatchData data = batch.loadArrowBatch(context)) {
                    assertArrowRoot(data.getVectorSchemaRoot(), ROW_TYPE, new int[] {0, 1, 2});
                    RowType reordered = ROW_TYPE.project(new int[] {2, 1});
                    try (org.apache.arrow.memory.BufferAllocator outputAllocator =
                                    data.getVectorSchemaRoot()
                                            .getVector(0)
                                            .getAllocator()
                                            .newChildAllocator("projection", 0, Long.MAX_VALUE);
                            org.apache.arrow.vector.VectorSchemaRoot output =
                                    UnshadedArrowReadUtils.projectVectorSchemaRoot(
                                            data.getVectorSchemaRoot(),
                                            ROW_TYPE,
                                            new int[] {2, 1},
                                            null,
                                            outputAllocator)) {
                        assertArrowRoot(output, reordered, new int[] {2, 1});
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testProjectionWithAddedColumn(ArrowCompressionType compression) throws Exception {
        ArrowCompressionInfo info = new ArrowCompressionInfo(compression, -1);
        Schema latest =
                Schema.newBuilder().fromRowType(ROW_TYPE).column("added", DataTypes.INT()).build();
        TestingSchemaGetter getter = new TestingSchemaGetter(1, ROW_TYPE);
        getter.updateLatestSchemaInfo(new SchemaInfo(latest, 2));
        TableInfo table =
                TableInfo.of(
                        TablePath.of("db", "shredded"),
                        1,
                        2,
                        TableDescriptor.builder()
                                .schema(latest)
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        "file:///unused",
                        0,
                        0);
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                FileLogRecords file =
                        FileLogRecords.open(tempDir.resolve("evolution.log").toFile())) {
            for (Map<String, ShreddingSchema> layout : layouts()) {
                file.append(writeBatch(pool, info, layout, true, (byte) 1));
            }
            file.flush();
            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            for (int[] fields : new int[][] {{3}, {3, 1, 2}, {1, 3}}) {
                Projection requested = Projection.of(fields);
                for (boolean remote : new boolean[] {false, true}) {
                    projection.setCurrentProjection(
                            1,
                            getter,
                            info,
                            requested.getProjectionInOrder(),
                            Collections.emptyMap());
                    LogRecords records =
                            remote
                                    ? file
                                    : projection.project(
                                            file.channel(),
                                            0,
                                            file.sizeInBytes(),
                                            Integer.MAX_VALUE);
                    try (LogRecordReadContext context =
                            LogRecordReadContext.createReadContext(
                                    table,
                                    remote,
                                    LogRecordReadContext.SchemaResolution.TARGET,
                                    requested,
                                    getter,
                                    null)) {
                        int count = 0;
                        for (LogRecordBatch batch : records.batches()) {
                            try (CloseableIterator<LogRecord> rows = batch.records(context)) {
                                InternalRow row = rows.next().getRow();
                                for (int i = 0; i < fields.length; i++) {
                                    Object value =
                                            context.getSelectedFieldGetters(batch.schemaId())[i]
                                                    .getFieldOrNull(row);
                                    assertThat(value)
                                            .isEqualTo(
                                                    fields[i] == 3
                                                            ? null
                                                            : fields[i] == 1 ? VALUE : 123);
                                }
                                assertThat(rows.hasNext()).isFalse();
                            }
                            try (ArrowBatchData data = batch.loadArrowBatch(context)) {
                                assertArrowRoot(
                                        data.getVectorSchemaRoot(),
                                        latest.getRowType().project(fields),
                                        fields);
                            }
                            count++;
                        }
                        assertThat(count).isEqualTo(layouts().size());
                    }
                }
            }
        }
    }

    private static List<Map<String, ShreddingSchema>> layouts() {
        return Arrays.asList(
                layout(DataTypes.TINYINT()),
                layout(DataTypes.STRING()),
                Collections.emptyMap(),
                layout(DataTypes.BIGINT()),
                layout(DataTypes.TINYINT()));
    }

    private static Map<String, ShreddingSchema> layout(org.apache.fluss.types.DataType type) {
        return Collections.singletonMap(
                "v",
                new ShreddingSchema("v", Collections.singletonList(new ShreddedField("x", type))));
    }

    private static MemoryLogRecords writeBatch(
            ArrowWriterPool pool,
            ArrowCompressionInfo compression,
            Map<String, ShreddingSchema> layout,
            boolean appendOnly,
            byte magic)
            throws Exception {
        ArrowWriter writer =
                pool.getOrCreateShreddedWriter(1, 1, BUFFER_SIZE, ROW_TYPE, compression, layout);
        byte[] storage = new byte[BUFFER_SIZE];
        PreAllocatedPagedOutputView output =
                new PreAllocatedPagedOutputView(
                        Collections.singletonList(MemorySegment.wrap(storage)));
        try (MemoryLogRecordsArrowBuilder builder =
                magic == LogRecordBatchFormat.LOG_MAGIC_VALUE_V1
                        ? MemoryLogRecordsArrowBuilder.builder(
                                1,
                                writer,
                                output,
                                appendOnly,
                                new LogRecordBatchStatisticsCollector(ROW_TYPE, new int[] {0, 2}))
                        : MemoryLogRecordsArrowBuilder.builder(
                                0L, magic, 1, writer, output, appendOnly)) {
            builder.append(
                    appendOnly ? ChangeType.APPEND_ONLY : ChangeType.INSERT,
                    GenericRow.of(42, VALUE, 123));
            return MemoryLogRecords.pointToBytesView(builder.build());
        }
    }

    private static void assertRow(InternalRow row, int[] fields) {
        assertThat(row.getFieldCount()).isEqualTo(fields.length);
        for (int i = 0; i < fields.length; i++) {
            if (fields[i] == 3) {
                assertThat(row.isNullAt(i)).isTrue();
            } else if (fields[i] == 1) {
                assertThat(row.getVariant(i)).isEqualTo(VALUE);
            } else {
                assertThat(row.getInt(i)).isEqualTo(fields[i] == 0 ? 42 : 123);
            }
        }
    }

    private static void assertArrowRoot(
            org.apache.arrow.vector.VectorSchemaRoot root, RowType rowType, int[] fields)
            throws Exception {
        assertThat(root.getSchema().getFields())
                .containsExactlyElementsOf(
                        root.getFieldVectors().stream()
                                .map(org.apache.arrow.vector.FieldVector::getField)
                                .collect(java.util.stream.Collectors.toList()));
        // Reconsume the returned Arrow schema and vectors together, rather than checking only
        // vector values: a logical schema attached to shredded vectors is not a valid batch.
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (org.apache.arrow.vector.ipc.WriteChannel channel =
                        new org.apache.arrow.vector.ipc.WriteChannel(Channels.newChannel(output));
                org.apache.arrow.vector.ipc.message.ArrowRecordBatch batch =
                        new org.apache.arrow.vector.VectorUnloader(root).getRecordBatch()) {
            org.apache.arrow.vector.types.pojo.Schema logical =
                    UnshadedArrowReadUtils.toArrowSchema(rowType);
            if (!root.getSchema().equals(logical)) {
                org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(
                        channel, root.getSchema());
            }
            org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(channel, batch);
        }
        byte[] bytes = output.toByteArray();
        try (RootAllocator allocator = new RootAllocator();
                ArrowReadPlan plan =
                        new ArrowReadPlan(
                                rowType,
                                null,
                                IntStream.range(0, fields.length).toArray(),
                                allocator)) {
            ArrowReader reader = plan.load(MemorySegment.wrap(bytes), 0, bytes.length);
            assertThat(reader.getRowCount()).isEqualTo(1);
            assertRow(reader.read(0), fields);
        }
    }
}
