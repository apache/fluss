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
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.MessageHeader;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.RecordBatch;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BigIntVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarBinaryVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.MessageMetadataResult;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Field;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.ShreddingSchemaInferrer;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantStatisticsCollector;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.ArrowUtils;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.ByteBufferReadableChannel;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.compression.ArrowCompressionInfo.NO_COMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests shredded storage through real IPC and cached log batch readers. */
class ShreddedVariantRoundTripTest {
    private static final int BUFFER_SIZE = 4 * 1024 * 1024;
    private static final RowType VARIANT_ROW_TYPE =
            DataTypes.ROW(DataTypes.FIELD("v", DataTypes.VARIANT()));
    private static final RowType ROW_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("v", DataTypes.VARIANT()),
                    DataTypes.FIELD("tail", DataTypes.INT()));
    @TempDir private Path tempDir;

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testConsecutiveLayoutsAndWriterReuse(ArrowCompressionType compression) throws Exception {
        ArrowCompressionInfo info = new ArrowCompressionInfo(compression, -1);
        List<Map<String, ShreddingSchema>> layouts =
                Arrays.asList(
                        layout("x", DataTypes.TINYINT()), layout("x", DataTypes.TINYINT()),
                        layout("x", DataTypes.STRING()), Collections.emptyMap(),
                        layout("x", DataTypes.BIGINT()), layout("x", DataTypes.TINYINT()));
        List<Variant> values =
                Arrays.asList(
                        Variant.fromJson("{\"x\":1,\"nested\":{\"x\":[1,null,{}]}}"),
                        Variant.fromJson("{\"x\":null}"),
                        Variant.fromJson("{}"),
                        null,
                        Variant.fromJson("{\"other\":false}"),
                        Variant.fromJson("{\"x\":\"text\",\"a\":[1,2]}"),
                        Variant.fromJson("[]"),
                        Variant.ofNull(),
                        Variant.ofLong(Long.MAX_VALUE));
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowReadPlan all =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {0, 1, 2}, allocator);
                ArrowReadPlan projected =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {1, 2}, allocator);
                ArrowReadPlan skipped =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {2}, allocator);
                LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                ROW_TYPE, 1, new TestingSchemaGetter(1, ROW_TYPE))) {
            ArrowWriter previous = null;
            Variant retained = null;
            for (int iteration = 0; iteration < layouts.size(); iteration++) {
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1, 1, BUFFER_SIZE, ROW_TYPE, info, layouts.get(iteration));
                long epoch = writer.getEpoch();
                try {
                    if (iteration == 1) {
                        assertThat(writer).isSameAs(previous);
                    } else if (previous != null) {
                        assertThat(writer).isNotSameAs(previous);
                    }
                    for (int i = 0; i < values.size(); i++) {
                        writer.writeRow(GenericRow.of(i, values.get(i), 100 + i));
                    }
                    int estimated = writer.estimatedSizeInBytes();
                    byte[] bytes = serialize(writer);
                    if (compression == ArrowCompressionType.NONE) {
                        assertThat(bytes).hasSize(estimated);
                    }
                    byte[] padded = new byte[bytes.length + 37];
                    System.arraycopy(bytes, 0, padded, 13, bytes.length);
                    MemorySegment segment = MemorySegment.wrap(padded);
                    assertRows(all.load(segment, 13, bytes.length), values, 1);
                    ArrowReader selected = projected.load(segment, 13, bytes.length);
                    assertRows(selected, values, 0);
                    retained = selected.read(0).getVariant(0);
                    assertThat(skipped.load(segment, 13, bytes.length).read(0).getInt(0))
                            .isEqualTo(100);

                    Path file = Files.write(tempDir.resolve("batch.arrow"), padded);
                    try (FileChannel channel = FileChannel.open(file)) {
                        channel.position(7);
                        assertRows(projected.load(channel, 13, bytes.length), values, 0);
                        assertThat(skipped.load(channel, 13, bytes.length).read(0).getInt(0))
                                .isEqualTo(100);
                        assertThat(channel.position()).isEqualTo(7);
                    }

                    // Exercise the production log envelope and the context cached by schema ID.
                    writer.reset(BUFFER_SIZE);
                    byte[] storage = new byte[BUFFER_SIZE];
                    try (MemoryLogRecordsArrowBuilder builder =
                            MemoryLogRecordsArrowBuilder.builder(
                                    0L,
                                    LogRecordBatchFormat.LOG_MAGIC_VALUE_V0,
                                    1,
                                    writer,
                                    new PreAllocatedPagedOutputView(
                                            Collections.singletonList(
                                                    MemorySegment.wrap(storage))))) {
                        for (int i = 0; i < values.size(); i++) {
                            builder.append(
                                    ChangeType.INSERT, GenericRow.of(i, values.get(i), 100 + i));
                        }
                        LogRecordBatch batch =
                                MemoryLogRecords.pointToBytesView(builder.build())
                                        .batches()
                                        .iterator()
                                        .next();
                        batch.ensureValid();
                        try (CloseableIterator<LogRecord> records = batch.records(context)) {
                            for (Variant expected : values) {
                                assertThat(records.hasNext()).isTrue();
                                assertVariant(records.next().getRow().getVariant(1), expected);
                            }
                            assertThat(records.hasNext()).isFalse();
                        }
                    }
                    previous = writer;
                } finally {
                    writer.recycle(epoch);
                }
                assertVariant(retained, values.get(0));
                all.clear();
                projected.clear();
                skipped.clear();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("primitiveValues")
    void testInferredTypedValues(DataType type, byte[] encoded) throws Exception {
        byte[] metadata = VariantUtil.buildMetadata(Arrays.asList("x", "residual", "nested"));
        Variant object =
                new Variant(
                        metadata,
                        VariantUtil.encodeObject(
                                metadata,
                                Arrays.asList(0, 1),
                                Arrays.asList(
                                        ByteArraySlice.wrap(encoded),
                                        ByteArraySlice.wrap(
                                                VariantUtil.encodeObject(
                                                        metadata,
                                                        Collections.singletonList(2),
                                                        Collections.singletonList(
                                                                ByteArraySlice.wrap(
                                                                        VariantUtil.encodeLong(
                                                                                99))))))));
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        for (int i = 0; i < ShreddingSchemaInferrer.DEFAULT_MIN_SAMPLE_SIZE; i++) {
            collector.collect(object);
        }
        ShreddingSchema inferred =
                new ShreddingSchemaInferrer()
                        .infer("v", collector.getStatistics(), collector.getTotalRecords());
        assertThat(inferred.getFields()).containsExactly(new ShreddedField("x", type));
        Map<String, ShreddingSchema> layout = Collections.singletonMap("v", inferred);
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root = createVariantRoot(allocator, layout)) {
            writeVariant(root, object);
            StructVector field = shreddedField(root, "x");
            assertThat(field.getChild("typed_value").isNull(0)).isFalse();
            assertThat(field.getChild("value").isNull(0)).isTrue();
            assertVariant(
                    ArrowUtils.createArrowReader(root, VARIANT_ROW_TYPE).read(0).getVariant(0),
                    object);
        }
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1, 1, BUFFER_SIZE, VARIANT_ROW_TYPE, NO_COMPRESSION, layout);
                ArrowReadPlan plan =
                        new ArrowReadPlan(VARIANT_ROW_TYPE, null, new int[] {0}, allocator)) {
            writer.writeRow(GenericRow.of(object));
            byte[] bytes = serialize(writer);
            assertVariant(
                    plan.load(MemorySegment.wrap(bytes), 0, bytes.length).read(0).getVariant(0),
                    object);
        }
    }

    static Stream<Arguments> primitiveValues() {
        return Stream.of(
                Arguments.of(DataTypes.BOOLEAN(), VariantUtil.encodeBoolean(true)),
                Arguments.of(DataTypes.BOOLEAN(), VariantUtil.encodeBoolean(false)),
                Arguments.of(DataTypes.TINYINT(), VariantUtil.encodeByte((byte) -128)),
                Arguments.of(DataTypes.SMALLINT(), VariantUtil.encodeShort((short) 32000)),
                Arguments.of(DataTypes.INT(), VariantUtil.encodeInt(Integer.MIN_VALUE)),
                Arguments.of(DataTypes.BIGINT(), VariantUtil.encodeLong(Long.MAX_VALUE)),
                Arguments.of(DataTypes.SMALLINT(), VariantUtil.encodeShort((short) 1)),
                Arguments.of(DataTypes.INT(), VariantUtil.encodeInt(1)),
                Arguments.of(DataTypes.BIGINT(), VariantUtil.encodeLong(1)),
                Arguments.of(DataTypes.TINYINT(), Variant.fromJson("1").value()),
                Arguments.of(DataTypes.SMALLINT(), Variant.fromJson("200").value()),
                Arguments.of(DataTypes.INT(), Variant.fromJson("70000").value()),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("9000000000").value()),
                Arguments.of(DataTypes.FLOAT(), VariantUtil.encodeFloat(-0.0f)),
                Arguments.of(
                        DataTypes.DOUBLE(), VariantUtil.encodeDouble(Double.POSITIVE_INFINITY)),
                Arguments.of(
                        DataTypes.STRING(),
                        VariantUtil.encodeString("你好".getBytes(StandardCharsets.UTF_8))),
                Arguments.of(DataTypes.STRING(), VariantUtil.encodeString(new byte[300])),
                Arguments.of(DataTypes.DATE(), VariantUtil.encodeDate(-123)),
                Arguments.of(DataTypes.TIMESTAMP(6), VariantUtil.encodeTimestampNtz(-123456789)),
                Arguments.of(DataTypes.TIMESTAMP_LTZ(6), VariantUtil.encodeTimestamp(123456789)));
    }

    @Test
    void testCapacityGrowthResetAndLargePayloadAccounting() throws Exception {
        Map<String, ShreddingSchema> layout = layout("x", DataTypes.STRING());
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION, layout);
                ArrowReadPlan plan =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {0, 1, 2}, allocator)) {
            Variant small = Variant.fromJson("{\"x\":\"small\"}");
            for (int i = 0; i < ArrowWriter.INITIAL_CAPACITY + 7; i++) {
                writer.writeRow(GenericRow.of(i, i % 2 == 0 ? small : null, i));
            }
            byte[] bytes = serialize(writer);
            ArrowReader reader = plan.load(MemorySegment.wrap(bytes), 0, bytes.length);
            assertVariant(reader.read(ArrowWriter.INITIAL_CAPACITY + 6).getVariant(1), small);
            assertThat(reader.read(ArrowWriter.INITIAL_CAPACITY + 5).isNullAt(1)).isTrue();

            writer.reset(1024 * 1024);
            char[] payload = new char[600 * 1024];
            Arrays.fill(payload, 'a');
            Variant large = singleFieldObject("x", Variant.ofString(new String(payload)).value());
            writer.writeRow(GenericRow.of(1, large, 1));
            writer.writeRow(GenericRow.of(2, large, 2));
            assertThat(writer.isFull()).isTrue();
            assertThat(serialize(writer)).hasSize(writer.estimatedSizeInBytes());
        }
    }

    @Test
    void testTruncatedSchemaAndMismatchedLogicalSchemaReleaseBuffers() throws Exception {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1,
                                1,
                                BUFFER_SIZE,
                                ROW_TYPE,
                                NO_COMPRESSION,
                                layout("x", DataTypes.TINYINT()));
                BufferAllocator readerAllocator =
                        allocator.newChildAllocator("reader", 0, Long.MAX_VALUE);
                ArrowReadPlan plan =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {1}, readerAllocator)) {
            writer.writeRow(GenericRow.of(1, Variant.fromJson("{\"x\":1}"), 2));
            byte[] bytes = serialize(writer);
            plan.load(MemorySegment.wrap(bytes), 0, bytes.length);
            byte[] corrupted = bytes.clone();
            ByteBuffer.wrap(corrupted).order(ByteOrder.LITTLE_ENDIAN).putInt(4, Integer.MAX_VALUE);
            assertThatThrownBy(() -> plan.load(MemorySegment.wrap(corrupted), 0, corrupted.length))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("metadata length");
            assertThat(readerAllocator.getAllocatedMemory()).isZero();
            Path file = Files.write(tempDir.resolve("truncated.arrow"), corrupted);
            try (FileChannel channel = FileChannel.open(file)) {
                assertThatThrownBy(() -> plan.load(channel, 0, corrupted.length))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("metadata length");
            }
            assertVariant(
                    plan.load(MemorySegment.wrap(bytes), 0, bytes.length).read(0).getVariant(0),
                    Variant.fromJson("{\"x\":1}"));
            RowType wrong =
                    DataTypes.ROW(
                            DataTypes.FIELD("id", DataTypes.BIGINT()),
                            DataTypes.FIELD("v", DataTypes.VARIANT()),
                            DataTypes.FIELD("tail", DataTypes.INT()));
            try (ArrowReadPlan wrongPlan =
                    new ArrowReadPlan(wrong, null, new int[] {1}, allocator)) {
                assertThatThrownBy(() -> wrongPlan.load(MemorySegment.wrap(bytes), 0, bytes.length))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("column id");
            }
        }
    }

    @Test
    void testLiteralFieldNamesAndPartialShredding() throws Exception {
        List<String> names =
                Arrays.asList("", "a.b", "a[0]", "\uE000", "\uD800\uDC00", "A", "a", "unknown");
        byte[] metadata = VariantUtil.buildMetadata(names);
        List<Integer> ids = Arrays.asList(0, 1, 2, 3, 4, 5, 6, 7);
        List<byte[]> values =
                Arrays.asList(
                        VariantUtil.encodeLong(Long.MIN_VALUE),
                        VariantUtil.encodeLong(7),
                        Variant.ofNull().value(),
                        VariantUtil.encodeLong(8),
                        VariantUtil.encodeLong(9),
                        VariantUtil.encodeLong(10),
                        VariantUtil.encodeLong(11),
                        VariantUtil.encodeArray(
                                Arrays.asList(
                                        VariantUtil.encodeObject(
                                                metadata,
                                                Collections.singletonList(1),
                                                Collections.singletonList(
                                                        ByteArraySlice.wrap(
                                                                VariantUtil.encodeLong(10)))),
                                        Variant.ofNull().value())));
        Variant object =
                new Variant(
                        metadata,
                        VariantUtil.encodeObject(
                                metadata,
                                ids,
                                values.stream()
                                        .map(ByteArraySlice::wrap)
                                        .collect(Collectors.toList())));
        List<ShreddedField> selected = new ArrayList<>();
        for (String name : names.subList(0, 7)) {
            selected.add(new ShreddedField(name, DataTypes.BIGINT()));
        }
        Map<String, ShreddingSchema> layout =
                Collections.singletonMap("v", new ShreddingSchema("v", selected));
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION, layout);
                ArrowReadPlan plan = new ArrowReadPlan(ROW_TYPE, null, new int[] {1}, allocator)) {
            writer.writeRow(GenericRow.of(1, object, 2));
            byte[] bytes = serialize(writer);
            Variant result =
                    plan.load(MemorySegment.wrap(bytes), 0, bytes.length).read(0).getVariant(0);
            assertVariant(result, object);
            for (String name : names) {
                assertVariant(result.getFieldByName(name), object.getFieldByName(name));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("fallbackValues")
    void testBinaryFallback(DataType type, Variant object) {
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root = createVariantRoot(allocator, layout("x", type))) {
            writeVariant(root, object);
            StructVector selected = shreddedField(root, "x");
            assertThat(selected.getChild("typed_value").isNull(0)).isTrue();
            assertThat(((VarBinaryVector) selected.getChild("value")).get(0))
                    .containsExactly(object.getFieldByName("x").value());
            assertVariant(
                    ArrowUtils.createArrowReader(root, VARIANT_ROW_TYPE).read(0).getVariant(0),
                    object);
        }
    }

    static Stream<Arguments> fallbackValues() {
        byte[] nanFloat = VariantUtil.encodeFloat(Float.NaN);
        ByteBuffer.wrap(nanFloat).order(ByteOrder.LITTLE_ENDIAN).putInt(1, 0x7fc00042);
        byte[] nanDouble = VariantUtil.encodeDouble(Double.NaN);
        ByteBuffer.wrap(nanDouble).order(ByteOrder.LITTLE_ENDIAN).putLong(1, 0x7ff8000000000042L);
        byte[] binary =
                new byte[] {(byte) (VariantUtil.PRIMITIVE_TYPE_BINARY << 2), 3, 0, 0, 0, 0, 1, -1};
        return Stream.of(
                Arguments.of(DataTypes.FLOAT(), singleFieldObject("x", nanFloat)),
                Arguments.of(DataTypes.DOUBLE(), singleFieldObject("x", nanDouble)),
                Arguments.of(
                        DataTypes.DOUBLE(),
                        singleFieldObject(
                                "x", VariantUtil.encodeDecimal(new BigDecimal("1.2300")))),
                Arguments.of(DataTypes.STRING(), singleFieldObject("x", binary)),
                Arguments.of(
                        DataTypes.STRING(),
                        singleFieldObject("x", new byte[] {64, 1, 0, 0, 0, 97})),
                Arguments.of(
                        DataTypes.STRING(), singleFieldObject("x", new byte[] {64, 0, 0, 0, 0})),
                Arguments.of(
                        DataTypes.TINYINT(),
                        singleFieldObject("x", VariantUtil.encodeLong(Long.MAX_VALUE))),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("{\"x\":1}")),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("{\"x\":null}")),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("{\"x\":1.25}")),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("{\"x\":[{},null,1]}")),
                Arguments.of(DataTypes.BIGINT(), Variant.fromJson("{\"x\":{\"a\":1}}")));
    }

    @Test
    void testReadNamesAbsentFromDictionaryAndReorderedChildren() {
        Map<String, ShreddingSchema> layout =
                Collections.singletonMap(
                        "v",
                        new ShreddingSchema(
                                "v",
                                Arrays.asList(
                                        new ShreddedField("x", DataTypes.BIGINT()),
                                        new ShreddedField("y", DataTypes.BIGINT()))));
        Field original =
                ArrowVariantShredding.toArrowSchema(VARIANT_ROW_TYPE, layout).getFields().get(0);
        List<Field> children = new ArrayList<>(original.getChildren());
        Collections.reverse(children);
        Schema reordered =
                new Schema(
                        Collections.singletonList(
                                new Field(original.getName(), original.getFieldType(), children)));
        ArrowVariantShredding.validateSchema(VARIANT_ROW_TYPE, reordered);
        byte[] metadata = VariantUtil.buildMetadata(Arrays.asList("nested", "z"));
        byte[] nested =
                VariantUtil.encodeObject(
                        metadata,
                        Collections.singletonList(1),
                        Collections.singletonList(ByteArraySlice.wrap(VariantUtil.encodeLong(17))));
        byte[] residual =
                VariantUtil.encodeObject(
                        metadata,
                        Collections.singletonList(0),
                        Collections.singletonList(ByteArraySlice.wrap(nested)));
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root = VectorSchemaRoot.create(reordered, allocator)) {
            root.allocateNew();
            StructVector variant = (StructVector) root.getVector(0);
            variant.setIndexDefined(0);
            variant.getChild("metadata", VarBinaryVector.class).setSafe(0, metadata);
            variant.getChild("value", VarBinaryVector.class).setSafe(0, residual);
            StructVector typed = variant.getChild("typed_value", StructVector.class);
            typed.setIndexDefined(0);
            for (String name : Arrays.asList("x", "y")) {
                StructVector field = typed.getChild(name, StructVector.class);
                field.setIndexDefined(0);
                field.getChild("typed_value", BigIntVector.class).setSafe(0, 99);
            }
            root.setRowCount(1);
            Variant result =
                    ArrowUtils.createArrowReader(root, VARIANT_ROW_TYPE).read(0).getVariant(0);
            assertThat(result.getFieldByName("x"))
                    .isEqualTo(new Variant(result.metadata(), VariantUtil.encodeLong(99)));
            assertThat(result.getFieldByName("y").value())
                    .containsExactly(VariantUtil.encodeLong(99));
            assertThat(result.getFieldByName("nested").value()).containsExactly(nested);
            assertThat(result.getFieldByName("nested").getFieldByName("z").getLong()).isEqualTo(17);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFileProjectionReadsMetadataOnceAndSkipsLargeBuffers(boolean shredded)
            throws Exception {
        char[] text = new char[600 * 1024];
        Arrays.fill(text, 'a');
        Variant large = singleFieldObject("x", Variant.ofString(new String(text)).value());
        try (BufferAllocator writerAllocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(writerAllocator);
                ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1,
                                1,
                                BUFFER_SIZE,
                                ROW_TYPE,
                                NO_COMPRESSION,
                                shredded
                                        ? layout("x", DataTypes.STRING())
                                        : Collections.emptyMap());
                BufferAllocator readerAllocator = new RootAllocator(1024);
                ArrowReadPlan plan =
                        new ArrowReadPlan(ROW_TYPE, null, new int[] {2}, readerAllocator)) {
            writer.writeRow(GenericRow.of(1, large, 42));
            byte[] bytes = serialize(writer);
            long expectedBytesRead;
            try (ReadChannel metadataChannel =
                    new ReadChannel(new ByteBufferReadableChannel(ByteBuffer.wrap(bytes)))) {
                MessageMetadataResult metadata = MessageSerializer.readMessage(metadataChannel);
                if (metadata.headerType() == MessageHeader.Schema) {
                    metadata = MessageSerializer.readMessage(metadataChannel);
                }
                RecordBatch batch = (RecordBatch) metadata.getMessage().header(new RecordBatch());
                expectedBytesRead = metadataChannel.bytesRead();
                for (int i = batch.buffersLength() - 2; i < batch.buffersLength(); i++) {
                    expectedBytesRead += batch.buffers(i).length();
                }
            }
            Path file = Files.write(tempDir.resolve("large.arrow"), bytes);
            try (TestingFileChannel channel = new TestingFileChannel(FileChannel.open(file))) {
                channel.setMaxBytesPerRead(31);
                assertThat(plan.load(channel, 0, bytes.length).read(0).getInt(0)).isEqualTo(42);
                assertThat(channel.getBytesRead()).isEqualTo(expectedBytesRead);
                plan.clear();
                assertThat(readerAllocator.getAllocatedMemory()).isZero();
            }
        }
    }

    @Test
    void testRejectAmbiguousStoredValues() {
        Variant object = singleFieldObject("x", VariantUtil.encodeLong(1));
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        createVariantRoot(allocator, layout("x", DataTypes.BIGINT()))) {
            writeVariant(root, object);
            StructVector variant = (StructVector) root.getVector(0);
            StructVector selected = shreddedField(root, "x");
            VarBinaryVector fallback = selected.getChild("value", VarBinaryVector.class);
            ArrowReader reader = ArrowUtils.createArrowReader(root, VARIANT_ROW_TYPE);
            fallback.setSafe(0, VariantUtil.encodeLong(2));
            assertThatThrownBy(() -> reader.read(0).getVariant(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Ambiguous");
            fallback.setNull(0);
            variant.getChild("value", VarBinaryVector.class).setSafe(0, object.value());
            assertThatThrownBy(() -> reader.read(0).getVariant(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("both typed data and residual");
            variant.getChild("value", VarBinaryVector.class).setSafe(0, VariantUtil.encodeLong(1));
            assertThatThrownBy(() -> reader.read(0).getVariant(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("must be an object");
            variant.getChild("value", VarBinaryVector.class).setNull(0);
            variant.getChild("metadata", VarBinaryVector.class).setNull(0);
            assertThatThrownBy(() -> reader.read(0).getVariant(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Missing Variant metadata");
        }
    }

    @ParameterizedTest
    @MethodSource("invalidLayouts")
    void testInvalidLayouts(Map<String, ShreddingSchema> layout, String message) {
        assertThatThrownBy(() -> ArrowVariantShredding.toArrowSchema(ROW_TYPE, layout))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    static Stream<Arguments> invalidLayouts() {
        return Stream.of(
                Arguments.of(layout("x", DataTypes.BYTES()), "Unsupported Variant shredded type"),
                Arguments.of(layout("x", DataTypes.TIMESTAMP(3)), "microsecond"),
                Arguments.of(layout("x", DataTypes.TIMESTAMP_LTZ(9)), "microsecond"),
                Arguments.of(
                        Collections.singletonMap(
                                "id", new ShreddingSchema("id", Collections.emptyList())),
                        "top-level VARIANT"),
                Arguments.of(
                        Collections.singletonMap(
                                "unknown", new ShreddingSchema("unknown", Collections.emptyList())),
                        "Unknown shredding"),
                Arguments.of(
                        Collections.singletonMap(
                                "v", new ShreddingSchema("wrong", Collections.emptyList())),
                        "does not match"));
    }

    @ParameterizedTest
    @MethodSource("nonCanonicalObjects")
    void testPreserveObjectEncoding(Variant value) throws Exception {
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowReadPlan plan = new ArrowReadPlan(ROW_TYPE, null, new int[] {1}, allocator)) {
            for (String field : Arrays.asList("x", "absent")) {
                try (ArrowWriter writer =
                        pool.getOrCreateShreddedWriter(
                                1,
                                1,
                                BUFFER_SIZE,
                                ROW_TYPE,
                                NO_COMPRESSION,
                                layout(field, DataTypes.TINYINT()))) {
                    writer.writeRow(GenericRow.of(1, value, 2));
                    byte[] bytes = serialize(writer);
                    Variant result =
                            plan.load(MemorySegment.wrap(bytes), 0, bytes.length)
                                    .read(0)
                                    .getVariant(0);
                    assertVariant(result, value);
                    assertThat(result.hashCode()).isEqualTo(value.hashCode());
                    assertThat(result.toBytes()).containsExactly(value.toBytes());
                }
            }
        }
    }

    @Test
    void testCanonicalWideObjectStillUsesTypedStorage() {
        List<String> names = new ArrayList<>();
        List<Integer> ids = new ArrayList<>();
        List<byte[]> values = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            names.add("field" + i);
            ids.add(i);
            values.add(VariantUtil.encodeLong(i));
        }
        byte[] metadata = VariantUtil.buildMetadata(names);
        Variant original =
                new Variant(
                        metadata,
                        VariantUtil.encodeObject(
                                metadata,
                                ids,
                                values.stream()
                                        .map(ByteArraySlice::wrap)
                                        .collect(Collectors.toList())));
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        createVariantRoot(allocator, layout("field299", DataTypes.BIGINT()))) {
            writeVariant(root, original);
            StructVector selected = shreddedField(root, "field299");
            assertThat(selected.getChild("typed_value", BigIntVector.class).get(0)).isEqualTo(299);
            assertThat(selected.getChild("value").isNull(0)).isTrue();
            assertVariant(
                    ArrowUtils.createArrowReader(root, VARIANT_ROW_TYPE).read(0).getVariant(0),
                    original);
        }
    }

    static Stream<Variant> nonCanonicalObjects() {
        byte[] single = VariantUtil.buildMetadata(Collections.singletonList("x"));
        byte[] pair = VariantUtil.buildMetadata(Arrays.asList("a", "x"));
        org.apache.paimon.data.variant.GenericVariant paimon =
                org.apache.paimon.data.variant.GenericVariant.fromJson("{\"x\":9,\"a\":1}");
        return Stream.of(
                new Variant(single, new byte[] {22, 1, 0, 0, 0, 0, 2, 0, 12, 1}),
                new Variant(pair, new byte[] {2, 2, 0, 1, 2, 0, 4, 12, 9, 12, 1}),
                new Variant(single, new byte[] {66, 0, 0, 0, 0, 0}),
                new Variant(paimon.metadata(), paimon.value()));
    }

    private static Map<String, ShreddingSchema> layout(String field, DataType type) {
        return Collections.singletonMap(
                "v",
                new ShreddingSchema(
                        "v", Collections.singletonList(new ShreddedField(field, type))));
    }

    private static Variant singleFieldObject(String name, byte[] value) {
        byte[] metadata = VariantUtil.buildMetadata(Collections.singletonList(name));
        return new Variant(
                metadata,
                VariantUtil.encodeObject(
                        metadata,
                        Collections.singletonList(0),
                        Collections.singletonList(ByteArraySlice.wrap(value))));
    }

    private static VectorSchemaRoot createVariantRoot(
            BufferAllocator allocator, Map<String, ShreddingSchema> layout) {
        return VectorSchemaRoot.create(
                ArrowVariantShredding.toArrowSchema(VARIANT_ROW_TYPE, layout), allocator);
    }

    private static void writeVariant(VectorSchemaRoot root, Variant value) {
        root.allocateNew();
        ArrowUtils.createArrowFieldWriter(root.getVector(0), DataTypes.VARIANT())
                .write(0, GenericRow.of(value), 0, true);
        root.setRowCount(1);
    }

    private static StructVector shreddedField(VectorSchemaRoot root, String name) {
        return ((StructVector) root.getVector(0))
                .getChild("typed_value", StructVector.class)
                .getChild(name, StructVector.class);
    }

    private static byte[] serialize(ArrowWriter writer) throws Exception {
        byte[] storage = new byte[BUFFER_SIZE];
        PreAllocatedPagedOutputView output =
                new PreAllocatedPagedOutputView(
                        Collections.singletonList(MemorySegment.wrap(storage)));
        int size = writer.serializeToOutputView(output, 0);
        assertThat(size).isLessThanOrEqualTo(storage.length);
        return Arrays.copyOf(storage, size);
    }

    private static void assertRows(
            ArrowReader reader, List<Variant> expected, int variantPosition) {
        assertThat(reader.getRowCount()).isEqualTo(expected.size());
        for (int i = 0; i < expected.size(); i++) {
            InternalRow row = reader.read(i);
            assertVariant(row.getVariant(variantPosition), expected.get(i));
            assertThat(row.getInt(variantPosition + 1)).isEqualTo(100 + i);
        }
    }

    private static void assertVariant(Variant actual, Variant expected) {
        assertThat(actual).isEqualTo(expected);
        if (expected != null) {
            assertThat(actual.toJson()).isEqualTo(expected.toJson());
        }
    }
}
