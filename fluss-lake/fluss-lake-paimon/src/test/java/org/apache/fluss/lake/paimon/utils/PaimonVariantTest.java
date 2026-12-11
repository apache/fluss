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

package org.apache.fluss.lake.paimon.utils;

import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.compression.ArrowCompressionType;
import org.apache.fluss.lake.paimon.source.FlussRowAsPaimonRow;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.PreAllocatedPagedOutputView;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.UnshadedArrowReadUtils;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.paimon.data.columnar.VectorizedColumnBatch;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.GenericVariantBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Binary interoperability and nested schema/value conversion with Paimon. */
class PaimonVariantTest {
    private static final RowType ROW_TYPE =
            RowType.builder()
                    .field("v", DataTypes.VARIANT())
                    .field("items", DataTypes.ARRAY(DataTypes.VARIANT()))
                    .field("nested", RowType.builder().field("v", DataTypes.VARIANT()).build())
                    .field("map", DataTypes.MAP(DataTypes.VARIANT(), DataTypes.VARIANT()))
                    .build();

    private static final RowType ARROW_ROW_TYPE =
            RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("v", DataTypes.VARIANT())
                    .field("array", DataTypes.ARRAY(DataTypes.VARIANT()))
                    .field("nested", RowType.builder().field("v", DataTypes.VARIANT()).build())
                    .field("map", DataTypes.MAP(DataTypes.VARIANT(), DataTypes.VARIANT()))
                    .build();

    @Test
    void testSchemaNullability() {
        RowType type =
                RowType.builder()
                        .field("nullable", ROW_TYPE)
                        .field("required", DataTypes.VARIANT().copy(false))
                        .field(
                                "required_array",
                                DataTypes.ARRAY(DataTypes.VARIANT().copy(false)).copy(false))
                        .build();
        org.apache.paimon.types.RowType paimon =
                (org.apache.paimon.types.RowType)
                        type.accept(FlussDataTypeToPaimonDataType.INSTANCE);
        assertThat(paimon.getTypeAt(1))
                .isEqualTo(org.apache.paimon.types.DataTypes.VARIANT().copy(false));
        assertThat(PaimonConversions.toFlussRowType(paimon)).isEqualTo(type);
    }

    @ParameterizedTest
    @MethodSource("paimonValues")
    void testIndependentPaimonValues(GenericVariant original) {
        Variant value =
                new PaimonRowAsFlussRow(org.apache.paimon.data.GenericRow.of(original))
                        .getVariant(0);
        assertThat(value.metadata()).containsExactly(original.metadata());
        assertThat(value.value()).containsExactly(original.value());
        assertThat(new GenericVariant(value.value(), value.metadata()).toJson())
                .isEqualTo(original.toJson());
        assertRoundTrip(value);
    }

    @Test
    void testSqlNullAndFixedWidthValues() {
        assertRoundTrip(null);
        assertRoundTrip(Variant.ofInt(1));
        assertRoundTrip(Variant.ofLong(1));
        assertRoundTrip(Variant.ofFloat(-0.0f));
        assertRoundTrip(Variant.ofDouble(-0.0d));
        assertRoundTrip(Variant.ofDouble(Double.NaN));
        assertRoundTrip(Variant.ofDouble(Double.POSITIVE_INFINITY));
    }

    @Test
    void testUnicodeLookupsAndSubview() {
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < 300; i++) {
            json.append('"').append("f").append(i).append("\":").append(i).append(',');
        }
        json.append("\"\uE000\":9,\"\uD83D\uDE00\":10,\"nested\":{\"x\":[1,null]}}");
        GenericVariant paimon = GenericVariant.fromJson(json.toString());
        Variant fluss =
                new PaimonRowAsFlussRow(org.apache.paimon.data.GenericRow.of(paimon)).getVariant(0);
        assertThat(fluss.getFieldByName("\uE000").getLong()).isEqualTo(9);
        assertThat(fluss.getFieldByName("\uD83D\uDE00").getLong()).isEqualTo(10);
        assertRoundTrip(fluss);
        assertRoundTrip(fluss.getFieldByName("nested").getFieldByName("x").getElementAt(0));
        Variant own = Variant.fromJson(json.toString());
        GenericVariant read =
                (GenericVariant)
                        new FlussRowAsPaimonRow(
                                        GenericRow.of(own),
                                        org.apache.paimon.types.RowType.of(
                                                org.apache.paimon.types.DataTypes.VARIANT()))
                                .getVariant(0);
        assertThat(read.getFieldByKey("\uE000").getLong()).isEqualTo(9);
        assertThat(read.getFieldByKey("\uD83D\uDE00").getLong()).isEqualTo(10);
    }

    private static Stream<GenericVariant> paimonValues() {
        List<Consumer<GenericVariantBuilder>> builders =
                Arrays.asList(
                        GenericVariantBuilder::appendNull,
                        b -> b.appendBoolean(true),
                        b -> b.appendLong(Long.MIN_VALUE),
                        b -> b.appendLong(Long.MAX_VALUE),
                        b -> b.appendDouble(Double.MAX_VALUE),
                        b -> b.appendFloat(Float.MIN_VALUE),
                        b -> b.appendDecimal(new BigDecimal("0.0000000001")),
                        b ->
                                b.appendDecimal(
                                        new BigDecimal("99999999999999999999999999999999999999")),
                        b -> b.appendBinary(new byte[] {0, -1, 1}),
                        b -> b.appendDate(-1),
                        b -> b.appendTimestamp(-1234567),
                        b -> b.appendTimestampNtz(1234567));
        return Stream.concat(
                Stream.of("{}", "[]", "[null,1,{\"x\":true}]", "{\"x\":1,\"a\":9}", "\"text\"")
                        .map(GenericVariant::fromJson),
                builders.stream()
                        .map(
                                consumer -> {
                                    GenericVariantBuilder builder =
                                            new GenericVariantBuilder(false);
                                    consumer.accept(builder);
                                    return builder.result();
                                }));
    }

    private static void assertRoundTrip(Variant value) {
        Variant key = Variant.ofString("key");
        InternalRow input =
                GenericRow.of(
                        value,
                        new GenericArray(new Object[] {value, null, Variant.ofNull()}),
                        GenericRow.of(value),
                        new GenericMap(Collections.singletonMap(key, value)));
        org.apache.paimon.data.InternalRow paimon =
                new FlussRowAsPaimonRow(
                        input,
                        (org.apache.paimon.types.RowType)
                                ROW_TYPE.accept(FlussDataTypeToPaimonDataType.INSTANCE));
        InternalRow output = new PaimonRowAsFlussRow(paimon);
        assertThat(output.isNullAt(0)).isEqualTo(value == null);
        assertThat(output.getVariant(0)).isEqualTo(value);
        assertThat(output.getArray(1).getVariant(0)).isEqualTo(value);
        assertThat(output.getArray(1).isNullAt(1)).isTrue();
        assertThat(output.getArray(1).getVariant(2)).isEqualTo(Variant.ofNull());
        assertThat(output.getRow(2, 1).getVariant(0)).isEqualTo(value);
        assertThat(output.getMap(3).keyArray().getVariant(0)).isEqualTo(key);
        assertThat(output.getMap(3).valueArray().getVariant(0)).isEqualTo(value);
    }

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testLayoutsAndNestedValues(ArrowCompressionType compression) throws Exception {
        List<ShreddedField> fields =
                Arrays.asList(
                        new ShreddedField("b", DataTypes.BOOLEAN()),
                        new ShreddedField("i8", DataTypes.TINYINT()),
                        new ShreddedField("i16", DataTypes.SMALLINT()),
                        new ShreddedField("i32", DataTypes.INT()),
                        new ShreddedField("i64", DataTypes.BIGINT()),
                        new ShreddedField("f", DataTypes.FLOAT()),
                        new ShreddedField("d", DataTypes.DOUBLE()),
                        new ShreddedField("s", DataTypes.STRING()),
                        new ShreddedField("date", DataTypes.DATE()),
                        new ShreddedField("ts", DataTypes.TIMESTAMP_LTZ(6)),
                        new ShreddedField("ntz", DataTypes.TIMESTAMP(6)));
        List<byte[]> scalars =
                Arrays.asList(
                        VariantUtil.encodeBoolean(true),
                        VariantUtil.encodeByte((byte) 1),
                        VariantUtil.encodeShort((short) 1),
                        VariantUtil.encodeInt(1),
                        VariantUtil.encodeLong(1),
                        VariantUtil.encodeFloat(-0.0f),
                        VariantUtil.encodeDouble(-0.0d),
                        VariantUtil.encodeString(
                                "hello".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                        VariantUtil.encodeDate(-1),
                        VariantUtil.encodeTimestamp(-1),
                        VariantUtil.encodeTimestampNtz(-1));
        List<String> names = new ArrayList<>();
        List<Integer> ids = new ArrayList<>();
        List<ByteArraySlice> values = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            names.add(fields.get(i).getFieldName());
            ids.add(i);
            values.add(ByteArraySlice.wrap(scalars.get(i)));
        }
        byte[] metadata = VariantUtil.buildMetadata(names);
        Variant typed = new Variant(metadata, VariantUtil.encodeObject(metadata, ids, values));
        GenericVariant independent = GenericVariant.fromJson("{\"x\":9,\"a\":1}");
        List<Variant> inputs =
                Arrays.asList(
                        typed,
                        null,
                        Variant.ofNull(),
                        Variant.fromJson("{\"s\":17,\"extra\":[{},null]}"),
                        Variant.fromJson("{}"),
                        Variant.fromJson("[1,null]"),
                        new Variant(independent.metadata(), independent.value()),
                        new Variant(Variant.emptyMetadata(), new byte[] {64, 1, 0, 0, 0, 97}));
        List<Map<String, ShreddingSchema>> layouts =
                Arrays.asList(
                        Collections.emptyMap(),
                        Collections.singletonMap("v", new ShreddingSchema("v", fields)),
                        layout("s", DataTypes.INT()),
                        Collections.emptyMap(),
                        layout("s", DataTypes.STRING()));
        org.apache.paimon.types.RowType paimonType =
                (org.apache.paimon.types.RowType)
                        ARROW_ROW_TYPE.accept(FlussDataTypeToPaimonDataType.INSTANCE);
        try (org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator shaded =
                        new org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(shaded);
                RootAllocator allocator = new RootAllocator()) {
            VectorSchemaRoot root =
                    VectorSchemaRoot.create(
                            UnshadedArrowReadUtils.toArrowSchema(ARROW_ROW_TYPE), allocator);
            try {
                for (Map<String, ShreddingSchema> layout : layouts) {
                    ArrowWriter writer =
                            pool.getOrCreateShreddedWriter(
                                    1,
                                    1,
                                    1024 * 1024,
                                    ARROW_ROW_TYPE,
                                    new ArrowCompressionInfo(compression, -1),
                                    layout);
                    try {
                        for (int i = 0; i < inputs.size(); i++) {
                            Variant v = inputs.get(i);
                            writer.writeRow(
                                    GenericRow.of(
                                            i,
                                            v,
                                            new GenericArray(
                                                    new Object[] {v, null, Variant.ofNull()}),
                                            GenericRow.of(v),
                                            new GenericMap(
                                                    Collections.singletonMap(
                                                            Variant.ofString("key"), v))));
                        }
                        byte[] storage = new byte[1024 * 1024];
                        int size =
                                writer.serializeToOutputView(
                                        new PreAllocatedPagedOutputView(
                                                Collections.singletonList(
                                                        MemorySegment.wrap(storage))),
                                        0);
                        root =
                                UnshadedArrowReadUtils.loadArrowBatch(
                                        MemorySegment.wrap(storage),
                                        0,
                                        size,
                                        root,
                                        allocator,
                                        ARROW_ROW_TYPE);
                        if (!layout.isEmpty()) {
                            ArrowVariantColumnVector column =
                                    new ArrowVariantColumnVector(
                                            (StructVector) root.getVector("v"));
                            assertThat(column.getRow(1)).isNull();
                            VectorizedColumnBatch binary = column.getBatch();
                            assertThat(binary.getNumRows()).isEqualTo(inputs.size());
                            assertThat(binary.isNullAt(1, 0)).isTrue();
                            assertThat(binary.isNullAt(1, 1)).isTrue();
                            assertThat(new Variant(binary.getBinary(0, 1), binary.getBinary(0, 0)))
                                    .isEqualTo(typed);
                        }
                        Iterator<org.apache.paimon.data.InternalRow> rows =
                                new FlussArrowBundleRecords(root, paimonType).iterator();
                        for (int i = 0; i < inputs.size(); i++) {
                            assertThat(rows.hasNext()).isTrue();
                            PaimonRowAsFlussRow row = new PaimonRowAsFlussRow(rows.next());
                            assertThat(row.getInt(0)).isEqualTo(i);
                            assertThat(row.isNullAt(1)).isEqualTo(inputs.get(i) == null);
                            if (inputs.get(i) != null) {
                                assertThat(row.getVariant(1)).isEqualTo(inputs.get(i));
                                assertThat(row.getArray(2).getVariant(0)).isEqualTo(inputs.get(i));
                                assertThat(row.getRow(3, 1).getVariant(0)).isEqualTo(inputs.get(i));
                                assertThat(row.getMap(4).valueArray().getVariant(0))
                                        .isEqualTo(inputs.get(i));
                            }
                            assertThat(row.getArray(2).isNullAt(1)).isTrue();
                            assertThat(row.getArray(2).getVariant(2)).isEqualTo(Variant.ofNull());
                            assertThat(row.getMap(4).keyArray().getVariant(0))
                                    .isEqualTo(Variant.ofString("key"));
                        }
                        assertThat(rows.hasNext()).isFalse();
                    } finally {
                        writer.recycle(writer.getEpoch());
                    }
                }
            } finally {
                root.close();
            }
        }
    }

    private static Map<String, ShreddingSchema> layout(String name, DataType type) {
        return Collections.singletonMap(
                "v",
                new ShreddingSchema("v", Collections.singletonList(new ShreddedField(name, type))));
    }
}
