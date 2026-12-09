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
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.PreAllocatedPagedOutputView;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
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
import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.columnar.VectorizedColumnBatch;
import org.apache.paimon.data.variant.GenericVariant;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Arrow IPC interchange, including physical layout changes and nested binary Variants. */
class PaimonVariantArrowTest {
    private static final RowType ROW_TYPE =
            RowType.builder()
                    .field("id", DataTypes.INT())
                    .field("v", DataTypes.VARIANT())
                    .field("array", DataTypes.ARRAY(DataTypes.VARIANT()))
                    .field("nested", RowType.builder().field("v", DataTypes.VARIANT()).build())
                    .field("map", DataTypes.MAP(DataTypes.VARIANT(), DataTypes.VARIANT()))
                    .build();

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
                        ROW_TYPE.accept(FlussDataTypeToPaimonDataType.INSTANCE);
        try (org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator shaded =
                        new org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(shaded);
                RootAllocator allocator = new RootAllocator()) {
            VectorSchemaRoot root =
                    VectorSchemaRoot.create(
                            UnshadedArrowReadUtils.toArrowSchema(ROW_TYPE), allocator);
            try {
                for (Map<String, ShreddingSchema> layout : layouts) {
                    ArrowWriter writer =
                            pool.getOrCreateShreddedWriter(
                                    1,
                                    1,
                                    1024 * 1024,
                                    ROW_TYPE,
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
                                        ROW_TYPE);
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
                        Iterator<InternalRow> rows =
                                new ArrowBundleRecords(root, paimonType, true).iterator();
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
