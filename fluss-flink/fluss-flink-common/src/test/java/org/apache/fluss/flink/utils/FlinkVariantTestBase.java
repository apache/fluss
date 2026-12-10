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

package org.apache.fluss.flink.utils;

import org.apache.fluss.flink.adapter.VariantAdapter;
import org.apache.fluss.flink.row.FlinkAsFlussRow;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;

import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

/** Shared contracts exercised against each supported Flink Variant implementation. */
@MultiVersionTest
public abstract class FlinkVariantTestBase {
    /** Encodes JSON with the tested Flink version's own implementation. */
    protected abstract Object parseNative(String json) throws Exception;

    /** Looks up a field using Flink's native reader. */
    protected abstract Object field(Object variant, String name);

    /** Produces native scalar encodings that cannot all be expressed through JSON. */
    protected abstract List<Object> nativeScalars();

    /** Decodes a native value through Flink's JSON writer. */
    protected abstract String nativeJson(Object variant);

    @Test
    void testSchemaConversion() {
        for (boolean nullable : new boolean[] {false, true}) {
            org.apache.fluss.types.DataType variant = DataTypes.VARIANT().copy(nullable);
            RowType type =
                    RowType.of(
                            variant,
                            DataTypes.ARRAY(variant),
                            DataTypes.MAP(variant, variant),
                            RowType.of(variant));
            assertThat(FlinkConversions.toFlussRowType(FlinkConversions.toFlinkRowType(type)))
                    .isEqualTo(type);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "null",
                "true",
                "42",
                "9000000000",
                "0.0000000001",
                "0.0000000000000000001",
                "\"hello\"",
                "[null,true,{},[1]]",
                "{\"x\":1}"
            })
    void testIndependentNativeEncoding(String json) throws Exception {
        Object nativeValue = parseNative(json);
        Variant value = VariantAdapter.toFluss(nativeValue);
        assertThat(Variant.fromJson(nativeJson(VariantAdapter.toFlink(Variant.fromJson(json)))))
                .isEqualTo(Variant.fromJson(json));
        assertThat(value.toJson()).isEqualTo(Variant.fromJson(json).toJson());
        assertThat(VariantAdapter.toFluss(VariantAdapter.toFlink(value))).isEqualTo(value);
        RowType type = RowType.of(DataTypes.VARIANT(), DataTypes.VARIANT());
        RowData converted =
                new FlussRowToFlinkRowConverter(type).toFlinkRowData(GenericRow.of(value, null));
        RowDataSerializer serializer = new RowDataSerializer(FlinkConversions.toFlinkRowType(type));
        InternalRow binary = new FlinkAsFlussRow(serializer.toBinaryRow(converted));
        assertThat(binary.getVariant(0)).isEqualTo(value);
        assertThat(binary.isNullAt(1)).isTrue();
        assertThat(VariantAdapter.toFluss(null)).isNull();
        assertThat(VariantAdapter.toFlink(null)).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"x\":9,\"a\":1}",
                "{\"z\":0.0000000001,\"a\":null}",
                "{\"z\":{\"x\":9,\"a\":1},\"a\":[null,{\"z\":2,\"a\":1}]}"
            })
    void testUnorderedNativeObjectsCanBeShredded(String json) throws Exception {
        Object nativeValue = parseNative(json);
        String original = nativeJson(nativeValue);
        Variant value = VariantAdapter.toFluss(nativeValue);
        assertThat(VariantUtil.hasCanonicalObjectLayout(value.metadata(), value.value())).isTrue();
        assertThat(value.toJson()).isEqualTo(Variant.fromJson(json).toJson());
        assertThat(VariantAdapter.toFluss(VariantAdapter.toFlink(value))).isEqualTo(value);
        assertThat(nativeJson(nativeValue)).isEqualTo(original);
    }

    @Test
    void testObjectLayoutConversionPreservesChildEncodings() {
        // The object index is a/x, but the payload is x/a. Preserve a noncanonical NaN and
        // the legal long-form encoding of a short string while moving their byte slices.
        byte[] metadata = new byte[] {1, 2, 0, 1, 2, 'x', 'a'};
        byte[] value =
                new byte[] {
                    2,
                    2,
                    1,
                    0,
                    9,
                    0,
                    15,
                    28,
                    1,
                    0,
                    0,
                    0,
                    0,
                    0,
                    (byte) 0xf8,
                    0x7f,
                    64,
                    1,
                    0,
                    0,
                    0,
                    'a'
                };
        byte[] original = value.clone();
        Variant input = new Variant(metadata, value);
        Variant converted = VariantAdapter.toFluss(VariantAdapter.toFlink(input));
        assertThat(VariantUtil.hasCanonicalObjectLayout(converted.metadata(), converted.value()))
                .isTrue();
        assertThat(converted.metadata()).isSameAs(metadata);
        for (String field : Arrays.asList("x", "a")) {
            assertThat(converted.getFieldByName(field).value())
                    .isEqualTo(input.getFieldByName(field).value());
        }
        assertThat(value).isEqualTo(original);
    }

    @Test
    void testNativeScalarEncodingsAndSubview() throws Exception {
        for (Object nativeValue : nativeScalars()) {
            Variant value = VariantAdapter.toFluss(nativeValue);
            assertThat(nativeJson(VariantAdapter.toFlink(value)))
                    .isEqualTo(nativeJson(nativeValue));
            assertThat(VariantAdapter.toFluss(VariantAdapter.toFlink(value))).isEqualTo(value);
        }
        Object nested = field(parseNative("{\"parent\":{\"x\":42}}"), "parent");
        assertThat(VariantAdapter.toFluss(nested).getFieldByName("x").getLong()).isEqualTo(42);
        Variant longString = new Variant(Variant.emptyMetadata(), new byte[] {64, 1, 0, 0, 0, 97});
        assertThat(VariantAdapter.toFluss(VariantAdapter.toFlink(longString)))
                .isEqualTo(longString);
    }

    @Test
    void testNestedRowArrayAndMapConversion() throws Exception {
        Object nativeValue = parseNative("{\"x\":1}");
        Variant value = VariantAdapter.toFluss(nativeValue);
        Object jsonNull = parseNative("null");
        RowType type =
                RowType.of(
                        DataTypes.VARIANT(),
                        DataTypes.ARRAY(DataTypes.VARIANT()),
                        DataTypes.MAP(DataTypes.VARIANT(), DataTypes.VARIANT()),
                        RowType.of(DataTypes.VARIANT()));
        RowData input =
                GenericRowData.of(
                        nativeValue,
                        new GenericArrayData(new Object[] {nativeValue, null, jsonNull}),
                        new GenericMapData(Collections.singletonMap(nativeValue, jsonNull)),
                        GenericRowData.of(nativeValue));
        RowDataSerializer serializer = new RowDataSerializer(FlinkConversions.toFlinkRowType(type));
        for (RowData row : Arrays.asList(input, serializer.toBinaryRow(input))) {
            try (FlinkRowToFlussRowConverter sink =
                    FlinkRowToFlussRowConverter.create(
                            FlinkConversions.toFlinkRowType(type), KvFormat.COMPACTED)) {
                InternalRow stored = sink.toInternalRow(row);
                assertNested(stored, value);
                RowData source = new FlussRowToFlinkRowConverter(type).toFlinkRowData(stored);
                assertNested(new FlinkAsFlussRow(serializer.copy(source)), value);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {32, 300})
    void testUnicodeLookupInBothDirections(int fields) throws Exception {
        assumeThat(Charset.defaultCharset())
                .as("Flink 2.2/2.3 require UTF-8 for Variant field lookup (FLINK-40305)")
                .isEqualTo(StandardCharsets.UTF_8);
        String json = unicodeObject(fields);
        Object nativeValue = parseNative(json);
        Variant flinkEncoded = VariantAdapter.toFluss(nativeValue);
        assertThat(
                        VariantUtil.hasCanonicalObjectLayout(
                                flinkEncoded.metadata(), flinkEncoded.value()))
                .isTrue();
        Variant flussEncoded = Variant.fromJson(json);
        byte[] original = flussEncoded.value().clone();
        byte[] metadata = flussEncoded.metadata().clone();
        for (Variant value : Arrays.asList(flinkEncoded, flussEncoded)) {
            assertThat(value.getFieldByName("\uE000").getLong()).isEqualTo(42);
            assertThat(value.getFieldByName("😀").isNull()).isTrue();
            assertThat(value.getFieldByName("missing")).isNull();
            Object converted = VariantAdapter.toFlink(value);
            assertThat(VariantAdapter.toFluss(field(converted, "\uE000")).getLong()).isEqualTo(42);
            assertThat(VariantAdapter.toFluss(field(converted, "😀")).isNull()).isTrue();
            assertThat(field(converted, "missing")).isNull();
            for (int i = 0; i < fields; i++) {
                String key = "f" + i;
                assertThat(VariantAdapter.toFluss(field(converted, key)).getLong()).isEqualTo(i);
            }
        }
        assertThat(flussEncoded.value()).isEqualTo(original);
        assertThat(flussEncoded.metadata()).isEqualTo(metadata);
        // Exercise reordering below both an object and an array, including an extracted subview.
        Variant nested = Variant.fromJson("{\"outer\":[" + json + "]}");
        Variant reordered = VariantAdapter.toFluss(VariantAdapter.toFlink(nested));
        Object child = VariantAdapter.toFlink(reordered.getFieldByName("outer").getElementAt(0));
        assertThat(VariantAdapter.toFluss(field(child, "\uE000")).getLong()).isEqualTo(42);
        Object subview = VariantAdapter.toFlink(nested.getFieldByName("outer").getElementAt(0));
        assertThat(VariantAdapter.toFluss(field(subview, "😀")).isNull()).isTrue();
    }

    @Test
    void testCompatibleValuesDoNotCopy() {
        for (String json : Arrays.asList("{\"x\":1}", "[1,null,{\"中文\":true}]", "42")) {
            Variant value = Variant.fromJson(json);
            Variant converted = VariantAdapter.toFluss(VariantAdapter.toFlink(value));
            assertThat(converted.value()).isSameAs(value.value());
            assertThat(converted.metadata()).isSameAs(value.metadata());
        }
    }

    private static void assertNested(InternalRow row, Variant value) {
        assertThat(row.getVariant(0)).isEqualTo(value);
        InternalArray array = row.getArray(1);
        assertThat(array.getVariant(0)).isEqualTo(value);
        assertThat(array.isNullAt(1)).isTrue();
        assertThat(array.getVariant(2).isNull()).isTrue();
        assertThat(row.getMap(2).keyArray().getVariant(0)).isEqualTo(value);
        assertThat(row.getMap(2).valueArray().getVariant(0).isNull()).isTrue();
        assertThat(row.getRow(3, 1).getVariant(0)).isEqualTo(value);
    }

    private static String unicodeObject(int fields) {
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < fields; i++) {
            json.append('"').append("f").append(i).append("\":").append(i).append(',');
        }
        return json.append("\"\uE000\":42,\"😀\":null}").toString();
    }
}
