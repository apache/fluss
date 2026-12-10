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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.ValidationException;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests projection ordering, null semantics, and owned row lifetimes. */
class VariantFieldProjectionTest {
    private static final RowType TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("v", DataTypes.VARIANT()));

    @Test
    void testRawFieldsDoNotRetainUnselectedPayload() throws Exception {
        char[] padding = new char[1024 * 1024];
        Arrays.fill(padding, 'a');
        Variant parent =
                Variant.fromJson(
                        "{\"x\":7,\"object\":{\"a\":1},\"residual\":\""
                                + new String(padding)
                                + "\"}");
        VariantFieldProjection projection =
                VariantFieldProjection.parse(Arrays.asList("v:x", "v:object"), TYPE);
        InternalRow row = projection.project(GenericRow.of(parent));
        // Inspect the retained array, since value() itself copies a shared view's selected bytes.
        Field backing = Variant.class.getDeclaredField("value");
        backing.setAccessible(true);
        for (int i = 0; i < 2; i++) {
            Variant child = row.getVariant(i);
            assertThat((byte[]) backing.get(child)).containsExactly(child.value());
            assertThat(child).isEqualTo(parent.getFieldByName(i == 0 ? "x" : "object"));
            assertThat(child.metadata()).isSameAs(parent.metadata());
        }
        assertThat((byte[]) backing.get(row.getVariant(0))).hasSize(2);
    }

    @Test
    void testOrderedFieldsAndWholeColumnOverride() {
        VariantFieldProjection projection =
                VariantFieldProjection.parse(
                        Arrays.asList("v:n::BIGINT", "id", "v:n", "v:n::BIGINT"), TYPE);
        assertThat(projection.getColumns()).containsExactly(1, 0);
        assertThat(projection.getFieldNames()).containsEntry(1, Collections.singletonList("n"));
        Variant value = Variant.fromJson("{\"n\":123,\"extra\":true}");
        InternalRow row = projection.project(GenericRow.of(value, 9));
        assertThat(row.getLong(0)).isEqualTo(123);
        assertThat(row.getInt(1)).isEqualTo(9);
        assertThat(row.getVariant(2)).isEqualTo(value.getFieldByName("n"));
        assertThat(row.getLong(3)).isEqualTo(123);
        for (String[] expressions : new String[][] {{"v:n", "v"}, {"v", "v:n"}}) {
            VariantFieldProjection whole =
                    VariantFieldProjection.parse(Arrays.asList(expressions), TYPE);
            assertThat(whole.getFieldNames()).isEmpty();
            InternalRow result = whole.project(GenericRow.of(value));
            int index = expressions[0].equals("v") ? 0 : 1;
            assertThat(result.getVariant(index)).isSameAs(value);
        }
        assertThat(VariantFieldProjection.parse(Arrays.asList("v", "id", "v"), TYPE)).isNull();
    }

    @Test
    void testRawJsonNullIsDistinctFromSqlNull() {
        VariantFieldProjection projection =
                VariantFieldProjection.parse(
                        Arrays.asList("v:n", "v:n::INT", "v:missing", "v:object", "v:array"), TYPE);
        Variant value = Variant.fromJson("{\"n\":null,\"object\":{\"x\":1},\"array\":[null,2]}");
        GenericRow source = GenericRow.of(value);
        InternalRow row = projection.project(source);
        source.setField(0, Variant.fromJson("{}"));
        assertThat(row.isNullAt(0)).isFalse();
        assertThat(row.getVariant(0).isNull()).isTrue();
        assertThat(row.isNullAt(1)).isTrue();
        assertThat(row.isNullAt(2)).isTrue();
        assertThat(row.getVariant(3)).isEqualTo(value.getFieldByName("object"));
        assertThat(row.getVariant(4)).isEqualTo(value.getFieldByName("array"));
        for (Variant parent :
                Arrays.asList(
                        null,
                        Variant.fromJson("null"),
                        Variant.fromJson("1"),
                        Variant.fromJson("[]"))) {
            InternalRow absent = projection.project(GenericRow.of(parent));
            for (int i = 0; i < absent.getFieldCount(); i++) {
                assertThat(absent.isNullAt(i)).isTrue();
            }
        }
    }

    @Test
    void testColumnNamesAndValidation() {
        RowType names =
                DataTypes.ROW(
                        DataTypes.FIELD("v", DataTypes.VARIANT()),
                        DataTypes.FIELD("v:x", DataTypes.INT()),
                        DataTypes.FIELD("a.b[0]:c", DataTypes.VARIANT()));
        assertThat(VariantFieldProjection.parse(Arrays.asList("v:x"), names)).isNull();
        VariantFieldProjection projection =
                VariantFieldProjection.parse(
                        Arrays.asList("v:n", "v", "a.b[0]:c:x::STRING"), names);
        Variant value = Variant.fromJson("{\"n\":123,\"a.b\":1,\"items[0]\":2,\"\":3}");
        InternalRow row =
                projection.project(GenericRow.of(value, Variant.fromJson("{\"x\":true}")));
        assertThat(row.getVariant(0).getLong()).isEqualTo(123);
        assertThat(row.getVariant(1)).isSameAs(value);
        assertThat(row.getString(2).toString()).isEqualTo("true");
        for (String invalid :
                Arrays.asList(
                        "unknown",
                        "id:x",
                        "v:x::",
                        "v:x::VARIANT",
                        "v:x::ARRAY<INT>",
                        "v:x::CHAR(2)")) {
            assertThatThrownBy(
                            () ->
                                    VariantFieldProjection.parse(
                                            Collections.singletonList(invalid), TYPE))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void testExplicitFieldsAreNotShadowedByAddedColumns() {
        ScanProjection field = ScanProjection.variantField("v", "x");
        Variant value = Variant.fromJson("{\"x\":7}");
        RowType evolved =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()),
                        DataTypes.FIELD("v", DataTypes.VARIANT()),
                        DataTypes.FIELD("v:x", DataTypes.INT()));
        for (RowType type : Arrays.asList(TYPE, evolved)) {
            VariantFieldProjection projection =
                    VariantFieldProjection.of(Collections.singletonList(field), type);
            assertThat(projection.project(GenericRow.of(value)).getVariant(0).getInt())
                    .isEqualTo(7);
        }
        VariantFieldProjection explicit =
                VariantFieldProjection.of(
                        Arrays.asList(
                                ScanProjection.column("v:x"), field,
                                ScanProjection.variantField(
                                                "v", "x", DataTypes.BIGINT().copy(false)),
                                        field),
                        evolved);
        assertThat(explicit.getColumns()).containsExactly(2, 1);
        InternalRow row = explicit.project(GenericRow.of(99, value));
        assertThat(row.getInt(0)).isEqualTo(99);
        assertThat(row.getVariant(1).getInt()).isEqualTo(7);
        assertThat(row.getLong(2)).isEqualTo(7L);
        assertThat(row.getVariant(3)).isEqualTo(row.getVariant(1));
        assertThat(
                        VariantFieldProjection.of(
                                Collections.singletonList(ScanProjection.column("v:x")), evolved))
                .isNull();
    }

    @Test
    void testExplicitProjectionValidation() {
        for (String field : Arrays.asList("", "a.b", "items[0]", "x::INT")) {
            assertThatThrownBy(() -> ScanProjection.variantField("v", field))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> ScanProjection.variantField("v", "x", DataTypes.CHAR(2)))
                .isInstanceOf(IllegalArgumentException.class);
        for (ScanProjection selection :
                Arrays.asList(
                        ScanProjection.column("unknown"), ScanProjection.variantField("id", "x"))) {
            assertThatThrownBy(
                            () ->
                                    VariantFieldProjection.of(
                                            Collections.singletonList(selection), TYPE))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"v:a.b", "v:items[0]", "v:"})
    void testLiteralColumnNamesTakePrecedence(String column) {
        RowType names =
                DataTypes.ROW(
                        DataTypes.FIELD("v", DataTypes.VARIANT()),
                        DataTypes.FIELD(column, DataTypes.INT()));
        assertThat(VariantFieldProjection.parse(Collections.singletonList(column), names)).isNull();
        VariantFieldProjection projection =
                VariantFieldProjection.parse(Arrays.asList(column, "v:n"), names);
        assertThat(projection.getColumns()).containsExactly(1, 0);
        assertThat(projection.getFieldNames()).containsEntry(0, Collections.singletonList("n"));
        InternalRow row = projection.project(GenericRow.of(7, Variant.fromJson("{\"n\":123}")));
        assertThat(row.getInt(0)).isEqualTo(7);
        assertThat(row.getVariant(1).getLong()).isEqualTo(123);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "v:",
                "v:::INT",
                "v:a.b",
                "v:a.b::INT",
                "v:items[0]",
                "v:items[0]::INT",
                "v:.a",
                "v:a.",
                "v:items[",
                "v:items]"
            })
    void testInvalidFieldPath(String expression) {
        assertThatThrownBy(
                        () ->
                                VariantFieldProjection.parse(
                                        Collections.singletonList(expression), TYPE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expression)
                .hasMessageContaining("single non-empty top-level field");
    }

    @ParameterizedTest
    @ValueSource(strings = {"FOO", "DECIMAL(10,)", "ARRAY<INT"})
    void testInvalidCastType(String type) {
        String expression = "v:x::" + type;
        assertThatThrownBy(
                        () ->
                                VariantFieldProjection.parse(
                                        Collections.singletonList(expression), TYPE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expression)
                .hasCauseInstanceOf(ValidationException.class);
    }

    @Test
    void testRecordIdentityAndProgressArePreserved() {
        TableBucket bucket = new TableBucket(7, 0);
        TableBucket progressOnly = new TableBucket(7, 1);
        Map<TableBucket, Long> offsets = new LinkedHashMap<>();
        offsets.put(bucket, 14L);
        offsets.put(progressOnly, 20L);
        VariantFieldProjection projection =
                VariantFieldProjection.parse(Collections.singletonList("v:x"), TYPE);
        ScanRecord record =
                new ScanRecord(
                        7,
                        2,
                        13,
                        99,
                        ChangeType.DELETE,
                        GenericRow.of(Variant.fromJson("{\"x\":5}")),
                        111);
        ScanRecords result =
                projection.project(
                        new ScanRecords(
                                Collections.singletonMap(bucket, Collections.singletonList(record)),
                                offsets));
        ScanRecord projected = result.records(bucket).get(0);
        assertThat(projected.getTableId()).isEqualTo(7);
        assertThat(projected.getSchemaId()).isEqualTo(2);
        assertThat(projected.logOffset()).isEqualTo(13);
        assertThat(projected.timestamp()).isEqualTo(99);
        assertThat(projected.getChangeType()).isEqualTo(ChangeType.DELETE);
        assertThat(projected.getSizeInBytes()).isEqualTo(111);
        assertThat(projected.getRow().getVariant(0).getLong()).isEqualTo(5);
        assertThat(result.records(progressOnly)).isEmpty();
        assertThat(result.consumedUpToOffset(bucket)).isEqualTo(14);
        assertThat(result.consumedUpToOffset(progressOnly)).isEqualTo(20);
    }
}
