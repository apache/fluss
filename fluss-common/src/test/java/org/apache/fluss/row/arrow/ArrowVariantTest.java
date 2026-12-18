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

package org.apache.fluss.row.arrow;

import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.columnar.VariantColumnVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarBinaryVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Field;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.ArrowUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.compression.ArrowCompressionInfo.NO_COMPRESSION;
import static org.apache.fluss.row.BinaryString.fromString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests unshredded Variant storage, null semantics, and Arrow batch reuse. */
class ArrowVariantTest {

    private static final int BUFFER_SIZE = 1024 * 1024;
    private static final RowType ROW_TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("payload", DataTypes.VARIANT()));

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRoundTripAcrossReusedBatches(boolean compressed) throws IOException {
        Variant object = Variant.fromJson("{\"name\":\"first\",\"items\":[1,null,true]}");
        Variant array = Variant.fromJson("[\"text\",{},[]]");
        Variant jsonNull = Variant.fromJson("null");
        List<List<GenericRow>> batches =
                Arrays.asList(
                        Arrays.asList(
                                GenericRow.of(0, object),
                                GenericRow.of(1, array),
                                GenericRow.of(2, null),
                                GenericRow.of(3, jsonNull),
                                GenericRow.of(4, Variant.fromJson("true")),
                                GenericRow.of(5, Variant.fromJson("123")),
                                GenericRow.of(6, Variant.fromJson("1.25")),
                                GenericRow.of(7, Variant.fromJson("\"hello\""))),
                        Arrays.asList(
                                GenericRow.of(8, null),
                                GenericRow.of(9, jsonNull),
                                GenericRow.of(10, Variant.fromJson("{\"second\":2}"))),
                        Collections.singletonList(GenericRow.of(11, null)));
        ArrowCompressionInfo compression = compressed ? DEFAULT_COMPRESSION : NO_COMPRESSION;
        List<Variant> retainedValues = new ArrayList<>();
        List<Variant> expectedValues = new ArrayList<>();
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(ROW_TYPE), allocator);
                ArrowWriterPool pool = new ArrowWriterPool(allocator)) {
            ArrowWriter previous = null;
            for (List<GenericRow> batch : batches) {
                try (ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, ROW_TYPE, compression)) {
                    if (previous != null) {
                        assertThat(writer).isSameAs(previous);
                    }
                    for (GenericRow row : batch) {
                        writer.writeRow(row);
                    }
                    ArrowReader reader = readBatch(writer, root, allocator, ROW_TYPE);
                    assertThat(reader.getRowCount()).isEqualTo(batch.size());
                    StructVector storage = (StructVector) root.getVector("payload");
                    for (int i = 0; i < batch.size(); i++) {
                        GenericRow expected = batch.get(i);
                        InternalRow actual = reader.read(i);
                        assertThat(actual.getInt(0)).isEqualTo(expected.getInt(0));
                        assertThat(actual.isNullAt(1)).isEqualTo(expected.isNullAt(1));
                        assertThat(storage.isNull(i)).isEqualTo(expected.isNullAt(1));
                        Variant value = actual.getVariant(1);
                        if (expected.isNullAt(1)) {
                            assertThat(value).isNull();
                        } else {
                            assertVariant(value, expected.getVariant(1));
                            assertThat(storage.getChild("metadata", VarBinaryVector.class).get(i))
                                    .isEqualTo(expected.getVariant(1).metadata());
                            assertThat(storage.getChild("value", VarBinaryVector.class).get(i))
                                    .isEqualTo(expected.getVariant(1).value());
                            retainedValues.add(value);
                            expectedValues.add(expected.getVariant(1));
                        }
                    }
                    previous = writer;
                }
            }
        }
        // Returned values must remain usable after the reader loads another batch and closes.
        for (int i = 0; i < retainedValues.size(); i++) {
            assertVariant(retainedValues.get(i), expectedValues.get(i));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLargeVariantSizeAndCompressionEstimate(boolean compressed) throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.VARIANT());
        GenericRow row = largeVariantRow();
        ArrowCompressionInfo compression = compressed ? DEFAULT_COMPRESSION : NO_COMPRESSION;
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, rowType, compression)) {
            writer.writeRow(row);
            writer.writeRow(row);
            int estimatedSize = writer.estimatedSizeInBytes();
            ManagedPagedOutputView output =
                    new ManagedPagedOutputView(new TestingMemorySegmentPool(2 * BUFFER_SIZE));
            int serializedSize = writer.serializeToOutputView(output, 0);
            assertThat(output.getWrittenSegments()).hasSize(1);
            assertThat(serializedSize).isEqualTo(output.getCurrentPositionInSegment());
            if (compressed) {
                assertThat(estimatedSize).isGreaterThan(serializedSize);
                assertThat(writer.getCompressionRatioEstimator().estimation()).isLessThan(1.0f);
            } else {
                assertThat(estimatedSize).isEqualTo(serializedSize);
                assertThat(writer.getCompressionRatioEstimator().estimation()).isEqualTo(1.0f);
            }
        }
    }

    @Test
    void testLargeVariantFillsBatch() {
        RowType rowType = DataTypes.ROW(DataTypes.VARIANT());
        GenericRow row = largeVariantRow();
        try (BufferAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, rowType, NO_COMPRESSION)) {
            writer.writeRow(row);
            assertThat(writer.isFull()).isFalse();
            writer.writeRow(row);
            assertThat(writer.isFull()).isTrue();
            assertThatThrownBy(() -> writer.writeRow(row))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("arrow batch size is full");
            assertThat(writer.getRecordsCount()).isEqualTo(2);
        }
    }

    @Test
    void testCapacityGrowth() throws IOException {
        Variant value = Variant.fromJson("{\"key\":[1,2,3]}");
        int count = ArrowWriter.INITIAL_CAPACITY * 2 + 1;
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(ROW_TYPE), allocator);
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, ROW_TYPE, NO_COMPRESSION)) {
            for (int i = 0; i < count; i++) {
                writer.writeRow(GenericRow.of(i, i % 3 == 0 ? null : value));
            }
            ArrowReader reader = readBatch(writer, root, allocator, ROW_TYPE);
            assertThat(reader.getRowCount()).isEqualTo(count);
            for (int i = 0; i < count; i++) {
                InternalRow row = reader.read(i);
                assertThat(row.getInt(0)).isEqualTo(i);
                assertThat(row.isNullAt(1)).isEqualTo(i % 3 == 0);
                if (!row.isNullAt(1)) {
                    assertVariant(row.getVariant(1), value);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNestedVariantValuesAcrossReusedBatches(boolean compressed) throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.ROW(DataTypes.FIELD("v", DataTypes.VARIANT())),
                        DataTypes.ARRAY(DataTypes.VARIANT()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()));
        Variant value = Variant.fromJson("{\"nested\":[1,2]}");
        Variant nextValue = Variant.fromJson("{\"second\":[false,3]}");
        Variant jsonNull = Variant.fromJson("null");
        List<GenericRow> firstBatch =
                Arrays.asList(
                        GenericRow.of(
                                GenericRow.of(value),
                                GenericArray.of(value, null, jsonNull),
                                GenericMap.of(fromString("a"), value, fromString("b"), null)),
                        GenericRow.of(
                                GenericRow.of(jsonNull),
                                GenericArray.of(jsonNull, value),
                                GenericMap.of(fromString("c"), jsonNull)));
        List<List<GenericRow>> batches =
                Arrays.asList(
                        firstBatch,
                        Collections.singletonList(
                                GenericRow.of(
                                        GenericRow.of((Object) null),
                                        GenericArray.of(null, nextValue),
                                        GenericMap.of(
                                                fromString("c"),
                                                null,
                                                fromString("d"),
                                                nextValue))));
        ArrowCompressionInfo compression = compressed ? DEFAULT_COMPRESSION : NO_COMPRESSION;
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(rowType), allocator);
                ArrowWriterPool pool = new ArrowWriterPool(allocator)) {
            ArrowWriter previous = null;
            for (List<GenericRow> rows : batches) {
                try (ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, rowType, compression)) {
                    if (previous != null) {
                        assertThat(writer).isSameAs(previous);
                    }
                    for (GenericRow row : rows) {
                        writer.writeRow(row);
                    }
                    ArrowReader reader = readBatch(writer, root, allocator, rowType);
                    assertThat(reader.getRowCount()).isEqualTo(rows.size());
                    for (int i = 0; i < rows.size(); i++) {
                        InternalRow actual = reader.read(i);
                        GenericRow expected = rows.get(i);
                        InternalRow actualNested = actual.getRow(0, 1);
                        InternalRow expectedNested = expected.getRow(0, 1);
                        assertThat(actualNested.isNullAt(0)).isEqualTo(expectedNested.isNullAt(0));
                        if (expectedNested.isNullAt(0)) {
                            assertThat(actualNested.getVariant(0)).isNull();
                        } else {
                            assertVariant(actualNested.getVariant(0), expectedNested.getVariant(0));
                        }
                        assertArray(actual.getArray(1), expected.getArray(1));
                        assertArray(actual.getMap(2).valueArray(), expected.getMap(2).valueArray());
                    }
                    previous = writer;
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testVariantMapKeys(boolean compressed) throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.VARIANT(), DataTypes.STRING()));
        GenericMap expected =
                GenericMap.of(
                        Variant.fromJson("{\"key\":1}"), fromString("object"),
                        Variant.fromJson("null"), fromString("json-null"),
                        Variant.fromJson("123"), null);
        ArrowCompressionInfo compression = compressed ? DEFAULT_COMPRESSION : NO_COMPRESSION;
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(rowType), allocator);
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                ArrowWriter writer =
                        pool.getOrCreateWriter(1L, 1, BUFFER_SIZE, rowType, compression)) {
            writer.writeRow(GenericRow.of(expected));
            ArrowReader reader = readBatch(writer, root, allocator, rowType);
            assertThat(reader.getRowCount()).isEqualTo(1);
            InternalMap actual = reader.read(0).getMap(0);
            assertThat(actual.size()).isEqualTo(expected.size());
            assertArray(actual.keyArray(), expected.keyArray());
            for (int i = 0; i < expected.size(); i++) {
                assertThat(actual.valueArray().isNullAt(i))
                        .isEqualTo(expected.valueArray().isNullAt(i));
                if (!expected.valueArray().isNullAt(i)) {
                    assertThat(actual.valueArray().getString(i))
                            .isEqualTo(expected.valueArray().getString(i));
                }
            }
        }
    }

    @Test
    void testReorderedStorageChildren() {
        Field original = ArrowUtils.toArrowSchema(ROW_TYPE).getFields().get(1);
        List<Field> children = new ArrayList<>(original.getChildren());
        Collections.reverse(children);
        Field reordered = new Field("payload", original.getFieldType(), children);
        Variant expected = Variant.fromJson("{\"field\":1}");
        try (BufferAllocator allocator = new RootAllocator();
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(
                                new Schema(Collections.singletonList(reordered)), allocator)) {
            root.allocateNew();
            ArrowUtils.createArrowFieldWriter(root.getVector(0), DataTypes.VARIANT())
                    .write(0, GenericRow.of(expected), 0, true);
            root.setRowCount(1);
            VariantColumnVector vector =
                    (VariantColumnVector)
                            ArrowUtils.createArrowColumnVector(
                                    root.getVector(0), DataTypes.VARIANT());
            assertThat(vector.isNullAt(0)).isFalse();
            assertVariant(vector.getVariant(0), expected);
        }
    }

    private static GenericRow largeVariantRow() {
        char[] chars = new char[600 * 1024];
        Arrays.fill(chars, 'x');
        return GenericRow.of(Variant.ofString(new String(chars)));
    }

    private static ArrowReader readBatch(
            ArrowWriter writer, VectorSchemaRoot root, BufferAllocator allocator, RowType rowType)
            throws IOException {
        ManagedPagedOutputView output =
                new ManagedPagedOutputView(new TestingMemorySegmentPool(BUFFER_SIZE));
        int size = writer.serializeToOutputView(output, 0);
        assertThat(output.getWrittenSegments()).hasSize(1);
        return ArrowUtils.createArrowReader(
                output.getCurrentSegment(), 0, size, root, allocator, rowType);
    }

    private static void assertArray(InternalArray actual, InternalArray expected) {
        assertThat(actual.size()).isEqualTo(expected.size());
        for (int i = 0; i < expected.size(); i++) {
            assertThat(actual.isNullAt(i)).isEqualTo(expected.isNullAt(i));
            if (!expected.isNullAt(i)) {
                assertVariant(actual.getVariant(i), expected.getVariant(i));
            }
        }
    }

    private static void assertVariant(Variant actual, Variant expected) {
        assertThat(actual.metadata()).isEqualTo(expected.metadata());
        assertThat(actual.value()).isEqualTo(expected.value());
        assertThat(actual.toJson()).isEqualTo(expected.toJson());
        assertThat(actual.isNull()).isEqualTo(expected.isNull());
    }
}
