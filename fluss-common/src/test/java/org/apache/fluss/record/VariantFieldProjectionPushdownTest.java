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
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies field hints against each batch's physical schema and actual returned buffers. */
class VariantFieldProjectionPushdownTest {
    private static final RowType TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("v", DataTypes.VARIANT()),
                    DataTypes.FIELD("tail", DataTypes.INT()));
    private static final List<Variant> VALUES =
            Arrays.asList(
                    Variant.fromJson("{\"x\":7,\"other\":\"unselected\",\"residual\":[1,null]}"),
                    Variant.fromJson("{\"x\":\"text\",\"other\":\"unselected\"}"),
                    Variant.fromJson("{\"x\":null,\"other\":\"unselected\"}"),
                    Variant.fromJson("{\"other\":\"unselected\"}"),
                    Variant.fromJson("null"),
                    null,
                    Variant.fromJson("{\"x\":{\"nested\":3},\"other\":\"unselected\"}"));
    @TempDir private Path tempDir;

    @ParameterizedTest
    @EnumSource(ArrowCompressionType.class)
    void testPrunedBuffersAcrossLayoutsAndFallbacks(ArrowCompressionType compression)
            throws Exception {
        ArrowCompressionInfo info = new ArrowCompressionInfo(compression, -1);
        TestingSchemaGetter getter = new TestingSchemaGetter(1, TYPE);
        List<Map<String, ShreddingSchema>> layouts =
                Arrays.asList(
                        layout(DataTypes.TINYINT()),
                        layout(DataTypes.STRING()),
                        Collections.emptyMap(),
                        layout(DataTypes.TINYINT()));
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                FileLogRecords file = FileLogRecords.open(tempDir.resolve("fields.log").toFile())) {
            for (Map<String, ShreddingSchema> layout : layouts) {
                file.append(write(pool, info, layout));
            }
            file.flush();
            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            // Reuse the same cache across different hints and whole-column requests.
            for (String selected : Arrays.asList("x", "other", "residual", "missing", null, "x")) {
                projection.setCurrentProjection(
                        1,
                        getter,
                        info,
                        new int[] {1, 2},
                        selected == null
                                ? Collections.emptyMap()
                                : Collections.singletonMap(1, Collections.singletonList(selected)));
                int batchIndex = 0;
                try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                TYPE.project(new int[] {1, 2}), 1, getter, true)) {
                    for (LogRecordBatch batch :
                            projection
                                    .project(
                                            file.channel(),
                                            0,
                                            file.sizeInBytes(),
                                            Integer.MAX_VALUE)
                                    .batches()) {
                        try (CloseableIterator<LogRecord> records = batch.records(context)) {
                            for (Variant expected : VALUES) {
                                InternalRow row = records.next().getRow();
                                assertThat(row.getInt(1)).isEqualTo(123);
                                Variant actual = row.getVariant(0);
                                if (expected == null || selected == null || !expected.isObject()) {
                                    assertThat(actual).isEqualTo(expected);
                                } else {
                                    assertThat(actual.getFieldByName(selected))
                                            .isEqualTo(expected.getFieldByName(selected));
                                }
                            }
                            assertThat(records.hasNext()).isFalse();
                        }
                        try (ArrowBatchData data = batch.loadArrowBatch(context)) {
                            org.apache.arrow.vector.types.pojo.Field variant =
                                    data.getVectorSchemaRoot().getVector("v").getField();
                            assertThat(
                                            variant.getChildren().stream()
                                                    .map(
                                                            org.apache.arrow.vector.types.pojo.Field
                                                                    ::getName))
                                    .contains("metadata", "value");
                            List<org.apache.arrow.vector.types.pojo.Field> fields =
                                    variant.getChildren().stream()
                                            .filter(f -> f.getName().equals("typed_value"))
                                            .flatMap(f -> f.getChildren().stream())
                                            .collect(Collectors.toList());
                            List<String> expectedNames =
                                    layouts.get(batchIndex).isEmpty()
                                            ? Collections.emptyList()
                                            : selected == null
                                                    ? Arrays.asList("other", "x")
                                                    : selected.equals("x")
                                                                    || selected.equals("other")
                                                            ? Collections.singletonList(selected)
                                                            : Collections.emptyList();
                            assertThat(
                                            fields.stream()
                                                    .map(
                                                            org.apache.arrow.vector.types.pojo.Field
                                                                    ::getName))
                                    .containsExactlyElementsOf(expectedNames);
                            for (org.apache.arrow.vector.types.pojo.Field field : fields) {
                                assertThat(
                                                field.getChildren().stream()
                                                        .map(
                                                                org.apache.arrow.vector.types.pojo
                                                                                .Field
                                                                        ::getName))
                                        .containsExactly("value", "typed_value");
                            }
                        }
                        batchIndex++;
                    }
                }
                assertThat(batchIndex).isEqualTo(layouts.size());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAddedVariantAndRemoteReads(boolean insertAfterId) throws Exception {
        TestingSchemaGetter getter = new TestingSchemaGetter(1, TYPE);
        List<Schema.Column> original = getter.getSchema(1).getColumns();
        Schema latest =
                insertAfterId
                        ? Schema.newBuilder()
                                .fromColumns(
                                        Arrays.asList(
                                                original.get(0),
                                                new Schema.Column(
                                                        "added", DataTypes.VARIANT(), null, 10),
                                                original.get(1),
                                                original.get(2)))
                                .build()
                        : Schema.newBuilder()
                                .fromRowType(TYPE)
                                .column("added", DataTypes.VARIANT())
                                .build();
        getter.updateLatestSchemaInfo(new SchemaInfo(latest, 2));
        TableInfo table =
                TableInfo.of(
                        TablePath.of("db", "evolution"),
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
        Projection requested =
                Projection.of(insertAfterId ? new int[] {1, 2, 3} : new int[] {3, 1, 2});
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                FileLogRecords file =
                        FileLogRecords.open(tempDir.resolve("history.log").toFile())) {
            file.append(
                    write(pool, ArrowCompressionInfo.NO_COMPRESSION, layout(DataTypes.TINYINT())));
            file.flush();
            FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
            Map<Integer, List<String>> hints = new HashMap<>();
            hints.put(requested.getProjection()[0], Collections.singletonList("other"));
            hints.put(requested.getProjection()[1], Collections.singletonList("x"));
            projection.setCurrentProjection(
                    1,
                    getter,
                    ArrowCompressionInfo.NO_COMPRESSION,
                    insertAfterId ? getter.getLatestSchemaInfo() : null,
                    requested.getProjectionInOrder(),
                    hints);
            for (boolean remote : new boolean[] {false, true}) {
                LogRecords input =
                        remote
                                ? file
                                : projection.project(
                                        file.channel(), 0, file.sizeInBytes(), Integer.MAX_VALUE);
                try (LogRecordReadContext context =
                        LogRecordReadContext.createReadContext(
                                table,
                                remote,
                                LogRecordReadContext.SchemaResolution.TARGET,
                                requested,
                                getter,
                                null)) {
                    int index = 0;
                    for (LogRecordBatch batch : input.batches()) {
                        InternalRow.FieldGetter[] getters =
                                context.getSelectedFieldGetters(batch.schemaId());
                        try (CloseableIterator<LogRecord> rows = batch.records(context)) {
                            while (rows.hasNext()) {
                                InternalRow row = rows.next().getRow();
                                assertThat(getters[0].getFieldOrNull(row)).isNull();
                                assertThat(getters[2].getFieldOrNull(row)).isEqualTo(123);
                                Variant actual = (Variant) getters[1].getFieldOrNull(row);
                                Variant expected = VALUES.get(index++);
                                assertThat(actual == null ? null : actual.getFieldByName("x"))
                                        .isEqualTo(
                                                expected == null
                                                        ? null
                                                        : expected.getFieldByName("x"));
                            }
                        }
                    }
                    assertThat(index).isEqualTo(VALUES.size());
                }
            }
        }
    }

    @Test
    void testInvalidHints() {
        FileLogProjection projection = new FileLogProjection(new ProjectionPushdownCache());
        TestingSchemaGetter getter = new TestingSchemaGetter(1, TYPE);
        for (int column : new int[] {-1, 0, 2, 4}) {
            assertThatThrownBy(
                            () ->
                                    projection.setCurrentProjection(
                                            1,
                                            getter,
                                            ArrowCompressionInfo.NO_COMPRESSION,
                                            new int[] {1},
                                            Collections.singletonMap(
                                                    column, Collections.singletonList("x"))))
                    .isInstanceOf(InvalidColumnProjectionException.class);
        }
    }

    private static Map<String, ShreddingSchema> layout(DataType type) {
        return Collections.singletonMap(
                "v",
                new ShreddingSchema(
                        "v",
                        Arrays.asList(
                                new ShreddedField("x", type),
                                new ShreddedField("other", DataTypes.STRING()))));
    }

    private static MemoryLogRecords write(
            ArrowWriterPool pool,
            ArrowCompressionInfo compression,
            Map<String, ShreddingSchema> layout)
            throws Exception {
        int size = 1024 * 1024;
        ArrowWriter writer = pool.getOrCreateShreddedWriter(1, 1, size, TYPE, compression, layout);
        PreAllocatedPagedOutputView output =
                new PreAllocatedPagedOutputView(
                        Collections.singletonList(MemorySegment.wrap(new byte[size])));
        try (MemoryLogRecordsArrowBuilder builder =
                MemoryLogRecordsArrowBuilder.builder(0L, (byte) 2, 1, writer, output, true)) {
            for (int i = 0; i < VALUES.size(); i++) {
                builder.append(ChangeType.APPEND_ONLY, GenericRow.of(i, VALUES.get(i), 123));
            }
            return MemoryLogRecords.pointToBytesView(builder.build());
        }
    }
}
