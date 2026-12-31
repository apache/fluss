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

package org.apache.fluss.client.write;

import org.apache.fluss.client.write.VariantShreddingManager.BatchStatistics;
import org.apache.fluss.client.write.VariantShreddingManager.TableState;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantStatisticsCollector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the sampling lifecycle independently of batch storage. */
class VariantShreddingManagerTest {
    private static final Schema SCHEMA =
            Schema.newBuilder().column("payload", DataTypes.VARIANT()).build();
    private static final Variant TEXT = Variant.fromJson("{\"x\":\"text\"}");
    private static final Variant BOOLEAN = Variant.fromJson("{\"y\":true}");

    @Test
    void testAlternatingBatchesRetainBothFieldSets() {
        TableState state = manager(4).forTable(tableInfo(1, 1, SCHEMA));
        Variant first = Variant.fromJson("{\"a\":1,\"b\":true}");
        Variant second = Variant.fromJson("{\"c\":\"text\",\"d\":2}");
        for (int i = 0; i < 12; i++) {
            report(state, i % 2 == 0 ? first : second, 4);
            Map<String, ShreddingSchema> layouts = state.schemaForNextBatch();
            if (i >= 3) {
                assertThat(layouts.get("payload").getFields())
                        .extracting(ShreddedField::getFieldName)
                        .containsExactly("a", "b", "c", "d");
            }
        }
    }

    @Test
    void testLatestCompleteWindowRecoversChangedTypes() {
        TableState state = manager(10).forTable(tableInfo(1, 1, SCHEMA));
        Variant original = Variant.fromJson("{\"stable\":true,\"x\":true}");
        Variant changed = Variant.fromJson("{\"stable\":true,\"x\":\"text\"}");
        report(state, original, 30);
        Map<String, ShreddingSchema> initial = state.schemaForNextBatch();
        report(state, changed, 2);
        assertThat(state.schemaForNextBatch()).isSameAs(initial);

        report(state, changed, 8);
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(
                        new ShreddedField("stable", DataTypes.BOOLEAN()),
                        new ShreddedField("x", DataTypes.STRING()));

        report(state, original, 10);
        assertThat(state.schemaForNextBatch()).isEqualTo(initial);
    }

    @Test
    void testWindowsAndImmutableLayouts() {
        TableState state = manager(4).forTable(tableInfo(1, 1, SCHEMA));
        assertThat(state.schemaForNextBatch()).isEmpty();
        report(state, TEXT, 2);
        assertThat(state.schemaForNextBatch()).isEmpty();
        report(state, TEXT, 2);
        Map<String, ShreddingSchema> textLayout = state.schemaForNextBatch();
        assertThat(textLayout).containsOnlyKeys("payload");
        assertThat(textLayout.get("payload").getFields())
                .containsExactly(new ShreddedField("x", DataTypes.STRING()));
        assertThatThrownBy(textLayout::clear).isInstanceOf(UnsupportedOperationException.class);

        // Incomplete windows leave the layout unchanged; complete windows gradually replace
        // history.
        report(state, TEXT, 4);
        assertThat(state.schemaForNextBatch()).isEqualTo(textLayout);
        report(state, BOOLEAN, 2);
        assertThat(state.schemaForNextBatch()).isEqualTo(textLayout);
        report(state, BOOLEAN, 2);
        assertThat(state.schemaForNextBatch()).isEqualTo(textLayout);
        for (int i = 0; i < 3; i++) {
            report(state, BOOLEAN, 4);
            state.schemaForNextBatch();
        }
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("y", DataTypes.BOOLEAN()));
        assertThat(textLayout.get("payload").getFields())
                .containsExactly(new ShreddedField("x", DataTypes.STRING()));

        for (int i = 0; i < 4; i++) {
            report(state, Variant.fromJson("{\"y\":\"changed type\"}"), 4);
            state.schemaForNextBatch();
        }
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("y", DataTypes.STRING()));
        for (int i = 0; i < 4; i++) {
            BatchStatistics batch = state.newBatchStatistics();
            batch.observe(GenericRow.of((Object) null));
            batch.observe(GenericRow.of(Variant.fromJson("null")));
            batch.observe(GenericRow.of(Variant.fromJson("{}")));
            batch.observe(GenericRow.of(Variant.fromJson("[]")));
            state.merge(batch);
            state.schemaForNextBatch();
        }
        assertThat(state.schemaForNextBatch()).isEmpty();
    }

    @Test
    void testSmallBatchesAccumulateWithoutLosingSamples() {
        TableState state = manager(1000).forTable(tableInfo(1, 1, SCHEMA));
        for (int i = 0; i < 9; i++) {
            report(state, TEXT, 100);
            assertThat(state.schemaForNextBatch()).isEmpty();
        }
        report(state, TEXT, 100);
        Map<String, ShreddingSchema> initial = state.schemaForNextBatch();
        assertThat(initial.get("payload").getFields())
                .containsExactly(new ShreddedField("x", DataTypes.STRING()));
        for (int i = 0; i < 9; i++) {
            report(state, BOOLEAN, 100);
            assertThat(state.schemaForNextBatch()).isSameAs(initial);
        }
        report(state, BOOLEAN, 100);
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(
                        new ShreddedField("x", DataTypes.STRING()),
                        new ShreddedField("y", DataTypes.BOOLEAN()));
    }

    @Test
    void testWindowsAreWeightedByRowsAndEventuallyExpire() {
        TableState state = manager(4).forTable(tableInfo(1, 1, SCHEMA));
        report(state, TEXT, 1000);
        Map<String, ShreddingSchema> initial = state.schemaForNextBatch();
        for (int i = 0; i < 3; i++) {
            report(state, BOOLEAN, 4);
            assertThat(state.schemaForNextBatch()).isEqualTo(initial);
        }
        report(state, BOOLEAN, 4);
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("y", DataTypes.BOOLEAN()));
    }

    @Test
    void testEvictionRestoresFieldsExcludedByStatisticsLimit() {
        TableState state = manager(1).forTable(tableInfo(1, 1, SCHEMA));
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < VariantStatisticsCollector.DEFAULT_MAX_TRACKED_FIELDS; i++) {
            if (i != 0) {
                json.append(',');
            }
            json.append("\"f").append(i).append("\":1");
        }
        report(state, Variant.fromJson(json.append('}').toString()), 1);
        assertThat(state.schemaForNextBatch().get("payload").getFields()).hasSize(100);
        for (int i = 0; i < 4; i++) {
            report(state, Variant.fromJson("{\"z\":true}"), 1);
            state.schemaForNextBatch();
        }
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("z", DataTypes.BOOLEAN()));
    }

    @Test
    void testBatchObservationIsIndependentOfSharedState() throws Exception {
        TableState state = manager(4).forTable(tableInfo(1, 1, SCHEMA));
        BatchStatistics batch = state.newBatchStatistics();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            synchronized (state) {
                executor.submit(
                                () -> {
                                    for (int i = 0; i < 4; i++) {
                                        batch.observe(GenericRow.of(TEXT));
                                    }
                                })
                        .get(10, TimeUnit.SECONDS);
                assertThat(state.schemaForNextBatch()).isEmpty();
            }
            state.merge(batch);
            assertThat(state.schemaForNextBatch().get("payload").getFields())
                    .containsExactly(new ShreddedField("x", DataTypes.STRING()));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testConcurrentBucketsShareOneSampleWindow() throws Exception {
        VariantShreddingManager manager = manager(4000);
        TableInfo table = tableInfo(1, 1, SCHEMA);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CompletableFuture<?>[] futures = new CompletableFuture<?>[4];
            for (int i = 0; i < futures.length; i++) {
                futures[i] =
                        CompletableFuture.runAsync(
                                () -> report(manager.forTable(table), TEXT, 1000), executor);
            }
            CompletableFuture.allOf(futures).get(10, TimeUnit.SECONDS);
            assertThat(manager.forTable(table).schemaForNextBatch().get("payload").getFields())
                    .containsExactly(new ShreddedField("x", DataTypes.STRING()));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testWriterTableAndSchemaIsolation() {
        VariantShreddingManager manager = manager(2);
        TableInfo original = tableInfo(1, 1, SCHEMA);
        TableState state = manager.forTable(original);
        report(state, TEXT, 2);
        assertThat(manager.forTable(original)).isSameAs(state);
        assertThat(state.schemaForNextBatch()).isNotEmpty();

        // A recreated table can have the same path and schema id, but a different table id.
        assertThat(manager.forTable(tableInfo(2, 1, SCHEMA)).schemaForNextBatch()).isEmpty();
        TableState newSchema = manager.forTable(tableInfo(1, 2, SCHEMA));
        assertThat(newSchema.schemaForNextBatch()).isEmpty();
        report(newSchema, BOOLEAN, 2);
        assertThat(newSchema.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("y", DataTypes.BOOLEAN()));
        assertThat(state.schemaForNextBatch().get("payload").getFields())
                .containsExactly(new ShreddedField("x", DataTypes.STRING()));
        assertThat(manager(2).forTable(original).schemaForNextBatch()).isEmpty();
        manager.clear();
        assertThat(manager.forTable(original).schemaForNextBatch()).isEmpty();
    }

    @Test
    void testColumnIsolationAndNullsInPresenceDenominator() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD, 0.75);
        TableState state =
                new VariantShreddingManager(conf)
                        .forTable(
                                tableInfo(
                                        1,
                                        1,
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("left", DataTypes.VARIANT())
                                                .column("right", DataTypes.VARIANT())
                                                .build()));
        BatchStatistics batch = state.newBatchStatistics();
        batch.observe(GenericRow.of(1, TEXT, BOOLEAN));
        batch.observe(GenericRow.of(2, TEXT, BOOLEAN));
        batch.observe(GenericRow.of(3, Variant.fromJson("{\"x\":null}"), null));
        batch.observe(GenericRow.of(4, Variant.fromJson("{}"), Variant.fromJson("null")));
        state.merge(batch);
        Map<String, ShreddingSchema> layouts = state.schemaForNextBatch();
        assertThat(layouts).containsOnlyKeys("left");
        assertThat(layouts.get("left").getFields())
                .containsExactly(new ShreddedField("x", DataTypes.STRING()));
    }

    @Test
    void testDefaults() {
        Configuration conf = new Configuration();
        assertThat(conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED)).isFalse();
        assertThat(new VariantShreddingManager(conf).forTable(tableInfo(1, 1, SCHEMA))).isNull();
        assertThat(conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD))
                .isEqualTo(0.5);
        assertThat(
                        conf.get(
                                ConfigOptions
                                        .CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD))
                .isEqualTo(0.9);
        assertThat(conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS))
                .isEqualTo(100);
        assertThat(conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE))
                .isEqualTo(1000);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        TableState state = new VariantShreddingManager(conf).forTable(tableInfo(1, 1, SCHEMA));
        report(state, TEXT, 999);
        assertThat(state.schemaForNextBatch()).isEmpty();
        report(state, TEXT, 1);
        assertThat(state.schemaForNextBatch()).isNotEmpty();
    }

    @Test
    void testDisabledAndNonVariantSchemas() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, false);
        assertThat(new VariantShreddingManager(conf).forTable(tableInfo(1, 1, SCHEMA))).isNull();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS, 0);
        assertThat(new VariantShreddingManager(conf).forTable(tableInfo(1, 1, SCHEMA))).isNull();
        assertThat(
                        manager(1)
                                .forTable(
                                        tableInfo(
                                                1,
                                                1,
                                                Schema.newBuilder()
                                                        .column("id", DataTypes.INT())
                                                        .column(
                                                                "nested",
                                                                DataTypes.ARRAY(
                                                                        DataTypes.VARIANT()))
                                                        .build())))
                .isNull();
    }

    @ParameterizedTest
    @ValueSource(
            doubles = {-0.1, 1.1, Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY})
    void testInvalidThresholds(double value) {
        assertInvalid(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD, value);
        assertInvalid(
                ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD, value);
    }

    @Test
    void testInvalidCounts() {
        assertInvalid(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS, -1);
        assertInvalid(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 0);
        assertInvalid(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, -1);
    }

    @ParameterizedTest
    @ValueSource(doubles = {0, 1})
    void testThresholdBoundaries(double value) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD, value);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD, value);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 1);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS, 1);
        TableState state = new VariantShreddingManager(conf).forTable(tableInfo(1, 1, SCHEMA));
        report(state, TEXT, 1);
        assertThat(state.schemaForNextBatch())
                .isEqualTo(
                        Collections.singletonMap(
                                "payload",
                                new ShreddingSchema(
                                        "payload",
                                        Collections.singletonList(
                                                new ShreddedField("x", DataTypes.STRING())))));
    }

    private static <T> void assertInvalid(ConfigOption<T> option, T value) {
        Configuration conf = new Configuration();
        conf.set(option, value);
        assertThatThrownBy(() -> new VariantShreddingManager(conf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(option.key());
    }

    private static VariantShreddingManager manager(int minSampleSize) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, minSampleSize);
        return new VariantShreddingManager(conf);
    }

    private static void report(TableState state, Variant value, int count) {
        BatchStatistics batch = state.newBatchStatistics();
        for (int i = 0; i < count; i++) {
            batch.observe(GenericRow.of(value));
        }
        state.merge(batch);
    }

    private static TableInfo tableInfo(long tableId, int schemaId, Schema schema) {
        return TableInfo.of(
                TablePath.of("db", "table"),
                tableId,
                schemaId,
                TableDescriptor.builder().schema(schema).distributedBy(1).build(),
                "",
                0,
                0);
    }
}
