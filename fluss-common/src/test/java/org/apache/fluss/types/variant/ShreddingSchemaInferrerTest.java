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

package org.apache.fluss.types.variant;

import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ShreddingSchemaInferrer}. */
class ShreddingSchemaInferrerTest {
    @Test
    void testContainersCountAgainstTypeConsistency() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":1}"));
        collector.collect(Variant.fromJson("{\"a\":{}}"));
        assertThat(collector.getStatistics().get("a").getPresenceCount()).isEqualTo(2);
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .infer("v", collector.getStatistics(), collector.getTotalRecords())
                                .getFields())
                .isEmpty();
    }

    @Test
    void testJsonNullCountsAsPresent() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":1}"));
        collector.collect(Variant.fromJson("{\"a\":null}"));
        assertThat(collector.getStatistics().get("a").getPresenceCount()).isEqualTo(2);
    }

    @Test
    void testTiedCandidatesUseFieldNames() {
        Map<String, FieldStatistics> stats = new LinkedHashMap<>();
        for (String name : new String[] {"z", "a"}) {
            FieldStatistics field = new FieldStatistics(name);
            field.record(DataTypeRoot.BIGINT);
            stats.put(name, field);
        }
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .setMaxShreddedFields(1)
                                .infer("v", stats, 1)
                                .getFields())
                .containsExactly(new ShreddedField("a", DataTypes.BIGINT()));
    }

    @Test
    void testLiteralTopLevelNames() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a.b[0]\":1,\"\":true}"));
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .infer("v", collector.getStatistics(), 1)
                                .getFields())
                .containsExactly(
                        new ShreddedField("", DataTypes.BOOLEAN()),
                        new ShreddedField("a.b[0]", DataTypes.TINYINT()));
    }

    @Test
    void testUpdateReplacesChangedTypeImmediately() {
        ShreddingSchema current =
                new ShreddingSchema(
                        "v", Collections.singletonList(new ShreddedField("a", DataTypes.BIGINT())));
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":\"new\"}"));
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .update(current, collector.getStatistics(), 1))
                .hasValue(
                        new ShreddingSchema(
                                "v",
                                Collections.singletonList(
                                        new ShreddedField("a", DataTypes.STRING()))));
    }

    @ParameterizedTest
    @CsvSource({"4,false", "5,true", "6,true"})
    void testInclusivePresenceBoundary(int present, boolean selected) {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        for (int i = 0; i < 10; i++) {
            collector.collect(Variant.fromJson(i < present ? "{\"a\":1}" : "{}"));
        }
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(10)
                                .infer("v", collector.getStatistics(), 10)
                                .getFields())
                .hasSize(selected ? 1 : 0);
    }

    @ParameterizedTest
    @CsvSource({"8,false", "9,true", "10,true"})
    void testInclusiveConsistencyBoundary(int matching, boolean selected) {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        for (int i = 0; i < 10; i++) {
            collector.collect(Variant.fromJson(i < matching ? "{\"a\":1}" : "{\"a\":true}"));
        }
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(10)
                                .infer("v", collector.getStatistics(), 10)
                                .getFields())
                .hasSize(selected ? 1 : 0);
    }

    @ParameterizedTest
    @CsvSource({"8,false", "9,true", "10,true"})
    void testMixedIntegerWidthsCountAgainstConsistency(int matching, boolean selected) {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        for (int i = 0; i < 10; i++) {
            collector.collect(Variant.fromJson(i < matching ? "{\"a\":1}" : "{\"a\":200}"));
        }
        FieldStatistics field = collector.getStatistics().get("a");
        assertThat(field.dominantType()).isEqualTo(DataTypeRoot.TINYINT);
        assertThat(field.dominantTypeCount()).isEqualTo(matching);
        assertThat(field.typeConsistency()).isEqualTo(matching / 10.0);
        ShreddingSchema inferred =
                new ShreddingSchemaInferrer()
                        .setMinSampleSize(10)
                        .infer("v", collector.getStatistics(), collector.getTotalRecords());
        if (selected) {
            assertThat(inferred.getFields())
                    .containsExactly(new ShreddedField("a", DataTypes.TINYINT()));
        } else {
            assertThat(inferred.getFields()).isEmpty();
        }
    }

    @Test
    void testMinimumSampleAndEmptySamples() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        ShreddingSchemaInferrer inferrer = new ShreddingSchemaInferrer();
        assertThat(inferrer.infer("v", collector.getStatistics(), 0).getFields()).isEmpty();
        Variant row = Variant.fromJson("{\"a\":1}");
        for (int i = 0; i < 999; i++) {
            collector.collect(row);
        }
        assertThat(inferrer.infer("v", collector.getStatistics(), 999).getFields()).isEmpty();
        collector.collect(row);
        assertThat(inferrer.infer("v", collector.getStatistics(), 1000).getFields())
                .containsExactly(new ShreddedField("a", DataTypes.TINYINT()));
        assertThat(inferrer.infer("v", Collections.emptyMap(), 1000).getFields()).isEmpty();
        assertThat(
                        inferrer.setMaxShreddedFields(0)
                                .infer("v", collector.getStatistics(), 1000)
                                .getFields())
                .isEmpty();
    }

    @Test
    void testNullOnlyNeverSelectsTypeEvenAtZeroThresholds() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":null}"));
        FieldStatistics field = collector.getStatistics().get("a");
        assertThat(field.dominantType()).isNull();
        assertThat(field.dominantTypeCount()).isZero();
        assertThat(field.typeConsistency()).isZero();
        assertThat(new FieldStatistics("empty").presenceRatio(0)).isZero();
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .setPresenceThreshold(0)
                                .setTypeConsistencyThreshold(0)
                                .infer("v", collector.getStatistics(), 1)
                                .getFields())
                .isEmpty();
    }

    @Test
    void testJsonNullProvidesPresenceButNoTypeEvidence() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":1}"));
        collector.collect(Variant.fromJson("{\"a\":null}"));
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(2)
                                .setPresenceThreshold(1)
                                .setTypeConsistencyThreshold(1)
                                .infer("v", collector.getStatistics(), 2)
                                .getFields())
                .containsExactly(new ShreddedField("a", DataTypes.TINYINT()));
    }

    @Test
    void testRanksByMatchingValuesAndOrdersLayoutByName() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(Variant.fromJson("{\"a\":1,\"b\":null,\"z\":true}"));
        collector.collect(Variant.fromJson("{\"a\":null,\"b\":null,\"z\":true}"));
        collector.collect(Variant.fromJson("{\"b\":1,\"z\":true}"));
        ShreddingSchemaInferrer inferrer =
                new ShreddingSchemaInferrer().setMinSampleSize(1).setMaxShreddedFields(2);
        assertThat(inferrer.infer("v", collector.getStatistics(), 3).getFields())
                .containsExactly(
                        new ShreddedField("a", DataTypes.TINYINT()),
                        new ShreddedField("z", DataTypes.BOOLEAN()));
    }

    @Test
    void testTiedTypesAreIndependentOfObservationOrder() {
        for (boolean reverse : Arrays.asList(false, true)) {
            FieldStatistics stats = new FieldStatistics("a");
            stats.record(reverse ? DataTypeRoot.STRING : DataTypeRoot.BIGINT);
            stats.record(reverse ? DataTypeRoot.BIGINT : DataTypeRoot.STRING);
            assertThat(stats.dominantType()).isEqualTo(DataTypeRoot.BIGINT);
            assertThat(
                            new ShreddingSchemaInferrer()
                                    .setMinSampleSize(1)
                                    .setTypeConsistencyThreshold(0.5)
                                    .infer("v", Collections.singletonMap("a", stats), 2)
                                    .getFields())
                    .containsExactly(new ShreddedField("a", DataTypes.BIGINT()));
        }
    }

    @Test
    void testUpdateWithChangingDistributionAndFieldLimit() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        ShreddingSchemaInferrer inferrer =
                new ShreddingSchemaInferrer().setMinSampleSize(2).setMaxShreddedFields(1);
        collector.collect(Variant.fromJson("{\"a\":1,\"b\":true}"));
        collector.collect(Variant.fromJson("{\"a\":2}"));
        ShreddingSchema current = inferrer.infer("v", collector.getStatistics(), 2);
        assertThat(current.getFields())
                .containsExactly(new ShreddedField("a", DataTypes.TINYINT()));
        assertThat(inferrer.update(current, collector.getStatistics(), 2)).isEmpty();
        collector.reset();
        collector.collect(Variant.fromJson("{\"a\":3,\"b\":true}"));
        assertThat(inferrer.update(current, collector.getStatistics(), 1)).isEmpty();
        collector.collect(Variant.fromJson("{\"b\":false}"));
        assertThat(inferrer.update(current, collector.getStatistics(), 2))
                .hasValue(
                        new ShreddingSchema(
                                "v",
                                Collections.singletonList(
                                        new ShreddedField("b", DataTypes.BOOLEAN()))));
        collector.reset();
        collector.collect(Variant.fromJson("{}"));
        collector.collect(Variant.ofNull());
        assertThat(inferrer.update(current, collector.getStatistics(), 2))
                .hasValue(new ShreddingSchema("v", Collections.emptyList()));
    }

    @ParameterizedTest
    @ValueSource(
            doubles = {-0.1, 1.1, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY})
    void testInvalidThresholds(double threshold) {
        assertThatThrownBy(() -> new ShreddingSchemaInferrer().setPresenceThreshold(threshold))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () -> new ShreddingSchemaInferrer().setTypeConsistencyThreshold(threshold))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testInvalidSizes() {
        ShreddingSchemaInferrer inferrer = new ShreddingSchemaInferrer();
        assertThatThrownBy(() -> inferrer.setMaxShreddedFields(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> inferrer.setMinSampleSize(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> inferrer.infer("v", Collections.emptyMap(), -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                inferrer.update(
                                        new ShreddingSchema("v", Collections.emptyList()),
                                        Collections.emptyMap(),
                                        -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
