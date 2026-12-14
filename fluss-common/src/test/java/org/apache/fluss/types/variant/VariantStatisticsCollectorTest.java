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

import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ByteArraySlice;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link VariantStatisticsCollector}. */
class VariantStatisticsCollectorTest {
    @Test
    void testNullMissingAndNonObjectRows() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(null);
        collector.collect(Variant.ofNull());
        collector.collect(Variant.ofInt(1));
        collector.collect(Variant.fromJson("[]"));
        collector.collect(Variant.fromJson("{}"));
        collector.collect(Variant.fromJson("{\"a\":null}"));
        collector.collect(Variant.fromJson("{\"a\":1}"));
        FieldStatistics field = collector.getStatistics().get("a");
        assertThat(collector.getTotalRecords()).isEqualTo(7);
        assertThat(field.getPresenceCount()).isEqualTo(2);
        assertThat(field.getNullCount()).isEqualTo(1);
        assertThat(field.presenceRatio(7)).isEqualTo(2.0 / 7);
        assertThat(field.typeConsistency()).isEqualTo(1);
        assertThat(field.dominantType()).isEqualTo(DataTypeRoot.TINYINT);
        assertThat(field.dominantTypeCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("supportedValues")
    void testSupportedTypes(byte[] value, DataType expectedType) {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(objectWithValue(value));
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .infer("v", collector.getStatistics(), 1)
                                .getFields())
                .containsExactly(new ShreddedField("a", expectedType));
    }

    private static Stream<Arguments> supportedValues() {
        return Stream.of(
                Arguments.of(VariantUtil.encodeBoolean(true), DataTypes.BOOLEAN()),
                Arguments.of(VariantUtil.encodeBoolean(false), DataTypes.BOOLEAN()),
                Arguments.of(VariantUtil.encodeByte((byte) 1), DataTypes.TINYINT()),
                Arguments.of(VariantUtil.encodeShort((short) 128), DataTypes.SMALLINT()),
                Arguments.of(VariantUtil.encodeInt(100000), DataTypes.INT()),
                Arguments.of(VariantUtil.encodeLong(Long.MAX_VALUE), DataTypes.BIGINT()),
                Arguments.of(VariantUtil.encodeFloat(1.5f), DataTypes.FLOAT()),
                Arguments.of(VariantUtil.encodeDouble(1.5), DataTypes.DOUBLE()),
                Arguments.of(Variant.ofString("short").value(), DataTypes.STRING()),
                Arguments.of(
                        Variant.ofString(String.join("", Collections.nCopies(100, "a"))).value(),
                        DataTypes.STRING()),
                Arguments.of(VariantUtil.encodeDate(10), DataTypes.DATE()),
                Arguments.of(VariantUtil.encodeTimestamp(123), DataTypes.TIMESTAMP_LTZ(6)),
                Arguments.of(VariantUtil.encodeTimestampNtz(123), DataTypes.TIMESTAMP(6)));
    }

    @Test
    void testIntegerWidthsRemainDistinct() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        for (String value : Arrays.asList("-128", "128", "65536", "9223372036854775807")) {
            collector.collect(Variant.fromJson("{\"a\":" + value + "}"));
        }
        assertThat(collector.getStatistics().get("a").typeConsistency()).isEqualTo(0.25);
        assertThat(collector.getStatistics().get("a").dominantTypeCount()).isEqualTo(1);
        assertThat(collector.getStatistics().get("a").dominantType())
                .isEqualTo(DataTypeRoot.BIGINT);
    }

    @Test
    void testNumericTypesAreNotCoerced() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(objectWithValue(VariantUtil.encodeLong(Long.MAX_VALUE)));
        collector.collect(objectWithValue(VariantUtil.encodeFloat(1.5f)));
        collector.collect(objectWithValue(VariantUtil.encodeDouble(1.5)));
        collector.collect(objectWithValue(VariantUtil.encodeDecimal(new BigDecimal("1.5"))));
        FieldStatistics field = collector.getStatistics().get("a");
        assertThat(field.typeConsistency()).isEqualTo(0.25);
        assertThat(field.dominantType()).isEqualTo(DataTypeRoot.BIGINT);
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .infer("v", collector.getStatistics(), 4)
                                .getFields())
                .isEmpty();
    }

    @ParameterizedTest
    @MethodSource("unsupportedValues")
    void testUnsupportedTypesCountAgainstConsistency(byte[] value) {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(objectWithValue(VariantUtil.encodeInt(1)));
        for (int i = 0; i < 2; i++) {
            collector.collect(objectWithValue(value));
        }
        FieldStatistics field = collector.getStatistics().get("a");
        assertThat(field.getPresenceCount()).isEqualTo(3);
        assertThat(field.typeConsistency()).isEqualTo(2.0 / 3);
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .setTypeConsistencyThreshold(0.5)
                                .infer("v", collector.getStatistics(), 3)
                                .getFields())
                .isEmpty();
    }

    private static Stream<byte[]> unsupportedValues() {
        return Stream.of(
                Variant.fromJson("{}").value(),
                Variant.fromJson("[]").value(),
                VariantUtil.encodeDecimal(new BigDecimal("1.5")),
                VariantUtil.encodeDecimal(new BigDecimal("12345678901.5")),
                VariantUtil.encodeDecimal(new BigDecimal("123456789012345678901.5")),
                new byte[] {(byte) (VariantUtil.PRIMITIVE_TYPE_BINARY << 2), 1, 0, 0, 0, 42});
    }

    @Test
    void testNestedViewAndLiteralNames() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector();
        collector.collect(
                Variant.fromJson("{\"outer\":{\"a.b\":1,\"a\":{\"b\":2},\"\":true}}")
                        .getFieldByName("outer"));
        assertThat(collector.getStatistics()).containsOnlyKeys("", "a", "a.b");
        assertThat(
                        new ShreddingSchemaInferrer()
                                .setMinSampleSize(1)
                                .infer("v", collector.getStatistics(), 1)
                                .getFields())
                .containsExactly(
                        new ShreddedField("", DataTypes.BOOLEAN()),
                        new ShreddedField("a.b", DataTypes.TINYINT()));
    }

    @Test
    void testBoundedStatisticsAreIndependentOfRowOrder() {
        List<Variant> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            rows.add(Variant.fromJson("{\"f" + i + "\":1,\"a\":true,\"too-long\":0}"));
        }
        VariantStatisticsCollector forward = new VariantStatisticsCollector(3, 3);
        VariantStatisticsCollector reverse = new VariantStatisticsCollector(3, 3);
        for (Variant row : rows) {
            forward.collect(row);
            assertThat(forward.getStatistics()).hasSizeLessThanOrEqualTo(3);
        }
        Collections.reverse(rows);
        for (Variant row : rows) {
            reverse.collect(row);
            assertThat(reverse.getStatistics()).hasSizeLessThanOrEqualTo(3);
        }
        assertThat(forward.getStatistics()).containsOnlyKeys("a", "f0", "f1");
        for (String name : forward.getStatistics().keySet()) {
            FieldStatistics a = forward.getStatistics().get(name);
            FieldStatistics b = reverse.getStatistics().get(name);
            assertThat(b.getPresenceCount()).isEqualTo(a.getPresenceCount());
            assertThat(b.dominantType()).isEqualTo(a.dominantType());
            assertThat(b.typeConsistency()).isEqualTo(a.typeConsistency());
        }
        assertThat(forward.getStatistics().get("a").getPresenceCount()).isEqualTo(100);
        ShreddingSchemaInferrer inferrer = new ShreddingSchemaInferrer().setMinSampleSize(1);
        assertThat(inferrer.infer("v", forward.getStatistics(), 100))
                .isEqualTo(inferrer.infer("v", reverse.getStatistics(), 100));
    }

    @Test
    void testMergePreservesCountsAndDoesNotShareState() {
        VariantStatisticsCollector first = new VariantStatisticsCollector();
        first.collect(null);
        first.collect(Variant.fromJson("{\"a\":null}"));
        first.collect(Variant.fromJson("{\"a\":1}"));
        VariantStatisticsCollector second = new VariantStatisticsCollector();
        second.collect(Variant.fromJson("[]"));
        second.collect(Variant.fromJson("{\"a\":\"text\"}"));

        VariantStatisticsCollector merged = new VariantStatisticsCollector();
        merged.merge(first);
        merged.merge(second);
        assertThat(merged.getTotalRecords()).isEqualTo(5);
        FieldStatistics field = merged.getStatistics().get("a");
        assertThat(field.getPresenceCount()).isEqualTo(3);
        assertThat(field.getNullCount()).isEqualTo(1);
        assertThat(field.presenceRatio(merged.getTotalRecords())).isEqualTo(0.6);
        assertThat(field.typeConsistency()).isEqualTo(0.5);

        second.collect(Variant.fromJson("{\"a\":true}"));
        first.reset();
        assertThat(merged.getTotalRecords()).isEqualTo(5);
        assertThat(merged.getStatistics().get("a")).usingRecursiveComparison().isEqualTo(field);
        merged.reset();
        assertThat(second.getTotalRecords()).isEqualTo(3);
        assertThat(second.getStatistics().get("a").getPresenceCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMergeBoundedStatisticsMatchesSequentialCollection(boolean reverse) {
        VariantStatisticsCollector expected = new VariantStatisticsCollector(3, 3);
        List<VariantStatisticsCollector> batches = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            if (i % 7 == 0) {
                batches.add(new VariantStatisticsCollector(3, 3));
            }
            String value = i % 3 == 0 ? "null" : i % 3 == 1 ? "1" : "\"text\"";
            Variant row = Variant.fromJson("{\"f" + i + "\":1,\"a\":" + value + ",\"too-long\":0}");
            expected.collect(row);
            batches.get(batches.size() - 1).collect(row);
        }
        if (reverse) {
            Collections.reverse(batches);
        }
        VariantStatisticsCollector merged = new VariantStatisticsCollector(3, 3);
        for (VariantStatisticsCollector batch : batches) {
            merged.merge(batch);
            assertThat(merged.getStatistics()).hasSizeLessThanOrEqualTo(3);
        }
        assertThat(merged.getTotalRecords()).isEqualTo(100);
        assertThat(merged.getStatistics()).containsOnlyKeys("a", "f0", "f1");
        assertThat(merged.getStatistics())
                .usingRecursiveComparison()
                .isEqualTo(expected.getStatistics());
    }

    @Test
    void testMergeRejectsDifferentLimits() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector(3, 3);
        assertThatThrownBy(() -> collector.merge(new VariantStatisticsCollector(2, 3)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("different limits");
        assertThatThrownBy(() -> collector.merge(new VariantStatisticsCollector(3, 2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("different limits");
        assertThat(collector.getTotalRecords()).isZero();
    }

    @Test
    void testSnapshotAndResetIsolation() {
        VariantStatisticsCollector collector = new VariantStatisticsCollector(1, 1);
        collector.collect(Variant.fromJson("{\"a\":1,\"ab\":2}"));
        Map<String, FieldStatistics> snapshot = collector.getStatistics();
        assertThatThrownBy(snapshot::clear).isInstanceOf(UnsupportedOperationException.class);
        snapshot.get("a").record(DataTypeRoot.STRING);
        assertThat(collector.getStatistics().get("a").getPresenceCount()).isEqualTo(1);
        collector.collect(Variant.fromJson("{\"a\":1}"));
        assertThat(snapshot.get("a").typeConsistency()).isEqualTo(0.5);
        collector.reset();
        assertThat(collector.getStatistics()).isEmpty();
        assertThat(collector.getTotalRecords()).isZero();
        collector.collect(Variant.fromJson("{\"z\":true}"));
        assertThat(collector.getStatistics()).containsOnlyKeys("z");
        assertThat(snapshot).containsOnlyKeys("a");
    }

    @Test
    void testInvalidLimits() {
        assertThatThrownBy(() -> new VariantStatisticsCollector(0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VariantStatisticsCollector(1, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Variant objectWithValue(byte[] value) {
        byte[] metadata = Variant.fromJson("{\"a\":0}").metadata();
        return new Variant(
                metadata,
                VariantUtil.encodeObject(
                        metadata,
                        Collections.singletonList(0),
                        Collections.singletonList(ByteArraySlice.wrap(value))));
    }
}
