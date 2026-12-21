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

package org.apache.fluss.flink.sink;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.utils.PushdownUtils;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.Decimal;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlinkTableSink}. */
class FlinkTableSinkTest {

    @Test
    void testDefaultModePreservesUpsertChangelog() {
        FlinkTableSink sink = createPkTableSink(false, false);
        ChangelogMode result = sink.getChangelogMode(ChangelogMode.all());
        assertThat(result.getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
    }

    @Test
    void testIgnoreDeleteConflictsWithEnableRetract() {
        assertThatThrownBy(() -> createPkTableSink(true, true))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sink.enable-retract")
                .hasMessageContaining("sink.ignore-delete");
    }

    @Test
    void testIgnoreDeleteWithoutRetractPreservesLegacyNegotiation() {
        FlinkTableSink sink = createPkTableSink(true, false);
        assertThat(sink.getChangelogMode(ChangelogMode.all()).getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
    }

    @Test
    void testRetractPreservesRequestedChangelogMode() {
        FlinkTableSink sink = createPkTableSink(false, true);
        assertThat(sink.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.all());
        assertThat(sink.getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void testCopyPreservesRetract() {
        DynamicTableSink copy = createPkTableSink(false, true).copy();
        assertThat(copy.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.all());
    }

    @Test
    void testRetractRequiresAggregationTable() {
        assertThatThrownBy(() -> createPkTableSink(false, true, MergeEngineType.FIRST_ROW))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sink.enable-retract requires an aggregation table");
    }

    @Test
    void testRetractRequiresIdempotenceEnabled() {
        Configuration nonIdempotentConf = new Configuration();
        nonIdempotentConf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        assertThatThrownBy(
                        () ->
                                createPkTableSink(
                                        false,
                                        true,
                                        MergeEngineType.AGGREGATION,
                                        nonIdempotentConf))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("client.writer.enable-idempotence");
    }

    @Test
    void testDeletePushdownNormalizesAndValidatesDecimalLiterals() {
        FlinkTableSink decimalSink = createDeletablePkTableSink(new DecimalType(10, 2));
        ResolvedExpression exact =
                eq(
                        new FieldReferenceExpression("id", DataTypes.DECIMAL(10, 2), 0, 0),
                        new ValueLiteralExpression(new BigDecimal("1.5")));
        assertThat(decimalSink.applyDeleteFilters(Collections.singletonList(exact))).isTrue();

        List<PushdownUtils.FieldEqual> flussEquals =
                PushdownUtils.extractFieldEquals(
                        Collections.singletonList(exact),
                        Collections.singletonMap(0, new DecimalType(10, 2)),
                        new ArrayList<>(),
                        new ArrayList<>(),
                        PushdownUtils.ValueConversion.FLUSS_INTERNAL_VALUE);
        Decimal flussDecimal = (Decimal) flussEquals.get(0).equalValue;
        assertThat(flussDecimal.precision()).isEqualTo(10);
        assertThat(flussDecimal.scale()).isEqualTo(2);
        assertThat(flussDecimal.toUnscaledLong()).isEqualTo(150L);

        List<PushdownUtils.FieldEqual> flinkEquals =
                PushdownUtils.extractFieldEquals(
                        Collections.singletonList(exact),
                        Collections.singletonMap(0, new DecimalType(10, 2)),
                        new ArrayList<>(),
                        new ArrayList<>(),
                        PushdownUtils.ValueConversion.FLINK_INTERNAL_VALUE);
        DecimalData flinkDecimal = (DecimalData) flinkEquals.get(0).equalValue;
        assertThat(flinkDecimal.precision()).isEqualTo(10);
        assertThat(flinkDecimal.scale()).isEqualTo(2);
        assertThat(flinkDecimal.toUnscaledLong()).isEqualTo(150L);

        for (String lossy : Arrays.asList("1.555", "100000000.00")) {
            ResolvedExpression lossyExpr =
                    eq(
                            new FieldReferenceExpression("id", DataTypes.DECIMAL(10, 2), 0, 0),
                            new ValueLiteralExpression(new BigDecimal(lossy)));
            assertThat(decimalSink.applyDeleteFilters(Collections.singletonList(lossyExpr)))
                    .isFalse();
        }
    }

    @Test
    void testDeletePushdownRejectsLossyTimestampAndNullLiterals() {
        FlinkTableSink tsSink = createDeletablePkTableSink(new TimestampType(3));
        ResolvedExpression exactTs =
                eq(
                        new FieldReferenceExpression("id", DataTypes.TIMESTAMP(3), 0, 0),
                        new ValueLiteralExpression(
                                LocalDateTime.of(2025, 1, 1, 0, 0, 0, 123_000_000),
                                DataTypes.TIMESTAMP(6).notNull()));
        assertThat(tsSink.applyDeleteFilters(Collections.singletonList(exactTs))).isTrue();

        ResolvedExpression finerTs =
                eq(
                        new FieldReferenceExpression("id", DataTypes.TIMESTAMP(3), 0, 0),
                        new ValueLiteralExpression(
                                LocalDateTime.of(2025, 1, 1, 0, 0, 0, 123_456_000),
                                DataTypes.TIMESTAMP(6).notNull()));
        assertThat(tsSink.applyDeleteFilters(Collections.singletonList(finerTs))).isFalse();

        FlinkTableSink ltzSink = createDeletablePkTableSink(new LocalZonedTimestampType(3));
        ResolvedExpression finerLtz =
                eq(
                        new FieldReferenceExpression("id", DataTypes.TIMESTAMP_LTZ(3), 0, 0),
                        new ValueLiteralExpression(
                                Instant.parse("2025-01-01T00:00:00.123456Z"),
                                DataTypes.TIMESTAMP_LTZ(6).notNull()));
        assertThat(ltzSink.applyDeleteFilters(Collections.singletonList(finerLtz))).isFalse();

        FlinkTableSink intSink = createDeletablePkTableSink(new IntType());
        ResolvedExpression nullLiteral =
                eq(
                        new FieldReferenceExpression("id", DataTypes.INT(), 0, 0),
                        new ValueLiteralExpression(null, DataTypes.INT()));
        assertThat(intSink.applyDeleteFilters(Collections.singletonList(nullLiteral))).isFalse();
    }

    private static ResolvedExpression eq(
            FieldReferenceExpression field, ValueLiteralExpression literal) {
        return CallExpression.permanent(
                BuiltInFunctionDefinitions.EQUALS,
                Arrays.asList(field, literal),
                DataTypes.BOOLEAN());
    }

    private static FlinkTableSink createDeletablePkTableSink(LogicalType pkType) {
        return new FlinkTableSink(
                TablePath.of("test_db", "test_table"),
                new Configuration(),
                RowType.of(new LogicalType[] {pkType, new IntType()}, new String[] {"id", "value"}),
                new int[] {0},
                Collections.emptyList(),
                false,
                null,
                null,
                false,
                DeleteBehavior.ALLOW,
                1,
                new ArrayList<>(),
                DistributionMode.BUCKET,
                null,
                false);
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete, boolean enableRetract) {
        return createPkTableSink(sinkIgnoreDelete, enableRetract, MergeEngineType.AGGREGATION);
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete, boolean enableRetract, MergeEngineType mergeEngine) {
        return createPkTableSink(sinkIgnoreDelete, enableRetract, mergeEngine, new Configuration());
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete,
            boolean enableRetract,
            MergeEngineType mergeEngine,
            Configuration flussConfig) {
        return new FlinkTableSink(
                TablePath.of("test_db", "test_table"),
                flussConfig,
                RowType.of(
                        new LogicalType[] {new IntType(), new IntType(), new IntType()},
                        new String[] {"id", "value", "other"}),
                new int[] {0}, // primary key on first column
                Collections.emptyList(),
                true, // streaming
                mergeEngine,
                null, // lakeFormat
                sinkIgnoreDelete,
                DeleteBehavior.IGNORE,
                1, // numBucket
                new ArrayList<>(),
                DistributionMode.BUCKET,
                null, // producerId
                enableRetract);
    }
}
