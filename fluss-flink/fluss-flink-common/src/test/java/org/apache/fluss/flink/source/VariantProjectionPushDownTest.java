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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.FlinkConnectorOptions.ScanReadMode;
import org.apache.fluss.flink.adapter.VariantAdapter;
import org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.testutils.common.MultiVersionTest;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.TypeLiteralExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests Variant expression rewriting and its interaction with other source pushdowns. */
@MultiVersionTest
abstract class VariantProjectionPushDownTest {
    private static final DataType VARIANT = VariantAdapter.flinkType(true);
    private static final RowType INPUT =
            (RowType)
                    DataTypes.ROW(
                                    DataTypes.FIELD("id", DataTypes.INT()),
                                    DataTypes.FIELD("payload", VARIANT),
                                    DataTypes.FIELD("key", DataTypes.STRING()))
                            .getLogicalType();
    private static final FieldReferenceExpression ID =
            new FieldReferenceExpression("id", DataTypes.INT(), 0, 0);
    private static final FieldReferenceExpression PAYLOAD =
            new FieldReferenceExpression("payload", VARIANT, 0, 1);
    private static final CallExpression X = member(PAYLOAD, new ValueLiteralExpression("x"));
    private static final ScanProjection PROJECT_X = ScanProjection.variantField("payload", "x");
    private static final ScanProjection PROJECT_ID = ScanProjection.column("id");

    @Test
    void testDeduplicatesMemberAndPreservesCast() {
        TypeLiteralExpression target = new TypeLiteralExpression(DataTypes.INT());
        CallExpression cast =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.CAST, Arrays.asList(X, target), DataTypes.INT());

        VariantProjectionPushDown.Result result = rewrite(X, ID, cast);

        assertThat(result).isNotNull();
        assertThat(result.projections).containsExactly(PROJECT_X, PROJECT_ID);
        assertThat(result.outputType.getChildren())
                .containsExactly(VARIANT.getLogicalType(), DataTypes.INT().getLogicalType());
        assertThat(((FieldReferenceExpression) result.expressions.get(0)).getFieldIndex()).isZero();
        assertThat(((FieldReferenceExpression) result.expressions.get(1)).getFieldIndex()).isOne();
        CallExpression rewrittenCast = (CallExpression) result.expressions.get(2);
        assertThat(rewrittenCast.getFunctionDefinition())
                .isEqualTo(BuiltInFunctionDefinitions.CAST);
        assertThat(rewrittenCast.getResolvedChildren())
                .containsExactly(result.expressions.get(0), target);
    }

    @Test
    void testDynamicAccessRetainsWholeColumn() {
        FieldReferenceExpression key =
                new FieldReferenceExpression("key", DataTypes.STRING(), 0, 2);
        VariantProjectionPushDown.Result result = rewrite(member(PAYLOAD, key), X);

        assertThat(result).isNotNull();
        assertThat(result.projections)
                .containsExactly(
                        ScanProjection.column("payload"), ScanProjection.column("key"), PROJECT_X);
        CallExpression dynamic = (CallExpression) result.expressions.get(0);
        assertThat(dynamic.getFunctionDefinition()).isEqualTo(BuiltInFunctionDefinitions.AT);
        assertThat(dynamic.getResolvedChildren())
                .extracting(child -> ((FieldReferenceExpression) child).getFieldIndex())
                .containsExactly(0, 1);
    }

    @Test
    void testRejectsMismatchedMemberReferenceType() {
        FieldReferenceExpression stale =
                new FieldReferenceExpression("payload", DataTypes.STRING(), 0, 1);
        assertThat(rewrite(member(stale, new ValueLiteralExpression("x")))).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testLimitWithVariantProjection(boolean limitFirst) {
        FlinkTableSource source = createSource();
        if (limitFirst) {
            source.applyLimit(10);
        }
        source.applyExpressions(Collections.singletonList(X));
        if (!limitFirst) {
            source.applyLimit(10);
        }

        FlinkSource<?> scan = scan(source);
        assertThat(scan.getVariantProjections()).containsExactly(PROJECT_X);
        RowType output = ((InternalTypeInfo<?>) scan.getProducedType()).toRowType();
        assertThat(output.getChildren()).containsExactly(VARIANT.getLogicalType());
    }

    @Test
    void testReorderOnCopyPreservesOriginalProjection() {
        FlinkTableSource original = createSource();
        original.applyExpressions(Arrays.asList(X, ID));
        FlinkTableSource copy = (FlinkTableSource) original.copy();
        copy.applyProjection(
                new int[][] {{1}, {0}},
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("x", VARIANT)));

        assertThat(scan(copy).getVariantProjections()).containsExactly(PROJECT_ID, PROJECT_X);
        assertThat(scan(original).getVariantProjections()).containsExactly(PROJECT_X, PROJECT_ID);
    }

    private static CallExpression member(ResolvedExpression column, ResolvedExpression key) {
        return CallExpression.permanent(
                BuiltInFunctionDefinitions.AT, Arrays.asList(column, key), VARIANT);
    }

    private static VariantProjectionPushDown.Result rewrite(ResolvedExpression... expressions) {
        return VariantProjectionPushDown.apply(
                Arrays.asList(expressions),
                INPUT,
                call -> call.getFunctionDefinition() == BuiltInFunctionDefinitions.AT);
    }

    private static FlinkSource<?> scan(FlinkTableSource source) {
        SourceProvider provider = (SourceProvider) source.getScanRuntimeProvider(null);
        return (FlinkSource<?>) provider.createSource();
    }

    private static FlinkTableSource createSource() {
        FlinkConnectorOptionsUtils.StartupOptions startup =
                new FlinkConnectorOptionsUtils.StartupOptions();
        startup.startupMode = FlinkConnectorOptions.ScanStartupMode.EARLIEST;
        return new FlinkTableSource(
                TablePath.of("db", "events"),
                new Configuration(),
                new TableConfig(new Configuration()),
                INPUT,
                new int[0],
                new int[0],
                new int[0],
                false,
                ScanReadMode.AUTO,
                startup,
                FlinkConnectorOptionsUtils.BoundedOptions.unbounded(),
                false,
                false,
                null,
                LookupOptions.LookupCacheType.NONE,
                1000L,
                1,
                false,
                null,
                Collections.emptyMap(),
                null) {
            @Override
            public boolean isVariantFieldAccess(CallExpression expression) {
                return expression.getFunctionDefinition() == BuiltInFunctionDefinitions.AT;
            }
        };
    }
}
