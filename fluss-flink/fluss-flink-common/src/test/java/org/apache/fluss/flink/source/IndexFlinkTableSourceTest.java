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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.flink.utils.PushdownUtils;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.api.DataTypes.BOOLEAN;
import static org.apache.flink.table.api.DataTypes.DECIMAL;
import static org.apache.flink.table.api.DataTypes.INT;
import static org.apache.flink.table.api.DataTypes.STRING;
import static org.apache.flink.table.api.DataTypes.TIMESTAMP;
import static org.apache.flink.table.api.DataTypes.TIMESTAMP_LTZ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexFlinkTableSourceTest {
    private static TableInfo createOwner(org.apache.fluss.types.DataType valueType) {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .column("v", valueType)
                        .primaryKey("id", "pt")
                        .index("idx", "v")
                        .build();
        return TableInfo.of(
                TablePath.of("db", "orders"),
                1,
                1,
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(2)
                        .partitionedBy("pt")
                        .build()
                        .withReplicationFactor(1),
                "/data",
                1,
                2);
    }

    private final TableInfo owner = createOwner(DataTypes.STRING());
    private final IndexTableInfo index =
            IndexTableInfo.derive(
                    owner,
                    owner.getSchema().getIndexes().get(0),
                    2,
                    2,
                    Collections.emptyMap(),
                    null);
    private final RowType output =
            FlinkConversions.toFlinkRowType(index.getRowType().project(new int[] {0, 2, 3}));
    private final IndexFlinkTableSource source =
            new IndexFlinkTableSource(new Configuration(), owner, index, output);

    @Test
    void testDecimalLookup() {
        TableInfo decimalOwner = createOwner(DataTypes.DECIMAL(10, 2));
        IndexTableInfo decimalIndex =
                IndexTableInfo.derive(
                        decimalOwner,
                        decimalOwner.getSchema().getIndexes().get(0),
                        2,
                        2,
                        Collections.emptyMap(),
                        null);
        IndexFlinkTableSource decimalSource =
                new IndexFlinkTableSource(
                        new Configuration(),
                        decimalOwner,
                        decimalIndex,
                        FlinkConversions.toFlinkRowType(
                                decimalIndex.getRowType().project(new int[] {0, 2, 3})));
        ResolvedExpression exact = decimalEquality("1.5");
        assertThat(
                        decimalSource
                                .applyFilters(Collections.singletonList(exact))
                                .getAcceptedFilters())
                .containsExactly(exact);
        assertThat(
                        decimalSource
                                .createSource()
                                .decodeLookupRow(decimalIndex)
                                .getDecimal(0, 10, 2)
                                .toBigDecimal())
                .isEqualTo(new BigDecimal("1.50"));
        for (String value : Arrays.asList("1.555", "100000000.00")) {
            ResolvedExpression residual = decimalEquality(value);
            assertThat(
                            decimalSource
                                    .applyFilters(Collections.singletonList(residual))
                                    .getRemainingFilters())
                    .containsExactly(residual);
            assertThat(decimalSource.createSource().splits(2))
                    .hasOnlyElementsOfType(IndexSource.IndexBucketSplit.class);
        }
    }

    private static ResolvedExpression decimalEquality(String value) {
        return CallExpression.permanent(
                BuiltInFunctionDefinitions.EQUALS,
                Arrays.asList(
                        new FieldReferenceExpression("v", DECIMAL(10, 2), 0, 0),
                        new ValueLiteralExpression(new BigDecimal(value))),
                BOOLEAN());
    }

    @Test
    void testTimestampLookupPrecision() {
        TableInfo tsOwner = createOwner(DataTypes.TIMESTAMP(3));
        IndexTableInfo tsIndex =
                IndexTableInfo.derive(
                        tsOwner,
                        tsOwner.getSchema().getIndexes().get(0),
                        2,
                        2,
                        Collections.emptyMap(),
                        null);
        IndexFlinkTableSource tsSource =
                new IndexFlinkTableSource(
                        new Configuration(),
                        tsOwner,
                        tsIndex,
                        FlinkConversions.toFlinkRowType(
                                tsIndex.getRowType().project(new int[] {0, 2, 3})));

        LocalDateTime exact = LocalDateTime.of(2025, 1, 1, 0, 0, 0, 123_000_000);
        ResolvedExpression exactFilter =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(
                                new FieldReferenceExpression("v", TIMESTAMP(3), 0, 0),
                                new ValueLiteralExpression(exact, TIMESTAMP(6).notNull())),
                        BOOLEAN());
        assertThat(
                        tsSource.applyFilters(Collections.singletonList(exactFilter))
                                .getAcceptedFilters())
                .containsExactly(exactFilter);
        assertThat(
                        tsSource.createSource()
                                .decodeLookupRow(tsIndex)
                                .getTimestampNtz(0, 3)
                                .toLocalDateTime())
                .isEqualTo(exact);

        LocalDateTime finer = LocalDateTime.of(2025, 1, 1, 0, 0, 0, 123_456_000);
        ResolvedExpression finerFilter =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(
                                new FieldReferenceExpression("v", TIMESTAMP(3), 0, 0),
                                new ValueLiteralExpression(finer, TIMESTAMP(6).notNull())),
                        BOOLEAN());
        assertThat(
                        tsSource.applyFilters(Collections.singletonList(finerFilter))
                                .getRemainingFilters())
                .containsExactly(finerFilter);
        assertThat(tsSource.createSource().splits(2))
                .hasOnlyElementsOfType(IndexSource.IndexBucketSplit.class);

        TableInfo ltzOwner = createOwner(DataTypes.TIMESTAMP_LTZ(3));
        IndexTableInfo ltzIndex =
                IndexTableInfo.derive(
                        ltzOwner,
                        ltzOwner.getSchema().getIndexes().get(0),
                        2,
                        2,
                        Collections.emptyMap(),
                        null);
        IndexFlinkTableSource ltzSource =
                new IndexFlinkTableSource(
                        new Configuration(),
                        ltzOwner,
                        ltzIndex,
                        FlinkConversions.toFlinkRowType(
                                ltzIndex.getRowType().project(new int[] {0, 2, 3})));

        Instant exactInstant = Instant.parse("2025-01-01T00:00:00.123Z");
        ResolvedExpression exactLtzFilter =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(
                                new FieldReferenceExpression("v", TIMESTAMP_LTZ(3), 0, 0),
                                new ValueLiteralExpression(
                                        exactInstant, TIMESTAMP_LTZ(6).notNull())),
                        BOOLEAN());
        assertThat(
                        ltzSource
                                .applyFilters(Collections.singletonList(exactLtzFilter))
                                .getAcceptedFilters())
                .containsExactly(exactLtzFilter);

        for (Instant finerInstant :
                Arrays.asList(
                        Instant.parse("2025-01-01T00:00:00.123456Z"),
                        Instant.parse("1969-12-31T23:59:59.123456Z"))) {
            ResolvedExpression finerLtzFilter =
                    CallExpression.permanent(
                            BuiltInFunctionDefinitions.EQUALS,
                            Arrays.asList(
                                    new FieldReferenceExpression("v", TIMESTAMP_LTZ(3), 0, 0),
                                    new ValueLiteralExpression(
                                            finerInstant, TIMESTAMP_LTZ(6).notNull())),
                            BOOLEAN());
            assertThat(
                            ltzSource
                                    .applyFilters(Collections.singletonList(finerLtzFilter))
                                    .getRemainingFilters())
                    .containsExactly(finerLtzFilter);
            assertThat(ltzSource.createSource().splits(2))
                    .hasOnlyElementsOfType(IndexSource.IndexBucketSplit.class);
        }
    }

    @Test
    void testBucketScanLimitPushdown() {
        source.applyLimit(0);
        assertThat(source.createSource().splits(2)).isEmpty();
        source.applyLimit(PushdownUtils.MAX_LIMIT_PUSHDOWN);
        assertThat(source.createSource().getLimit()).isEqualTo(PushdownUtils.MAX_LIMIT_PUSHDOWN);
        source.applyLimit(PushdownUtils.MAX_LIMIT_PUSHDOWN + 1L);
        assertThat(source.createSource().getLimit()).isEqualTo(-1L);
    }

    @Test
    void testProjectionAndLookup() {
        assertThatThrownBy(
                        () ->
                                new IndexFlinkTableSource(
                                        new Configuration(),
                                        owner,
                                        index,
                                        FlinkConversions.toFlinkRowType(index.getRowType())))
                .isInstanceOf(ValidationException.class);
        source.applyProjection(new int[][] {{1}}, INT().notNull());
        assertThat(source.createSource().getProducedType().getArity()).isOne();
        source.applyLimit(1);
        ResolvedExpression predicate = equality("blue");
        assertThat(source.applyFilters(Collections.singletonList(predicate)).getAcceptedFilters())
                .containsExactly(predicate);
        assertThat(source.copy().createSource().splits(2))
                .hasOnlyElementsOfType(IndexSource.IndexLookupSplit.class)
                .hasSize(1);
        assertThat(
                        source.applyFilters(Arrays.asList(predicate, equality("red")))
                                .getAcceptedFilters())
                .isEmpty();
        assertThat(source.createSource().splits(2))
                .hasOnlyElementsOfType(IndexSource.IndexBucketSplit.class)
                .hasSize(2);
        assertThat(
                        source.applyFilters(Collections.singletonList(equality(null)))
                                .getAcceptedFilters())
                .isEmpty();
        source.applyLimit(0);
        assertThat(source.createSource().splits(2)).isEmpty();
    }

    @Test
    void testStringLookupSerialization() throws Exception {
        ResolvedExpression residual = equality(null);
        assertThat(
                        source.applyFilters(Arrays.asList(equality("blue"), residual))
                                .getRemainingFilters())
                .containsExactly(residual);
        IndexSource restored =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(source.createSource()),
                        getClass().getClassLoader());
        assertThat(restored.decodeLookupRow(index).getString(0).toString()).isEqualTo("blue");
        assertThat(restored.splits(2))
                .hasSize(1)
                .hasOnlyElementsOfType(IndexSource.IndexLookupSplit.class);
    }

    @Test
    void testCheckpoint() throws Exception {
        IndexSource runtime = source.createSource();
        List<IndexSource.Split> splits = runtime.splits(2);
        splits.get(1).position = 42;
        SimpleVersionedSerializer<List<IndexSource.Split>> serializer =
                runtime.getEnumeratorCheckpointSerializer();
        List<IndexSource.Split> restored =
                serializer.deserialize(serializer.getVersion(), serializer.serialize(splits));
        assertThat(restored)
                .extracting(IndexSource.Split::splitId)
                .containsExactly("bucket-0", "bucket-1");
        assertThat(restored.get(1).position).isEqualTo(42);
    }

    private static ResolvedExpression equality(String value) {
        return CallExpression.permanent(
                BuiltInFunctionDefinitions.EQUALS,
                Arrays.asList(
                        new FieldReferenceExpression("v", STRING(), 0, 0),
                        new ValueLiteralExpression(
                                value, value == null ? STRING() : STRING().notNull())),
                BOOLEAN());
    }
}
