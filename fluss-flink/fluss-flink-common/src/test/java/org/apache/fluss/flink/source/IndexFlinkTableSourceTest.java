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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.api.DataTypes.BOOLEAN;
import static org.apache.flink.table.api.DataTypes.INT;
import static org.apache.flink.table.api.DataTypes.STRING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexFlinkTableSourceTest {
    private final Schema schema =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("pt", DataTypes.STRING())
                    .column("v", DataTypes.STRING())
                    .primaryKey("id", "pt")
                    .index("idx", "v")
                    .build();
    private final TableInfo owner =
            TableInfo.of(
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
    private final IndexTableInfo index =
            IndexTableInfo.derive(
                    owner, schema.getIndexes().get(0), 2, 2, Collections.emptyMap(), null);
    private final RowType output =
            FlinkConversions.toFlinkRowType(index.getRowType().project(new int[] {0, 2, 3}));
    private final IndexFlinkTableSource source =
            new IndexFlinkTableSource(new Configuration(), owner, index, output);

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
        assertThat(restored.decodePrefix(index).getString(0).toString()).isEqualTo("blue");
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
