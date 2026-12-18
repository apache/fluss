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

package org.apache.fluss.metadata;

import org.apache.fluss.config.ConfigBuilder;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.InstantiationUtils;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.fluss.metadata.TableDescriptor}. */
class TableDescriptorTest {

    private static final Schema SCHEMA_1 =
            Schema.newBuilder()
                    .column("f0", DataTypes.STRING())
                    .column("f1", DataTypes.BIGINT())
                    .column("f3", DataTypes.STRING())
                    .primaryKey("f0", "f3")
                    .build();

    private static final ConfigOption<Boolean> OPTION_A =
            ConfigBuilder.key("a").booleanType().noDefaultValue();

    private static final ConfigOption<Integer> OPTION_B =
            ConfigBuilder.key("b").intType().noDefaultValue();

    @Test
    void testBasic() {
        final TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(SCHEMA_1)
                        .partitionedBy("f0")
                        .comment("Test Comment")
                        .build();

        assertThat(descriptor.getSchema()).isEqualTo(SCHEMA_1);
        assertThat(descriptor.isPartitioned()).isTrue();
        assertThat(descriptor.getPartitionKeys()).hasSize(1);
        assertThat(descriptor.getPartitionKeys().get(0)).isEqualTo("f0");
        assertThat(descriptor.getProperties()).hasSize(0);
        assertThat(descriptor.getComment().orElse(null)).isEqualTo("Test Comment");

        Optional<TableDescriptor.TableDistribution> distribution =
                descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).isEmpty();
        assertThat(distribution.get().getBucketKeys()).hasSize(1);
        assertThat(distribution.get().getBucketKeys().get(0)).isEqualTo("f3");
    }

    @Test
    void testProperties() {
        final TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().build())
                        .property(OPTION_A, false)
                        .property(OPTION_B, 42)
                        .property("c", "C")
                        .customProperty("d", "D")
                        .build();

        assertThat(descriptor.getProperties()).hasSize(3);
        assertThat(descriptor.getProperties().get("a")).isEqualTo("false");
        assertThat(descriptor.getProperties().get("b")).isEqualTo("42");
        assertThat(descriptor.getProperties().get("c")).isEqualTo("C");
        assertThat(descriptor.getProperties().get("d")).isNull();
        assertThat(descriptor.getCustomProperties().get("d")).isEqualTo("D");
    }

    @Test
    void testDistribution() {
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(SCHEMA_1).distributedBy(10, "f0", "f3").build();
        Optional<TableDescriptor.TableDistribution> distribution =
                descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).hasValue(10);
        assertThat(distribution.get().getBucketKeys()).hasSize(2);
        assertThat(distribution.get().getBucketKeys().get(0)).isEqualTo("f0", "f3");
        assertThat(descriptor.isDefaultBucketKey()).isTrue();

        // a subset of primary key
        descriptor = TableDescriptor.builder().schema(SCHEMA_1).distributedBy(10, "f3").build();
        distribution = descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).hasValue(10);
        assertThat(distribution.get().getBucketKeys()).isEqualTo(Collections.singletonList("f3"));
        assertThat(descriptor.isDefaultBucketKey()).isFalse();

        // default bucket key for partitioned table
        descriptor = TableDescriptor.builder().schema(SCHEMA_1).partitionedBy("f0").build();
        distribution = descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).isEmpty();
        assertThat(distribution.get().getBucketKeys()).isEqualTo(Collections.singletonList("f3"));
        assertThat(descriptor.isDefaultBucketKey()).isTrue();

        // test subset of primary key for partitioned table
        descriptor =
                TableDescriptor.builder()
                        .schema(SCHEMA_1)
                        .partitionedBy("f0")
                        .distributedBy(10, "f3")
                        .build();
        distribution = descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).hasValue(10);
        assertThat(distribution.get().getBucketKeys()).isEqualTo(Collections.singletonList("f3"));
        assertThat(descriptor.isDefaultBucketKey()).isTrue();
    }

    @Test
    void testSchemaWithoutPrimaryKeyAndDistributionWithEmptyBucketKeys() {
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.STRING())
                        .column("f1", DataTypes.BIGINT())
                        .build();
        final TableDescriptor descriptor =
                TableDescriptor.builder().schema(schema).distributedBy(12).build();
        Optional<TableDescriptor.TableDistribution> distribution =
                descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).hasValue(12);
        assertThat(distribution.get().getBucketKeys()).hasSize(0);
        assertThat(descriptor.isDefaultBucketKey()).isTrue();
    }

    @Test
    void testPrimaryKeyDifferentWithBucketKeys() {
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(SCHEMA_1)
                                        .distributedBy(12, "f1")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Bucket keys must be a subset of primary keys excluding partition keys for primary-key tables. "
                                + "The primary keys are [f0, f3], the partition keys are [], "
                                + "but the user-defined bucket keys are [f1].");

        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(SCHEMA_1)
                                        .distributedBy(12, "f0", "f1")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Bucket keys must be a subset of primary keys excluding partition keys for primary-key tables. "
                                + "The primary keys are [f0, f3], the partition keys are [], "
                                + "but the user-defined bucket keys are [f0, f1].");

        // bucket key shouldn't include partition key
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(SCHEMA_1)
                                        .partitionedBy("f0")
                                        .distributedBy(3, "f0", "f3")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Bucket key [f0, f3] shouldn't include any column in partition keys [f0].");
    }

    @Test
    void testSchemaWithPrimaryKeysButDistributionIsNull() {
        // primary key is "f0", but distribution is null, we will use primary key as bucket key.
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(SCHEMA_1)
                        .partitionedBy("f0")
                        .comment("Test Comment")
                        .build();
        Optional<TableDescriptor.TableDistribution> distribution =
                descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).isEmpty();
        assertThat(distribution.get().getBucketKeys()).hasSize(1);
        assertThat(distribution.get().getBucketKeys().get(0)).isEqualTo("f3");
    }

    @Test
    void testSchemaWithPrimaryKeysButDistributionWithEmptyBucketKey() {
        // primary key is "f0", but bucket key is empty, we will use primary key as bucket key.
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(SCHEMA_1)
                        .partitionedBy("f0")
                        .distributedBy(10)
                        .comment("Test Comment")
                        .build();
        Optional<TableDescriptor.TableDistribution> distribution =
                descriptor.getTableDistribution();
        assertThat(distribution).isPresent();
        assertThat(distribution.get().getBucketCount()).hasValue(10);
        assertThat(distribution.get().getBucketKeys()).hasSize(1);
        assertThat(distribution.get().getBucketKeys().get(0)).isEqualTo("f3");
    }

    @Test
    void testWithProperties() {
        final TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(SCHEMA_1)
                        .partitionedBy("f0")
                        .comment("Test Comment")
                        .property(OPTION_A, true)
                        .build();

        final TableDescriptor copy = descriptor.withProperties(new HashMap<>());
        assertThat(copy.isPartitioned()).isEqualTo(descriptor.isPartitioned());
        assertThat(copy.getTableDistribution()).isEqualTo(descriptor.getTableDistribution());
        assertThat(copy.getComment()).isEqualTo(descriptor.getComment());
        assertThat(copy.getPartitionKeys()).isEqualTo(descriptor.getPartitionKeys());
        assertThat(copy.getSchema()).isEqualTo(descriptor.getSchema());
        assertThat(copy.getProperties()).hasSize(0);
    }

    @Test
    void testInvalidTableDescriptor() {
        // schema without primary key.
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.STRING())
                        .column("f1", DataTypes.BIGINT())
                        .build();
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(schema)
                                        .partitionedBy("unknown_p")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Partition key 'unknown_p' does not exist in the schema.");

        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(schema)
                                        .distributedBy(12, "unknown_f")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Bucket key 'unknown_f' does not exist in the schema.");

        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(
                                                Schema.newBuilder()
                                                        .column("id", DataTypes.INT())
                                                        .column("dt", DataTypes.STRING())
                                                        .column("a", DataTypes.BIGINT())
                                                        .column("ts", DataTypes.TIMESTAMP())
                                                        .primaryKey("id")
                                                        .build())
                                        .partitionedBy("dt")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Partitioned Primary Key Table requires partition key [dt] is a subset of the primary key [id].");
    }

    @Test
    void testPartitionedTable() {
        // will partitioned keys are equal to primary keys, will no bucket key.
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(SCHEMA_1)
                                        .partitionedBy("f0", "f3")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Primary Key constraint [f0, f3] should not be same with partition fields [f0, f3].");

        TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(SCHEMA_1).partitionedBy("f0").build();
        assertThat(tableDescriptor.getTableDistribution().get().getBucketKeys())
                .isEqualTo(Collections.singletonList("f3"));

        // bucket key contains partitioned key, throw exception
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(SCHEMA_1)
                                        .partitionedBy("f0")
                                        .distributedBy(1, "f0", "f3")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Bucket key [f0, f3] shouldn't include any column in partition keys [f0].");
    }

    @Test
    void testInvalidListaggParameterEmptyDelimiter() {
        // LISTAGG with empty delimiter - should fail
        assertThatThrownBy(() -> AggFunctions.LISTAGG("").validateParameters())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be a non-empty string");
    }

    @Test
    void testCountDataType() {
        AggFunctions.COUNT().validateDataType(DataTypes.BIGINT());
        assertThat(AggFunctionType.fromString("count")).isEqualTo(AggFunctionType.COUNT);
        assertThatThrownBy(() -> AggFunctions.COUNT().validateDataType(DataTypes.INT()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BIGINT");
    }

    @Test
    void testLastNRequiresSizeParameter() {
        AggFunctions.LAST_N(5).validateParameters();

        assertThatThrownBy(() -> AggFunctions.of(AggFunctionType.LAST_N).validateParameters())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'size' is required");
    }

    @Test
    void testInvalidListaggParameterUnknownParameter() {
        // LISTAGG with unknown parameter - should fail
        Map<String, String> params = new HashMap<>();
        params.put("unknown_param", "value");

        assertThatThrownBy(
                        () -> AggFunctions.of(AggFunctionType.LISTAGG, params).validateParameters())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown_param")
                .hasMessageContaining("not supported");
    }

    @Test
    void testInvalidSumFunctionWithParameters() {
        // SUM function does not accept parameters - should fail
        Map<String, String> params = new HashMap<>();
        params.put("some_param", "value");

        assertThatThrownBy(() -> AggFunctions.of(AggFunctionType.SUM, params).validateParameters())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("some_param")
                .hasMessageContaining("not supported");
    }

    @Test
    void testValidateAggFunctionWithDataType() {
        Map<String, String> params = new HashMap<>();

        // invalid case
        assertThatThrownBy(
                        () ->
                                AggFunctions.of(AggFunctionType.BOOL_AND, params)
                                        .validateDataType(DataTypes.STRING()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column must be part of")
                .hasMessageContaining(
                        Arrays.deepToString(AggFunctionType.BOOL_AND.getSupportedDataTypeRoots()));

        assertThatThrownBy(
                        () ->
                                AggFunctions.of(AggFunctionType.SUM, params)
                                        .validateDataType(DataTypes.STRING()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column must be part of")
                .hasMessageContaining(
                        Arrays.deepToString(AggFunctionType.SUM.getSupportedDataTypeRoots()));

        assertThatThrownBy(
                        () ->
                                AggFunctions.of(AggFunctionType.MAX, params)
                                        .validateDataType(DataTypes.BOOLEAN()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column must be part of")
                .hasMessageContaining(
                        Arrays.deepToString(AggFunctionType.MAX.getSupportedDataTypeRoots()));

        assertThatThrownBy(
                        () ->
                                AggFunctions.of(AggFunctionType.HLL_SKETCH, params)
                                        .validateDataType(DataTypes.STRING()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column must be part of")
                .hasMessageContaining(
                        Arrays.deepToString(
                                AggFunctionType.HLL_SKETCH.getSupportedDataTypeRoots()));

        assertThatThrownBy(
                        () ->
                                AggFunctions.of(AggFunctionType.KLL_DOUBLE_SKETCH, params)
                                        .validateDataType(DataTypes.DOUBLE()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("column must be part of")
                .hasMessageContaining(
                        Arrays.deepToString(
                                AggFunctionType.KLL_DOUBLE_SKETCH.getSupportedDataTypeRoots()));

        // valid case
        AggFunctions.of(AggFunctionType.LAST_VALUE, params).validateDataType(DataTypes.STRING());
        AggFunctions.of(AggFunctionType.LISTAGG, params).validateDataType(DataTypes.STRING());
        AggFunctions.of(AggFunctionType.HLL_SKETCH, params).validateDataType(DataTypes.BYTES());
        AggFunctions.of(AggFunctionType.KLL_DOUBLE_SKETCH, params)
                .validateDataType(DataTypes.BYTES());
    }

    @Test
    void testDescriptorRoundTripPreservesDedupKeysWithoutPrimaryKey() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schemaBuilder().build())
                        .deduplicateBy("tenant", "id")
                        .build();
        assertThat(descriptor).isEqualTo(dedupTable("tenant,id").build());
        TableDescriptor restored = TableDescriptor.fromJsonBytes(descriptor.toJsonBytes());

        assertThat(restored).isEqualTo(descriptor);
        TableDescriptor serialized =
                InstantiationUtils.deserializeObject(
                        InstantiationUtils.serializeObject(descriptor),
                        getClass().getClassLoader());
        assertThat(serialized).isEqualTo(descriptor);
        assertThat(serialized.getDedupKeys()).containsExactly("tenant", "id");
        assertThat(restored.hasPrimaryKey()).isFalse();
        assertThat(restored.hasDedupKeys()).isTrue();
        assertThat(restored.getDedupKeys()).containsExactly("tenant", "id");
        assertThat(restored.getSchema().getColumn("id").getDataType().isNullable()).isFalse();
        assertThat(restored.getSchema().getColumn("tenant").getDataType().isNullable()).isFalse();
    }

    @Test
    void testBuilderReusePreservesDedupDistribution() {
        TableDescriptor.Builder builder = dedupTable("dt, id").partitionedBy("dt");
        TableDescriptor first = builder.build();
        builder.partitionedBy().property(ConfigOptions.TABLE_DEDUP_KEYS, "tenant").build();

        assertThat(first.getDedupKeys()).containsExactly("dt", "id");
        assertThat(first.getPartitionKeys()).containsExactly("dt");
        assertThat(first.getBucketKeys()).containsExactly("id");
        assertThat(TableDescriptor.fromJsonBytes(first.toJsonBytes())).isEqualTo(first);
    }

    @Test
    void testRejectsInvalidDedupKeys() {
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .deduplicateBy(Collections.singletonList("tenant,id")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tenant,id");
        assertThatThrownBy(() -> dedupTable("payload").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Deduplication key column 'payload' must be NOT NULL.");
        assertThatThrownBy(() -> dedupTable("missing").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing");
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(schemaBuilder().primaryKey("tenant").build())
                                        .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be combined");
    }

    @Test
    void testDefaultRoutingUsesNonPartitionDedupColumns() {
        TableDescriptor descriptor =
                dedupTable("dt, tenant, id").partitionedBy("dt").distributedBy(8).build();

        assertThat(descriptor.hasPrimaryKey()).isFalse();
        assertThat(descriptor.isDefaultBucketKey()).isTrue();
        assertThat(descriptor.getBucketKeys()).containsExactly("tenant", "id");
        TableInfo tableInfo =
                TableInfo.of(TablePath.of("db", "events"), 1L, 1, descriptor, null, 0L, 0L);
        assertThat(tableInfo.hasPrimaryKey()).isFalse();
        assertThat(tableInfo.hasDedupKeys()).isTrue();
        assertThat(tableInfo.isDefaultBucketKey()).isTrue();
        assertThat(tableInfo.getDedupKeys()).containsExactly("dt", "tenant", "id");
        assertThat(tableInfo.getPhysicalDedupKeys()).containsExactly("tenant", "id");
    }

    @Test
    void testAllowsBucketKeySubsetButRejectsUnrelatedRouting() {
        assertThat(
                        dedupTable("dt, tenant, id")
                                .partitionedBy("dt")
                                .distributedBy(8, "tenant")
                                .build()
                                .getBucketKeys())
                .containsExactly("tenant");
        assertThatThrownBy(
                        () ->
                                dedupTable("dt, tenant, id")
                                        .partitionedBy("dt")
                                        .distributedBy(8, "payload")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deduplication");
    }

    @Test
    void testPartitionColumnsMustBelongToDedupKey() {
        assertThatThrownBy(() -> dedupTable("id").partitionedBy("dt").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Partition");
        assertThatThrownBy(() -> dedupTable("dt").partitionedBy("dt").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-partition");
    }

    private static TableDescriptor.Builder dedupTable(String keys) {
        return TableDescriptor.builder()
                .schema(schemaBuilder().build())
                .property(ConfigOptions.TABLE_DEDUP_KEYS, keys);
    }

    private static Schema.Builder schemaBuilder() {
        return Schema.newBuilder()
                .column("dt", DataTypes.STRING().copy(false))
                .column("tenant", DataTypes.STRING().copy(false))
                .column("id", DataTypes.BIGINT().copy(false))
                .column("payload", DataTypes.STRING());
    }
}
