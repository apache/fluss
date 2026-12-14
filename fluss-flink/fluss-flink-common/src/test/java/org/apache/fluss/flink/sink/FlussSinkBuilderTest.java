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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.flink.sink.serializer.OrderSerializationSchema;
import org.apache.fluss.flink.sink.shuffle.DataStatisticsOperatorFactory;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.source.testutils.Order;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlussSinkBuilder} configuration and argument handling. */
class FlussSinkBuilderTest {
    private final String bootstrapServers = "localhost:9123";
    private final String databaseName = "testDb";
    private final String tableName = "testTable";

    private FlussSinkBuilder<Order> builder;

    @BeforeEach
    void setUp() {
        builder = new FlussSinkBuilder<>();
    }

    @Test
    void testConfigurationValidation() throws Exception {
        // Test missing bootstrap servers
        assertThatThrownBy(
                        () ->
                                new FlussSinkBuilder<Order>()
                                        .setDatabase("testDb")
                                        .setTable("testTable")
                                        .build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("BootstrapServers is required but not provided.");

        // Test missing database
        assertThatThrownBy(
                        () ->
                                new FlussSinkBuilder<Order>()
                                        .setBootstrapServers(bootstrapServers)
                                        .setTable(tableName)
                                        .setSerializationSchema(new OrderSerializationSchema())
                                        .build())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Database is required but not provided.");

        // Test empty database
        assertThatThrownBy(
                        () ->
                                new FlussSinkBuilder<Order>()
                                        .setBootstrapServers(bootstrapServers)
                                        .setDatabase("")
                                        .setTable(tableName)
                                        .setSerializationSchema(new OrderSerializationSchema())
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Database cannot be empty");

        // Test missing table name
        assertThatThrownBy(
                        () ->
                                new FlussSinkBuilder<Order>()
                                        .setBootstrapServers(bootstrapServers)
                                        .setDatabase("testDb")
                                        .setSerializationSchema(new OrderSerializationSchema())
                                        .build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Table name is required");

        // Test empty table name
        assertThatThrownBy(
                        () ->
                                new FlussSinkBuilder<Order>()
                                        .setBootstrapServers(bootstrapServers)
                                        .setDatabase("testDb")
                                        .setTable("")
                                        .setSerializationSchema(new OrderSerializationSchema())
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Table name cannot be empty");
    }

    @Test
    void testTablePathSetting() throws Exception {
        // Using setDatabase and setTable
        builder.setBootstrapServers(bootstrapServers).setDatabase(databaseName).setTable(tableName);

        String database = getFieldValue(builder, "database");
        String tableName = getFieldValue(builder, "tableName");

        assertThat(database).isEqualTo(databaseName);
        assertThat(tableName).isEqualTo(this.tableName);
    }

    @Test
    void testConfigOptions() throws Exception {
        builder.setOption("custom.key", "custom.value");
        Map<String, String> configOptions = getFieldValue(builder, "configOptions");
        assertThat(configOptions).containsEntry("custom.key", "custom.value");

        Map<String, String> optionsMap = new HashMap<>();
        optionsMap.put("option1", "value1");
        optionsMap.put("option2", "value2");

        builder.setOptions(optionsMap);
        configOptions = getFieldValue(builder, "configOptions");

        assertThat(configOptions)
                .containsEntry("custom.key", "custom.value")
                .containsEntry("option1", "value1")
                .containsEntry("option2", "value2");
    }

    @Test
    void testSinkShuffle() throws Exception {
        // Default should be true
        DistributionMode shuffleMode = getFieldValue(builder, "distributionMode");
        assertThat(shuffleMode).isEqualTo(DistributionMode.AUTO);

        // Test setting to false
        builder.setShuffleByBucketId(false);
        shuffleMode = getFieldValue(builder, "distributionMode");
        assertThat(shuffleMode).isEqualTo(DistributionMode.NONE);

        builder.setShuffleByBucketId(true);
        shuffleMode = getFieldValue(builder, "distributionMode");
        assertThat(shuffleMode).isEqualTo(DistributionMode.BUCKET);

        builder.setDistributionMode(DistributionMode.PARTITION_DYNAMIC);
        shuffleMode = getFieldValue(builder, "distributionMode");
        assertThat(shuffleMode).isEqualTo(DistributionMode.PARTITION_DYNAMIC);

        builder.setDistributionMode(DistributionMode.BUCKET_BALANCE);
        shuffleMode = getFieldValue(builder, "distributionMode");
        assertThat(shuffleMode).isEqualTo(DistributionMode.BUCKET_BALANCE);
    }

    @Test
    void testBootstrapServersSetting() throws Exception {
        // Default should be null
        String bootstrapServers = getFieldValue(builder, "bootstrapServers");
        assertThat(bootstrapServers).isNull();

        // Test setting bootstrap servers
        builder.setBootstrapServers(this.bootstrapServers);
        bootstrapServers = getFieldValue(builder, "bootstrapServers");
        assertThat(bootstrapServers).isEqualTo(this.bootstrapServers);
    }

    @ParameterizedTest
    @CsvSource({
        "STREAMING, false, false",
        "STREAMING, true, true",
        "BATCH, true, false",
        "AUTOMATIC, true, false"
    })
    void testRangeStatisticsRequireCheckpoints(
            RuntimeExecutionMode mode, boolean checkpointing, boolean collectStatistics) {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setRuntimeMode(mode);
        if (checkpointing) {
            environment.enableCheckpointing(1000);
        }
        DataStream<Order> input = environment.fromElements(new Order());
        FlinkSink.AppendSinkWriterBuilder<Order> writer =
                new FlinkSink.AppendSinkWriterBuilder<>(
                        TablePath.of(databaseName, tableName),
                        new Configuration(),
                        RowType.of(new LogicalType[] {new IntType()}, new String[] {"id"}),
                        3,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        null,
                        DistributionMode.RANGE_DYNAMIC,
                        StatisticsColumnsConfig.disabled(),
                        "id",
                        new OrderSerializationSchema());

        DataStream<Order> output = writer.addPreWriteTopology(input);
        PartitionTransformation<?> partition =
                (PartitionTransformation<?>) output.getTransformation().getInputs().get(0);
        assertThat(partition.getPartitioner()).hasToString("RANGE_DYNAMIC");
        OneInputTransformation<?, ?> upstream =
                (OneInputTransformation<?, ?>) partition.getInputs().get(0);
        assertThat(upstream.getOperatorFactory() instanceof DataStatisticsOperatorFactory)
                .isEqualTo(collectStatistics);
    }

    @Test
    void testFluentChaining() {
        // Test that all methods can be chained
        FlussSinkBuilder<Order> chainedBuilder =
                new FlussSinkBuilder<Order>()
                        .setBootstrapServers(bootstrapServers)
                        .setDatabase(databaseName)
                        .setTable(tableName)
                        .setOption("key1", "value1")
                        .setOptions(new HashMap<>())
                        .setShuffleByBucketId(false)
                        .setPartialUpdateColumns("id", "price");

        // Verify the builder instance is returned
        assertThat(chainedBuilder).isInstanceOf(FlussSinkBuilder.class);
    }

    @Test
    void testUndoRecoverySinkCannotBeAddedToMultipleTopologies() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<Order> input = environment.fromElements(new Order());
        FlinkSink.UpsertSinkWriterBuilder<Order> writerBuilder =
                new FlinkSink.UpsertSinkWriterBuilder<>(
                        TablePath.of(databaseName, tableName),
                        new Configuration(),
                        RowType.of(new IntType()),
                        null,
                        1,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        null,
                        DistributionMode.BUCKET,
                        new OrderSerializationSchema(),
                        true,
                        null,
                        false);

        writerBuilder.addPreWriteTopology(input);

        assertThatThrownBy(() -> writerBuilder.addPreWriteTopology(input))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("multiple topologies");
    }

    @Test
    void testUndoRecoveryRejectsUnsafeDistributionModes() {
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<Order> input = environment.fromElements(new Order());
        // Undo Recovery assumes each bucket is written by exactly one subtask; modes that may fan
        // one bucket out to several subtasks must be rejected even when the builder is
        // constructed directly, bypassing the entry-point validation.
        for (DistributionMode mode :
                new DistributionMode[] {DistributionMode.NONE, DistributionMode.BUCKET_BALANCE}) {
            FlinkSink.UpsertSinkWriterBuilder<Order> writerBuilder =
                    new FlinkSink.UpsertSinkWriterBuilder<>(
                            TablePath.of(databaseName, tableName),
                            new Configuration(),
                            RowType.of(new IntType()),
                            null,
                            1,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            null,
                            mode,
                            new OrderSerializationSchema(),
                            true,
                            null,
                            false);

            assertThatThrownBy(() -> writerBuilder.addPreWriteTopology(input))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("is not supported when Undo Recovery is enabled")
                    .hasMessageContaining("'" + mode.name() + "'")
                    .hasMessageContaining("Please use 'bucket' or 'auto'");
        }
    }

    @Test
    void testComputeTargetColumnIndexesFullUpdate() {
        int[] result =
                FlussSinkBuilder.computeTargetColumnIndexes(
                        Arrays.asList("id", "name", "price"), Arrays.asList("id"), null);
        assertThat(result).isNull();
    }

    @Test
    void testComputeTargetColumnIndexesValidPartialIncludesPk() {
        int[] result =
                FlussSinkBuilder.computeTargetColumnIndexes(
                        Arrays.asList("id", "name", "price", "ts"),
                        Arrays.asList("id"),
                        Arrays.asList("id", "price"));
        assertThat(result).containsExactly(0, 2);
    }

    @Test
    void testComputeTargetColumnIndexesMissingPkThrows() {
        assertThatThrownBy(
                        () ->
                                FlussSinkBuilder.computeTargetColumnIndexes(
                                        Arrays.asList("id", "name", "price"),
                                        Arrays.asList("id"),
                                        Arrays.asList("name", "price")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Partial updates must include all primary key columns");
    }

    @Test
    void testComputeTargetColumnIndexesUnknownColumnThrows() {
        assertThatThrownBy(
                        () ->
                                FlussSinkBuilder.computeTargetColumnIndexes(
                                        Arrays.asList("id", "name"),
                                        Arrays.asList("id"),
                                        Arrays.asList("id", "unknown")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not found in table schema");
    }

    // Helper method to get private field values using reflection
    @SuppressWarnings("unchecked")
    private <T> T getFieldValue(Object object, String fieldName) throws Exception {
        Field field = FlussSinkBuilder.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(object);
    }
}
