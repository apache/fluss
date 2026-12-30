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

package org.apache.fluss.server.utils;

import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.exception.InvalidDatabaseException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TooManyBucketsException;
import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.AggFunctionType;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestData;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.fluss.config.ConfigOptions.KV_FORMAT_VERSION_2;
import static org.apache.fluss.server.utils.TableDescriptorValidation.validateAlterTableProperties;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TableDescriptorValidation}. */
class TableDescriptorValidationTest {

    @Test
    void testSequenceGroupsRequireDefaultMergeEngine() {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .column("ts", DataTypes.INT())
                        .primaryKey("k")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .columns("v")
                                        .build())
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1);
        assertThatCode(() -> validate(builder.build(), null)).doesNotThrowAnyException();
        for (MergeEngineType engine : MergeEngineType.values()) {
            TableDescriptor descriptor =
                    builder.property(ConfigOptions.TABLE_MERGE_ENGINE, engine).build();
            assertThatThrownBy(() -> validate(descriptor, null))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining(engine.name().toLowerCase(Locale.ROOT));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "false, false,        , false",
        "false, false, ALLOW  , false",
        "false, true,         , true",
        "false, false, IGNORE , true",
        "false, false, DISABLE, true",
        "true,  false,        , true"
    })
    void testSequenceGroupProtectedColumnNullability(
            boolean nullable,
            boolean removeRecordOnDelete,
            DeleteBehavior behavior,
            boolean valid) {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("ts", DataTypes.INT().copy(false))
                        .column("v", DataTypes.STRING().copy(nullable))
                        .primaryKey("k")
                        .sequenceGroup(
                                Schema.SequenceGroup.builder("g")
                                        .sequenceBy("ts")
                                        .columns("v")
                                        .removeRecordOnDelete(removeRecordOnDelete)
                                        .build())
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1);
        if (behavior != null) {
            builder.property(ConfigOptions.TABLE_DELETE_BEHAVIOR, behavior);
        }
        TableDescriptor descriptor = builder.build();
        if (valid) {
            assertThatCode(() -> validate(descriptor, null)).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> validate(descriptor, null))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining(
                            "Protected column 'v' in sequence group 'g' must be nullable");
        }
    }

    @Test
    void testKvKeyLayoutIsInternalAndFixed() {
        String key = ConfigOptions.TABLE_KV_KEY_LAYOUT.key();
        assertThat(plainTableInfo().getTableConfig().getKvKeyLayout()).isEqualTo(KvKeyLayout.PLAIN);
        assertThatCode(() -> validate(pkTableWithProperty(key, "PLAIN"), null))
                .doesNotThrowAnyException();
        assertThatCode(() -> validate(pkTableWithProperty(key, "NAMESPACED"), null))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> validate(pkTableWithProperty(key, "invalid"), null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(key);
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(), Collections.singleton(key)))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(key);
    }

    @Test
    void testSecondaryIndexes() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("value", DataTypes.STRING())
                                        .column("dt", DataTypes.STRING())
                                        .primaryKey("id", "dt")
                                        .index("idx_value", "value")
                                        .index(
                                                "idx_composite",
                                                IndexType.SECONDARY,
                                                Arrays.asList("value", "id"),
                                                IndexVisibility.ASYNC,
                                                3)
                                        .build())
                        .partitionedBy("dt")
                        .distributedBy(2, "id")
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                        .build();
        validate(descriptor, null);
        validate(
                TableDescriptor.builder(descriptor)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .build(),
                null);
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 2, null))
                .isInstanceOf(TooManyBucketsException.class)
                .hasMessageContaining("idx_composite");
        assertThatThrownBy(
                        () ->
                                validate(
                                        TableDescriptor.builder(descriptor)
                                                .property("table.changelog.image", "WAL")
                                                .build(),
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("table.changelog.image");
        assertThatThrownBy(
                        () ->
                                validate(
                                        TableDescriptor.builder(descriptor)
                                                .property("table.kv.ttl", "1 d")
                                                .build(),
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("secondary indexes");
        assertThatThrownBy(
                        () ->
                                validate(
                                        TableDescriptor.builder(descriptor)
                                                .property(
                                                        ConfigOptions
                                                                .TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED,
                                                        true)
                                                .build(),
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("secondary indexes");
    }

    @Test
    void testSecondaryIndexColumnRestrictions() {
        Schema unsupported =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.ARRAY(DataTypes.INT()))
                        .primaryKey("id")
                        .index("idx", "items")
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1);
        assertThatThrownBy(() -> validate(builder.schema(unsupported).build(), null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("ARRAY");
        Schema reserved =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("__partition_id", DataTypes.BIGINT())
                        .primaryKey("id")
                        .build();
        assertThatThrownBy(() -> validate(builder.schema(reserved).build(), null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("__partition_id");
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableSchema(
                                        plainTableInfo(), reserved))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("__partition_id");
    }

    @Test
    void testManagedMemoryContributionRequiresPositivePrimaryKeyTableValue() {
        String key = ConfigOptions.TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key();
        assertThatThrownBy(() -> validate(pkTableWithProperty(key, "0b"), null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(key);
        assertThatThrownBy(() -> validate(logTableWithProperty(key, "8mb"), null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(key);
        TableDescriptor log =
                logTableWithProperty(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "3");
        TableInfo logTable =
                TableInfo.of(TablePath.of("db", "log"), 1L, 1, log, "file://remote", 1L, 1L);
        assertThatThrownBy(() -> validateAlterTableProperties(logTable, Collections.singleton(key)))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(key);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 4})
    void testRejectInvalidMinInSyncReplicas(int minInSyncReplicas) {
        TableDescriptor tableDescriptor =
                logTableWithProperty(
                                ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key(),
                                String.valueOf(minInSyncReplicas))
                        .withReplicationFactor(3);

        assertThatThrownBy(() -> validate(tableDescriptor, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key())
                .hasMessageContaining(ConfigOptions.TABLE_REPLICATION_FACTOR.key());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void testMinInSyncReplicasBounds(int minInSyncReplicas) {
        TableDescriptor tableDescriptor =
                logTableWithProperty(
                                ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key(),
                                String.valueOf(minInSyncReplicas))
                        .withReplicationFactor(3);

        assertThatCode(() -> validate(tableDescriptor, null)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @MethodSource("variantStorageFormats")
    void testVariantStorageFormatOnCreation(
            DataType payloadType, LogFormat logFormat, KvFormat kvFormat, boolean primaryKeyTable) {
        TableDescriptor descriptor =
                variantTable(payloadType, logFormat, kvFormat, primaryKeyTable);
        if (logFormat != LogFormat.COMPACTED && logFormat != LogFormat.ARROW) {
            assertThatThrownBy(() -> validate(descriptor, null))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT")
                    .hasMessageContaining(ConfigOptions.TABLE_LOG_FORMAT.key());
        } else if (primaryKeyTable && kvFormat != KvFormat.COMPACTED) {
            assertThatThrownBy(() -> validate(descriptor, null))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT")
                    .hasMessageContaining(ConfigOptions.TABLE_KV_FORMAT.key());
        } else {
            assertThatCode(() -> validate(descriptor, null)).doesNotThrowAnyException();
        }
    }

    @ParameterizedTest
    @MethodSource("variantStorageFormats")
    void testVariantStorageFormatOnSchemaAlteration(
            DataType payloadType, LogFormat logFormat, KvFormat kvFormat, boolean primaryKeyTable) {
        TableInfo table =
                TableInfo.of(
                        TablePath.of("db", "variants"),
                        1L,
                        1,
                        variantTable(DataTypes.STRING(), logFormat, kvFormat, primaryKeyTable),
                        null,
                        1L,
                        1L);
        Schema newSchema =
                variantTable(payloadType, logFormat, kvFormat, primaryKeyTable).getSchema();
        if (logFormat != LogFormat.COMPACTED && logFormat != LogFormat.ARROW) {
            assertThatThrownBy(
                            () ->
                                    TableDescriptorValidation.validateAlterTableSchema(
                                            table, newSchema))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT")
                    .hasMessageContaining(ConfigOptions.TABLE_LOG_FORMAT.key());
        } else if (primaryKeyTable && kvFormat != KvFormat.COMPACTED) {
            assertThatThrownBy(
                            () ->
                                    TableDescriptorValidation.validateAlterTableSchema(
                                            table, newSchema))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("VARIANT")
                    .hasMessageContaining(ConfigOptions.TABLE_KV_FORMAT.key());
        } else {
            assertThatCode(
                            () ->
                                    TableDescriptorValidation.validateAlterTableSchema(
                                            table, newSchema))
                    .doesNotThrowAnyException();
        }
    }

    @Test
    void testVariantDefaultLogFormat() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("payload", DataTypes.VARIANT()).build())
                        .distributedBy(1)
                        .build()
                        .withReplicationFactor(1);
        assertThatCode(() -> validate(descriptor, null)).doesNotThrowAnyException();
    }

    private static Stream<Arguments> variantStorageFormats() {
        List<DataType> types =
                Arrays.asList(
                        DataTypes.VARIANT(),
                        DataTypes.ROW(DataTypes.VARIANT()),
                        DataTypes.ARRAY(DataTypes.VARIANT()),
                        DataTypes.MAP(DataTypes.VARIANT(), DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()),
                        DataTypes.ARRAY(
                                DataTypes.ROW(
                                        DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT()))));
        List<Arguments> cases = new ArrayList<>();
        for (DataType type : types) {
            for (LogFormat log : LogFormat.values()) {
                for (KvFormat kv : KvFormat.values()) {
                    cases.add(Arguments.of(type, log, kv, false));
                    cases.add(Arguments.of(type, log, kv, true));
                }
            }
        }
        return cases.stream();
    }

    private static TableDescriptor variantTable(
            DataType payloadType, LogFormat logFormat, KvFormat kvFormat, boolean primaryKeyTable) {
        Schema.Builder schema =
                Schema.newBuilder().column("id", DataTypes.INT()).column("payload", payloadType);
        if (primaryKeyTable) {
            schema.primaryKey("id");
        }
        return TableDescriptor.builder()
                .schema(schema.build())
                .distributedBy(1, "id")
                .logFormat(logFormat)
                .kvFormat(kvFormat)
                .build()
                .withReplicationFactor(1);
    }

    @Test
    void testVariantPrimaryKeyRejected() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("payload", DataTypes.VARIANT())
                                        .primaryKey("id", "payload")
                                        .build())
                        .distributedBy(1, "id")
                        .build()
                        .withReplicationFactor(1);
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(
                        "Primary key column 'payload' has unsupported data type VARIANT");
    }

    @Test
    void testVariantBucketKeyRejected() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("payload", DataTypes.VARIANT()).build())
                        .distributedBy(1, "payload")
                        .build()
                        .withReplicationFactor(1);
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(
                        "Bucket key column 'payload' has unsupported data type VARIANT");
    }

    @Test
    void testVariantPartitionKeyRejected() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("payload", DataTypes.VARIANT())
                                        .build())
                        .distributedBy(1, "id")
                        .partitionedBy("payload")
                        .logFormat(LogFormat.COMPACTED)
                        .build()
                        .withReplicationFactor(1);
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("partition key 'payload' with data type VARIANT");
    }

    @Test
    void testRejectMalformedMinInSyncReplicas() {
        TableDescriptor tableDescriptor =
                logTableWithProperty(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key(), "invalid")
                        .withReplicationFactor(3);

        assertThatThrownBy(() -> validate(tableDescriptor, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key());
    }

    @Test
    void testMinInSyncReplicasCannotBeAltered() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(),
                                        Collections.singleton(
                                                ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key());
    }

    @ParameterizedTest
    @ValueSource(strings = {"COMPACTED", "INDEXED"})
    void testDedupRejectsNonArrowFormat(String format) {
        TableDescriptor descriptor = dedupDescriptor().logFormat(LogFormat.valueOf(format)).build();
        assertThatThrownBy(() -> validate(descriptor, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage("Deduplicating log tables currently only support ARROW log format.");
    }

    @Test
    void testDedupTtl() {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .property(ConfigOptions.TABLE_DEDUP_TTL.key(), "1 h")
                        .property(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, 2)
                        .build();

        assertThatCode(() -> validate(descriptor, null)).doesNotThrowAnyException();
    }

    @Test
    void testDedupRejectsPrimaryKeyTtlOption() {
        assertThatThrownBy(
                        () ->
                                validate(
                                        dedupDescriptor()
                                                .property(ConfigOptions.TABLE_KV_TTL.key(), "1 d")
                                                .build(),
                                        null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key());
    }

    @Test
    void testDedupTtlRequiresDedupKey() {
        assertThatThrownBy(
                        () ->
                                validate(
                                        logTableWithProperty(
                                                ConfigOptions.TABLE_DEDUP_TTL.key(), "1 h"),
                                        null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("deduplication key");
        assertThatThrownBy(
                        () ->
                                validate(
                                        pkTableWithProperty(
                                                ConfigOptions.TABLE_DEDUP_TTL.key(), "1 h"),
                                        null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("deduplication key");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0 ms", "-1 ms", "1 ns", "106751991168 d"})
    void testDedupTtlRejectsInvalidDuration(String ttl) {
        TableDescriptor descriptor =
                dedupDescriptor().property(ConfigOptions.TABLE_DEDUP_TTL.key(), ttl).build();

        assertThatThrownBy(() -> validate(descriptor, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_DEDUP_TTL.key());
    }

    @ParameterizedTest
    @ValueSource(strings = {"table.dedup.keys", "table.dedup.ttl"})
    void testDedupOptionsCannotBeAltered(String option) {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(), Collections.singleton(option)))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(option);
    }

    @ParameterizedTest
    @EnumSource(
            value = DataLakeFormat.class,
            names = {"PAIMON", "ICEBERG", "LANCE"})
    void testDedupSupportsLakeStorage(DataLakeFormat format) {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, format)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .build();
        assertThatCode(() -> validate(descriptor, format)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDedupRejectsHudi(boolean enabled) {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.HUDI)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, enabled)
                        .build();
        assertThatThrownBy(() -> validate(descriptor, DataLakeFormat.HUDI))
                .isInstanceOf(InvalidTableException.class)
                .hasMessage("Deduplicating log tables do not support Hudi lake storage.");
    }

    @ParameterizedTest
    @ValueSource(strings = {"id, flag", "flag"})
    void testDedupRejectsUnsupportedIcebergBucketKeys(String dedupKeys) {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.BIGINT().copy(false))
                                        .column("flag", DataTypes.BOOLEAN().copy(false))
                                        .build())
                        .property(ConfigOptions.TABLE_DEDUP_KEYS, dedupKeys)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .build();
        assertThatThrownBy(() -> validate(descriptor, DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(
                        "require a single bucket key column supported by the Iceberg bucket transform");
    }

    @Test
    void testDedupRejectsHistoricalPartitions() {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .build();
        assertThatThrownBy(() -> validate(descriptor, DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("do not support historical partitions");
    }

    @Test
    void testDedupCanEnablePaimonLakeStorage() {
        TableDescriptor descriptor =
                dedupDescriptor()
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .build();
        TableInfo table =
                TableInfo.of(TablePath.of("db", "events"), 1L, 1, descriptor, null, 0L, 0L);
        assertThatCode(
                        () -> {
                            TableDescriptorValidation.validateAlterTableProperties(
                                    table,
                                    Collections.singleton(
                                            ConfigOptions.TABLE_DATALAKE_ENABLED.key()));
                            validate(
                                    TableDescriptor.builder(table.toTableDescriptor())
                                            .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                            .build(),
                                    DataLakeFormat.PAIMON);
                        })
                .doesNotThrowAnyException();
    }

    private static TableDescriptor.Builder dedupDescriptor() {
        return TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.BIGINT().copy(false)).build())
                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                .distributedBy(4)
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 3);
    }

    @Test
    void testSkipUnchangedUpsertsWithDefaultMergeBehavior() {
        TableDescriptorValidation.validateTableDescriptor(
                pkTableWithProperty(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(), "true"),
                100,
                null);
    }

    @Test
    void testSkipUnchangedUpsertsRequiresPrimaryKey() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        logTableWithProperty(
                                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(),
                                                "true"),
                                        100,
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key())
                .hasMessageContaining("primary key");
    }

    @Test
    void testSkipUnchangedUpsertsRejectsMergeEngine() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        pkTableWithProperties(
                                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(),
                                                "true",
                                                ConfigOptions.TABLE_MERGE_ENGINE.key(),
                                                "first_row"),
                                        100,
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key())
                .hasMessageContaining(ConfigOptions.TABLE_MERGE_ENGINE.key());
    }

    @Test
    void testSkipUnchangedUpsertsRejectsWalImage() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        pkTableWithProperties(
                                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(),
                                                "true",
                                                ConfigOptions.TABLE_CHANGELOG_IMAGE.key(),
                                                "WAL"),
                                        100,
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key())
                .hasMessageContaining(ConfigOptions.TABLE_CHANGELOG_IMAGE.key())
                .hasMessageContaining("FULL");
    }

    @Test
    void testSkipUnchangedUpsertsRejectsKvTtl() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        pkTableWithProperties(
                                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key(),
                                                "true",
                                                ConfigOptions.TABLE_KV_TTL.key(),
                                                "1 h"),
                                        100,
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key())
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key());
    }

    @Test
    void testSkipUnchangedUpsertsCannotBeAltered() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(),
                                        Collections.singleton(
                                                ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED.key());
    }

    @Test
    void testRejectNonPositiveBucketCount() {
        for (int bucketCount : new int[] {0, -1}) {
            TableDescriptor tableDescriptor =
                    TableDescriptor.builder()
                            .schema(TestData.DATA1_SCHEMA)
                            .distributedBy(bucketCount)
                            .build()
                            .withReplicationFactor(3);

            assertThatThrownBy(
                            () ->
                                    TableDescriptorValidation.validateTableDescriptor(
                                            tableDescriptor, 100, null))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("Bucket count must be greater than 0")
                    .hasMessageContaining(String.valueOf(bucketCount));
        }
    }

    @Test
    void testCreateLogTableWithKvTTLFails() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        logTableWithProperty(
                                                ConfigOptions.TABLE_KV_TTL.key(), "1 h"),
                                        100,
                                        null))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key())
                .hasMessageContaining("primary key");
    }

    @ParameterizedTest
    @MethodSource("supportedKvTTLTimeColumnTypes")
    void testCreateTableWithSupportedKvTTLTimeColumn(DataType timeColumnType) {
        TableDescriptor descriptor = pkTableWithKvTTLTimeColumn("event_time", timeColumnType);

        TableDescriptorValidation.validateTableDescriptor(descriptor, 100, null);
    }

    @Test
    void testCreateTableWithMissingKvTTLTimeColumnFails() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(TestData.DATA1_SCHEMA_PK)
                        .distributedBy(3)
                        .property(ConfigOptions.TABLE_KV_TTL.key(), "1 h")
                        .property(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), "event_time")
                        .property(
                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                                String.valueOf(KvValueLayout.TAGGED.version()))
                        .build()
                        .withReplicationFactor(3);

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key());
    }

    @Test
    void testKvTTLTimeColumnRequiresKvTTL() {
        TableDescriptor descriptor =
                pkTableWithProperty(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), "event_time");

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key())
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key());
    }

    @ParameterizedTest
    @MethodSource("unsupportedKvTTLTimeColumnTypes")
    void testCreateTableWithUnsupportedKvTTLTimeColumnFails(DataType timeColumnType) {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        pkTableWithKvTTLTimeColumn("event_time", timeColumnType),
                                        100,
                                        null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key())
                .hasMessageContaining("BIGINT")
                .hasMessageContaining("TIMESTAMP_LTZ");
    }

    @Test
    void testCreateTableWithLargeKvTTL() {
        TableDescriptor descriptor =
                pkTableWithProperties(
                        ConfigOptions.TABLE_KV_TTL.key(),
                        "3000000000 s",
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()));

        TableDescriptorValidation.validateTableDescriptor(descriptor, 100, null);
    }

    @Test
    void testCreateTableWithKvTTLMillisOverflowFails() {
        TableDescriptor descriptor =
                pkTableWithProperties(
                        ConfigOptions.TABLE_KV_TTL.key(),
                        "9223372036854776 s",
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()));

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key())
                .hasMessageContaining("exceeds");
    }

    @Test
    void testLakeBranchValidation() {
        TableDescriptor descriptor =
                tableDescriptorWithLakeName(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");
        validate(descriptor, DataLakeFormat.PAIMON);
        for (DataLakeFormat format :
                new DataLakeFormat[] {
                    DataLakeFormat.ICEBERG, DataLakeFormat.LANCE, DataLakeFormat.HUDI
                }) {
            assertThatThrownBy(() -> validate(descriptor, format))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("only supported for Paimon");
        }
        assertThatThrownBy(
                        () ->
                                validate(
                                        tableDescriptorWithLakeName(
                                                ConfigOptions.TABLE_DATALAKE_BRANCH, " "),
                                        DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("must not be empty");
    }

    @Test
    void testCustomLakePathRejectedForUnsupportedFormat() {
        assertThatThrownBy(
                        () ->
                                validate(
                                        tableDescriptorWithLakeName(
                                                ConfigOptions.TABLE_DATALAKE_DATABASE_NAME,
                                                "lance_db"),
                                        DataLakeFormat.LANCE))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("only supported for Paimon and Iceberg");
    }

    @Test
    void testKvFormatVersionStillRejectsValuesAboveVersionTwo() {
        TableDescriptor descriptor =
                pkTableWithProperty(
                        ConfigOptions.TABLE_KV_FORMAT_VERSION.key(),
                        String.valueOf(KV_FORMAT_VERSION_2 + 1));

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        descriptor, 100, null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("maximum supported version is " + KV_FORMAT_VERSION_2);
    }

    @ParameterizedTest(name = "layoutVersion={0}, rowTtl={1}, valid={2}")
    @MethodSource("kvValueLayoutMatrix")
    void testKvValueLayoutMatrix(Integer layoutVersion, boolean rowTtl, boolean valid) {
        Map<String, String> properties = new HashMap<>();
        if (layoutVersion != null) {
            properties.put(
                    ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                    String.valueOf(layoutVersion));
        }
        if (rowTtl) {
            properties.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        }
        TableDescriptor descriptor = pkTableWithProperties(properties);

        if (valid) {
            TableDescriptorValidation.validateTableDescriptor(descriptor, 100, null);
        } else {
            assertThatThrownBy(
                            () ->
                                    TableDescriptorValidation.validateTableDescriptor(
                                            descriptor, 100, null))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key());
        }
    }

    @Test
    void testAlterKvTTLFails() {
        TableInfo currentTable =
                TableInfo.of(
                        TablePath.of("db", "t"),
                        1L,
                        1,
                        pkTableWithProperty(ConfigOptions.TABLE_KV_TTL.key(), "1 h"),
                        "file://remote",
                        1L,
                        1L);

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        currentTable,
                                        Collections.singleton(ConfigOptions.TABLE_KV_TTL.key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_TTL.key());
    }

    @Test
    void testAlterValueLayoutVersionFails() {
        TableInfo currentTable = plainTableInfo();

        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        currentTable,
                                        Collections.singleton(
                                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key());
    }

    @Test
    void testKvValueEncodingIsInternalAndFixed() {
        TableDescriptor descriptor =
                pkTableWithProperty(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), "KEY_EXCLUDED");
        assertThatCode(() -> validate(descriptor, null)).doesNotThrowAnyException();
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(),
                                        Collections.singleton(
                                                ConfigOptions.TABLE_KV_VALUE_ENCODING.key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_KV_VALUE_ENCODING.key());
    }

    @Test
    void testKeyExcludedRequiresNonLakeCompactedPrimaryKeyTable() {
        TableDescriptor noPrimaryKey =
                logTableWithProperty(ConfigOptions.TABLE_KV_VALUE_ENCODING.key(), "KEY_EXCLUDED");
        TableDescriptor indexed =
                pkTableWithProperties(
                        ConfigOptions.TABLE_KV_VALUE_ENCODING.key(),
                        "KEY_EXCLUDED",
                        ConfigOptions.TABLE_KV_FORMAT.key(),
                        "INDEXED");
        TableDescriptor lake =
                pkTableWithProperties(
                        ConfigOptions.TABLE_KV_VALUE_ENCODING.key(),
                        "KEY_EXCLUDED",
                        ConfigOptions.TABLE_DATALAKE_FORMAT.key(),
                        "PAIMON");
        for (TableDescriptor descriptor : Arrays.asList(noPrimaryKey, indexed, lake)) {
            assertThatThrownBy(() -> validate(descriptor, null))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("KEY_EXCLUDED requires");
        }
    }

    @Test
    void testAlterHistoricalLookupMode() {
        TableInfo currentTable =
                TableInfo.of(
                        TestData.DATA1_TABLE_PATH_PK,
                        TestData.DATA1_TABLE_ID_PK,
                        1,
                        TestData.DATA1_TABLE_DESCRIPTOR_PK.withDataLakeFormat(
                                DataLakeFormat.PAIMON),
                        "file://remote",
                        1L,
                        1L);

        assertThatCode(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        currentTable,
                                        Collections.singleton(
                                                ConfigOptions
                                                        .TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE
                                                        .key())))
                .doesNotThrowAnyException();
    }

    @Test
    void testCustomLakePathValidation() {
        // invalid database and table names
        assertThatThrownBy(
                        () ->
                                validate(
                                        tableDescriptorWithLakeName(
                                                ConfigOptions.TABLE_DATALAKE_DATABASE_NAME,
                                                "../lake_db"),
                                        DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidDatabaseException.class)
                .hasMessageContaining("../lake_db");

        assertThatThrownBy(
                        () ->
                                validate(
                                        tableDescriptorWithLakeName(
                                                ConfigOptions.TABLE_DATALAKE_TABLE_NAME,
                                                "/tmp/lake_table"),
                                        DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("/tmp/lake_table");

        // valid database and table names
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                        .property(ConfigOptions.TABLE_DATALAKE_DATABASE_NAME, "lake_db-1")
                        .property(ConfigOptions.TABLE_DATALAKE_TABLE_NAME, "lake_table-1")
                        .build();

        assertThatCode(() -> validate(tableDescriptor, DataLakeFormat.PAIMON))
                .doesNotThrowAnyException();

        // custom lake paths are now supported for Iceberg
        assertThatCode(
                        () ->
                                validate(
                                        tableDescriptorWithLakeName(
                                                ConfigOptions.TABLE_DATALAKE_TABLE_NAME,
                                                "lake_table"),
                                        DataLakeFormat.ICEBERG))
                .doesNotThrowAnyException();
    }

    @Test
    void testCreateTableWithLastNWithoutSizeFails() {
        assertThatCode(() -> validate(lastNTable(AggFunctions.LAST_N(3)), null))
                .doesNotThrowAnyException();

        assertThatThrownBy(
                        () -> validate(lastNTable(AggFunctions.of(AggFunctionType.LAST_N)), null))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining("events")
                .hasMessageContaining("'size' is required");
    }

    private static TableDescriptor lastNTable(AggFunction lastN) {
        return TableDescriptor.builder()
                .schema(
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("events", DataTypes.ARRAY(DataTypes.STRING()), lastN)
                                .primaryKey("id")
                                .build())
                .distributedBy(1)
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                .property(ConfigOptions.TABLE_MERGE_ENGINE, MergeEngineType.AGGREGATION)
                .build();
    }

    @Test
    void testLakeFormatMustMatchClusterWhenLakeIsDisabled() {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(TestData.DATA1_SCHEMA)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .build();

        assertThatThrownBy(() -> validate(tableDescriptor, DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_FORMAT.key())
                .hasMessageContaining("must match");
    }

    private static Stream<Arguments> supportedKvTTLTimeColumnTypes() {
        return Stream.of(
                Arguments.of(DataTypes.BIGINT()),
                Arguments.of(DataTypes.TIMESTAMP()),
                Arguments.of(DataTypes.TIMESTAMP_LTZ()));
    }

    private static Stream<Arguments> unsupportedKvTTLTimeColumnTypes() {
        return Stream.of(Arguments.of(DataTypes.STRING()));
    }

    private static Stream<Arguments> kvValueLayoutMatrix() {
        return Stream.of(
                Arguments.of(null, false, true),
                Arguments.of(null, true, false),
                Arguments.of(KvValueLayout.PLAIN.version(), false, true),
                Arguments.of(KvValueLayout.PLAIN.version(), true, false),
                Arguments.of(KvValueLayout.TAGGED.version(), true, true),
                Arguments.of(KvValueLayout.TAGGED.version(), false, false),
                Arguments.of(999, true, false));
    }

    @Test
    void testDeletionVectorsValidation() {
        TableDescriptor table = deletionVectorTable(true);
        assertThatThrownBy(() -> validate(table, DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidTableException.class)
                .hasMessage("Creating tables with deletion vectors is not supported yet.");
        assertThatThrownBy(() -> validate(table, DataLakeFormat.PAIMON))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage(
                        "'table.datalake.deletion-vectors.enabled' is only supported for the "
                                + "iceberg lake format, but the table uses paimon.");
        assertThatThrownBy(() -> validate(deletionVectorTable(false), DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage(
                        "'table.datalake.deletion-vectors.enabled' requires "
                                + "'table.datalake.enabled' to be set to true.");
        // historical partitions require Paimon, so they never combine with deletion vectors
        TableDescriptor historical =
                TableDescriptor.builder(table)
                        .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                        .build();
        for (DataLakeFormat format : Arrays.asList(DataLakeFormat.ICEBERG, DataLakeFormat.PAIMON)) {
            assertThatThrownBy(() -> validate(historical, format))
                    .isInstanceOf(InvalidConfigException.class);
        }
        assertThatThrownBy(() -> validate(historical, DataLakeFormat.ICEBERG))
                .hasMessageContaining(
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED.key());

        TableDescriptor logTable =
                TableDescriptor.builder()
                        .schema(TestData.DATA1_SCHEMA)
                        .distributedBy(3)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build()
                        .withReplicationFactor(3);
        assertThatThrownBy(() -> validate(logTable, DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage(
                        "'table.datalake.deletion-vectors.enabled' is only supported for "
                                + "primary key tables.");

        assertThatCode(
                        () ->
                                validate(
                                        pkTableWithProperty(
                                                ConfigOptions
                                                        .TABLE_DATALAKE_DELETION_VECTORS_ENABLED
                                                        .key(),
                                                "false"),
                                        DataLakeFormat.ICEBERG))
                .doesNotThrowAnyException();

        // The tagged layout, whose tag holds the version offset. A server that reads a missing
        // version as the plain layout must not lead the table.
        String dv = ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key();
        String layout = ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key();
        Map<String, String> plain = new HashMap<>(table.getProperties());
        plain.put(layout, String.valueOf(KvValueLayout.PLAIN.version()));
        assertThatThrownBy(() -> validate(pkTableWithProperties(plain), DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(layout)
                .hasMessageContaining("version " + KvValueLayout.PLAIN.version())
                .hasMessageContaining(dv);
        Map<String, String> missing = new HashMap<>(table.getProperties());
        missing.remove(layout);
        assertThatThrownBy(() -> validate(pkTableWithProperties(missing), DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(layout + "' must be set")
                .hasMessageContaining(dv);
        // row TTL would write its timestamps into the tag
        Map<String, String> rowTtl = new HashMap<>(table.getProperties());
        rowTtl.put(ConfigOptions.TABLE_KV_TTL.key(), "1 h");
        assertThatThrownBy(() -> validate(pkTableWithProperties(rowTtl), DataLakeFormat.ICEBERG))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessage(
                        "'%s' cannot be combined with '%s' yet.",
                        dv, ConfigOptions.TABLE_KV_TTL.key());
    }

    @Test
    void testDeletionVectorsCannotBeAltered() {
        assertThatThrownBy(
                        () ->
                                TableDescriptorValidation.validateAlterTableProperties(
                                        plainTableInfo(),
                                        Collections.singleton(
                                                ConfigOptions
                                                        .TABLE_DATALAKE_DELETION_VECTORS_ENABLED
                                                        .key())))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key());
    }

    private static void validate(TableDescriptor tableDescriptor, DataLakeFormat dataLakeFormat) {
        TableDescriptorValidation.validateTableDescriptor(tableDescriptor, 100, dataLakeFormat);
    }

    private static TableDescriptor tableDescriptorWithLakeName(
            ConfigOption<String> configOption, String lakeName) {
        return TableDescriptor.builder()
                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                .distributedBy(1)
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                .property(configOption, lakeName)
                .build();
    }

    /** A primary key table with deletion vectors, in the layout the coordinator persists. */
    private TableDescriptor deletionVectorTable(boolean datalakeEnabled) {
        return TableDescriptor.builder()
                .schema(TestData.DATA1_SCHEMA_PK)
                .distributedBy(3)
                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, datalakeEnabled)
                .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                .property(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, KvValueLayout.TAGGED.version())
                .build()
                .withReplicationFactor(3);
    }

    private TableDescriptor pkTableWithProperty(String key, String value) {
        return TableDescriptor.builder()
                .schema(TestData.DATA1_SCHEMA_PK)
                .distributedBy(3)
                .property(key, value)
                .build()
                .withReplicationFactor(3);
    }

    private TableDescriptor pkTableWithProperties(
            String key1, String value1, String key2, String value2) {
        Map<String, String> properties = new HashMap<>();
        properties.put(key1, value1);
        properties.put(key2, value2);
        return pkTableWithProperties(properties);
    }

    private TableDescriptor pkTableWithProperties(Map<String, String> properties) {
        return TableDescriptor.builder()
                .schema(TestData.DATA1_SCHEMA_PK)
                .distributedBy(3)
                .properties(properties)
                .build()
                .withReplicationFactor(3);
    }

    private TableDescriptor pkTableWithKvTTLTimeColumn(String timeColumn, DataType timeColumnType) {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(timeColumn, timeColumnType)
                        .primaryKey("id")
                        .build();
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(3)
                .property(ConfigOptions.TABLE_KV_TTL.key(), "1 h")
                .property(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN.key(), timeColumn)
                .property(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()))
                .build()
                .withReplicationFactor(3);
    }

    private TableDescriptor logTableWithProperty(String key, String value) {
        return TableDescriptor.builder()
                .schema(TestData.DATA1_SCHEMA)
                .distributedBy(3)
                .property(key, value)
                .build()
                .withReplicationFactor(3);
    }

    private TableInfo plainTableInfo() {
        return TableInfo.of(
                TablePath.of("db", "t"),
                1L,
                1,
                pkTableWithProperty(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.PLAIN.version())),
                "file://remote",
                1L,
                1L);
    }
}
