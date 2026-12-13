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

package org.apache.fluss.flink.catalog;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.adapter.CatalogTableAdapter;
import org.apache.fluss.flink.sink.FlinkTableSink;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.source.BinlogFlinkTableSource;
import org.apache.fluss.flink.source.BucketsFlinkTableSource;
import org.apache.fluss.flink.source.ChangelogFlinkTableSource;
import org.apache.fluss.flink.source.FlinkTableSource;
import org.apache.fluss.flink.source.IndexesFlinkTableSource;
import org.apache.fluss.flink.source.lookup.FlinkAsyncLookupFunction;
import org.apache.fluss.flink.source.lookup.FlinkFullCacheLookupFunction;
import org.apache.fluss.flink.source.lookup.FlinkLookupFunction;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.testutils.common.MultiVersionTest;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.expressions.AggregateExpression;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE;
import static org.apache.flink.table.connector.source.lookup.LookupOptions.PARTIAL_CACHE_MAX_ROWS;
import static org.apache.fluss.flink.FlinkConnectorOptions.BOOTSTRAP_SERVERS;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_KEY;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_NUMBER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/** Test for {@link FlinkTableFactory}. */
@MultiVersionTest
abstract class FlinkTableFactoryTest {
    @Test
    void testScanReadModeWiring() {
        Map<String, String> options = getBasicOptionsWithBucketKey();
        options.put("secondary-index.by_second.columns", "second");
        options.put("secondary-index.by_second.visibility", "sync");
        Configuration streaming = new Configuration();
        streaming.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
        FlinkTableSource auto =
                (FlinkTableSource)
                        createTableSource(
                                OBJECT_IDENTIFIER,
                                createBasicSchema(),
                                options,
                                Collections.emptyMap(),
                                streaming);
        assertThat(auto.resolveScanReadMode()).isEqualTo(ReadMode.SYNC_INDEX_WATERMARK);
        auto.applyLimit(1);
        assertThat(auto.resolveScanReadMode()).isEqualTo(ReadMode.HIGH_WATERMARK);

        options.put("scan.read-mode", "sync-index-watermark");
        FlinkTableSource explicit =
                (FlinkTableSource)
                        createTableSource(
                                OBJECT_IDENTIFIER,
                                createBasicSchema(),
                                options,
                                Collections.emptyMap(),
                                streaming);
        explicit.applyLimit(1);
        assertThatThrownBy(explicit::resolveScanReadMode)
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("pushdown");
        options.put(FlinkConnectorOptions.INTERNAL_CHANGELOG_HAS_PRIMARY_KEY.key(), "false");
        assertThatThrownBy(
                        () ->
                                ((ScanTableSource)
                                                createTableSource(
                                                                CHANGELOG_TABLE_IDENTIFIER,
                                                                createChangelogSchema(),
                                                                options,
                                                                Collections.emptyMap(),
                                                                streaming)
                                                        .copy())
                                        .getScanRuntimeProvider(null))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "scan.read-mode='sync-index-watermark' requires a primary key on ");
        options.put(FlinkConnectorOptions.INTERNAL_CHANGELOG_HAS_PRIMARY_KEY.key(), "true");
        for (ObjectIdentifier id :
                Arrays.asList(
                        STREAM_TABLE_IDENTIFIER,
                        CHANGELOG_TABLE_IDENTIFIER,
                        BINLOG_TABLE_IDENTIFIER)) {
            ResolvedSchema schema =
                    id.equals(CHANGELOG_TABLE_IDENTIFIER)
                            ? createChangelogSchema()
                            : id.equals(BINLOG_TABLE_IDENTIFIER)
                                    ? createBinlogSchema()
                                    : createBasicSchema();
            ScanTableSource source =
                    (ScanTableSource)
                            createTableSource(
                                            id, schema, options, Collections.emptyMap(), streaming)
                                    .copy();
            assertThat(source.getScanRuntimeProvider(null)).isNotNull();
        }
        assertThatThrownBy(
                        () ->
                                createTableSource(
                                        ObjectIdentifier.of("default", "default", "t1$lake"),
                                        createBasicSchema(),
                                        options,
                                        Collections.emptyMap(),
                                        streaming))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("$lake");
        options.put("scan.read-mode", "unknown");
        assertThatThrownBy(
                        () ->
                                createTableSource(
                                        ObjectIdentifier.of("default", "default", "t1$lake"),
                                        createBasicSchema(),
                                        options,
                                        Collections.emptyMap(),
                                        streaming))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("scan.read-mode");
    }

    public static final ObjectIdentifier OBJECT_IDENTIFIER =
            ObjectIdentifier.of("default", "default", "t1");

    public static final ObjectIdentifier CHANGELOG_TABLE_IDENTIFIER =
            ObjectIdentifier.of("default", "default", "t1" + FlinkCatalog.CHANGELOG_TABLE_SUFFIX);

    public static final ObjectIdentifier BINLOG_TABLE_IDENTIFIER =
            ObjectIdentifier.of("default", "default", "t1" + FlinkCatalog.BINLOG_TABLE_SUFFIX);

    public static final ObjectIdentifier BUCKETS_TABLE_IDENTIFIER =
            ObjectIdentifier.of("default", "default", "t1" + FlinkCatalog.BUCKETS_TABLE_SUFFIX);

    private static final ObjectIdentifier STREAM_TABLE_IDENTIFIER =
            ObjectIdentifier.of("default", "default", "t1$stream");

    @Test
    void testDedupLogSinkRejectsIgnoreDelete() {
        ResolvedSchema schema =
                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT().notNull()));
        Map<String, String> options = getBasicOptions();
        options.put("table.dedup.keys", "id");
        options.put(ConfigOptions.TABLE_DEDUP_TTL.key(), "24 h");
        options.put(FlinkConnectorOptions.BUCKET_NUMBER.key(), "1");
        options.put(FlinkConnectorOptions.SINK_IGNORE_DELETE.key(), "true");
        assertThatThrownBy(() -> createTableSink(schema, options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("insert-only");
    }

    @Test
    void testDedupLogDisablesCountAndLimitPushdown() throws Exception {
        ClassLoader plannerLoader =
                TableEnvironmentImpl.create(EnvironmentSettings.inBatchMode())
                        .getPlanner()
                        .getClass()
                        .getClassLoader();
        FunctionDefinition count =
                Class.forName(
                                "org.apache.flink.table.planner.functions.aggfunctions.Count1AggFunction",
                                true,
                                plannerLoader)
                        .asSubclass(FunctionDefinition.class)
                        .getConstructor()
                        .newInstance();
        AggregateExpression aggregate =
                new AggregateExpression(
                        count,
                        Collections.emptyList(),
                        null,
                        DataTypes.BIGINT(),
                        false,
                        false,
                        false);
        Configuration batch = new Configuration();
        batch.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        ResolvedSchema schema =
                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT().notNull()));
        Map<String, String> options = getBasicOptions();
        options.put(BOOTSTRAP_SERVERS.key(), "");
        options.put(ConfigOptions.TABLE_DEDUP_KEYS.key(), "id");
        FlinkTableSource dedup =
                (FlinkTableSource)
                        createTableSource(
                                OBJECT_IDENTIFIER, schema, options, Collections.emptyMap(), batch);
        assertThat(
                        dedup.applyAggregates(
                                Collections.emptyList(),
                                Collections.singletonList(aggregate),
                                DataTypes.ROW(DataTypes.BIGINT())))
                .isFalse();
        dedup.applyLimit(1);
        // Limit pushdown is skipped, so Flink uses the regular FlinkSource + Limit operator.
        assertThat(dedup.getScanRuntimeProvider(null)).isInstanceOf(SourceProvider.class);
    }

    @Test
    void testResolveToLakeObjectName() {
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                null, "fluss_table$lake", DataLakeFormat.PAIMON, null))
                .isEqualTo("fluss_table");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                "custom_lake_table",
                                "fluss_table$lake$snapshots",
                                DataLakeFormat.PAIMON,
                                null))
                .isEqualTo("custom_lake_table$snapshots");
        assertThat(FlinkCatalog.isVirtualTableName("fluss_table$buckets")).isTrue();
        assertThat(FlinkCatalog.isVirtualTableName("fluss_table$lake$buckets")).isFalse();
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                null, "fluss_table$lake", DataLakeFormat.PAIMON, "main"))
                .isEqualTo("fluss_table$branch_main");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                null, "fluss_table$lake$snapshots", DataLakeFormat.PAIMON, "main"))
                .isEqualTo("fluss_table$branch_main$snapshots");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                "custom_lake_table",
                                "fluss_table$lake",
                                DataLakeFormat.PAIMON,
                                "main"))
                .isEqualTo("custom_lake_table$branch_main");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                "custom_lake_table",
                                "fluss_table$lake$snapshots",
                                DataLakeFormat.PAIMON,
                                "main"))
                .isEqualTo("custom_lake_table$branch_main$snapshots");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                "custom_lake_table", "fluss_table", DataLakeFormat.PAIMON, "main"))
                .isEqualTo("fluss_table");
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                null, "fluss_table$lake$snapshots", DataLakeFormat.PAIMON, "rt"))
                .isEqualTo("fluss_table$branch_rt$snapshots");
    }

    @Test
    void testResolveToIcebergObjectName() {
        assertThat(
                        FlinkCatalog.resolveToLakeObjectName(
                                "custom_lake_table",
                                "fluss_table$lake$snapshots",
                                DataLakeFormat.ICEBERG,
                                null))
                .isEqualTo("custom_lake_table$snapshots");
        // The Paimon branch suffix must never be sent to an Iceberg catalog.
        assertThatThrownBy(
                        () ->
                                FlinkCatalog.resolveToLakeObjectName(
                                        "custom_lake_table",
                                        "fluss_table$lake",
                                        DataLakeFormat.ICEBERG,
                                        "rt"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_BRANCH.key(), "iceberg");
    }

    @Test
    void testResolveToLakeIdentifier() {
        Map<String, String> lakeTableOptions = new HashMap<>();
        lakeTableOptions.put(
                "fluss." + ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key(), "custom_lake_db");
        lakeTableOptions.put(
                "fluss." + ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key(), "custom_lake_table");

        ObjectIdentifier flinkIdentifier =
                ObjectIdentifier.of("catalog", "fluss_db", "fluss_table$lake$snapshots");
        assertThat(
                        FlinkTableFactory.resolveToLakeIdentifier(
                                flinkIdentifier, Collections.emptyMap(), DataLakeFormat.PAIMON))
                .isEqualTo(ObjectIdentifier.of("catalog", "fluss_db", "fluss_table$snapshots"));
        assertThat(
                        FlinkTableFactory.resolveToLakeIdentifier(
                                flinkIdentifier, lakeTableOptions, DataLakeFormat.PAIMON))
                .isEqualTo(
                        ObjectIdentifier.of(
                                "catalog", "custom_lake_db", "custom_lake_table$snapshots"));
        lakeTableOptions.put("fluss." + ConfigOptions.TABLE_DATALAKE_BRANCH.key(), "rt");
        assertThat(
                        FlinkTableFactory.resolveToLakeIdentifier(
                                flinkIdentifier, lakeTableOptions, DataLakeFormat.PAIMON))
                .isEqualTo(
                        ObjectIdentifier.of(
                                "catalog",
                                "custom_lake_db",
                                "custom_lake_table$branch_rt$snapshots"));
    }

    @Test
    void testTableSourceOptions() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> validProperties = getBasicOptions();
        validProperties.put("k1", "v1");

        // test create table source with custom properties is ok
        createTableSource(schema, validProperties);

        // test scan startup mode options
        Map<String, String> scanModeProperties = getBasicOptions();
        scanModeProperties.put(FlinkConnectorOptions.SCAN_STARTUP_MODE.key(), "timestamp");
        assertThatThrownBy(() -> createTableSource(schema, scanModeProperties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "'scan.startup.timestamp' is required int 'timestamp' startup mode but missing.");
        scanModeProperties.put(FlinkConnectorOptions.SCAN_STARTUP_TIMESTAMP.key(), "1678883047356");
        createTableSource(schema, scanModeProperties);
        scanModeProperties.put(
                FlinkConnectorOptions.SCAN_STARTUP_TIMESTAMP.key(), "2023-12-09 23:09:12");
        createTableSource(schema, scanModeProperties);
        scanModeProperties.put(FlinkConnectorOptions.SCAN_STARTUP_MODE.key(), "group-offsets");
        assertThatThrownBy(() -> createTableSource(schema, scanModeProperties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());
        scanModeProperties.put(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "test-group");
        createTableSource(schema, scanModeProperties);

        // test scan bounded mode options
        Map<String, String> boundedModeProperties = getBasicOptions();
        boundedModeProperties.put(FlinkConnectorOptions.SCAN_BOUNDED_MODE.key(), "timestamp");
        assertThatThrownBy(() -> createTableSource(schema, boundedModeProperties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "'scan.bounded.timestamp' is required in 'timestamp' bounded mode but missing.");
        boundedModeProperties.put(
                FlinkConnectorOptions.SCAN_BOUNDED_TIMESTAMP.key(), "1678883047356");
        createTableSource(schema, boundedModeProperties);
        boundedModeProperties.put(
                FlinkConnectorOptions.SCAN_BOUNDED_TIMESTAMP.key(), "2023-12-09 23:09:12");
        createTableSource(schema, boundedModeProperties);
        boundedModeProperties.put(FlinkConnectorOptions.SCAN_BOUNDED_MODE.key(), "latest-offset");
        createTableSource(schema, boundedModeProperties);

        // test split assignment batch size
        Map<String, String> splitAssignmentBatchProperties = getBasicOptions();
        splitAssignmentBatchProperties.put(
                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.key(), "0");
        assertThatThrownBy(() -> createTableSource(schema, splitAssignmentBatchProperties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "'scan.split.assignment.batch-size' must be positive, but was 0.");
        splitAssignmentBatchProperties.put(
                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.key(), "1");
        createTableSource(schema, splitAssignmentBatchProperties);

        // test datalake options
        Map<String, String> datalakeProperties = getBasicOptions();
        datalakeProperties.put("table.datalake.format", "paimon");
        datalakeProperties.put("paimon.file.format", "parquet");
        createTableSource(schema, datalakeProperties);
    }

    @Test
    void testScanSource() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();

        FlinkTableSource tableSource = (FlinkTableSource) createTableSource(schema, properties);

        // test bucket key
        assertThat(tableSource.getBucketKeyIndexes()).isEqualTo(new int[] {0});
        // test primary key
        assertThat(tableSource.getPrimaryKeyIndexes()).isEqualTo(new int[] {0, 2});

        // test partition key
        assertThat(tableSource.getPrimaryKeyIndexes()).isEqualTo(new int[] {0, 2});
    }

    @Test
    void testCommitOffsetOnCheckpointOption() {
        assertThat(FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT.key())
                .isEqualTo("scan.commit-offset-on-checkpoint");
        assertThat(createFlinkTableFactory().optionalOptions())
                .contains(FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT);

        Map<String, String> properties = getBasicOptions();
        assertThat(createTableSource(createBasicSchema(), properties))
                .isInstanceOf(FlinkTableSource.class);

        properties.put(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "test-group");
        assertThat(createTableSource(createBasicSchema(), properties))
                .isInstanceOf(FlinkTableSource.class);

        properties.put(FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT.key(), "false");
        assertThat(createTableSource(createBasicSchema(), properties))
                .isInstanceOf(FlinkTableSource.class);

        properties.remove(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());
        properties.put(FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT.key(), "true");
        assertThatThrownBy(() -> createTableSource(createBasicSchema(), properties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT.key())
                .hasMessageContaining(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());

        properties.put(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "  ");
        assertThatThrownBy(() -> createTableSource(createBasicSchema(), properties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key());

        properties.put(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "bad group");
        assertThatThrownBy(() -> createTableSource(createBasicSchema(), properties))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key())
                .hasMessageContaining("ASCII letters");

        properties.put(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), "test-group");
        assertThat(createTableSource(createBasicSchema(), properties))
                .isInstanceOf(FlinkTableSource.class);
    }

    @Test
    void testLookupSource() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "partial");
        properties.put(PARTIAL_CACHE_EXPIRE_AFTER_ACCESS.key(), "18000");
        properties.put(PARTIAL_CACHE_EXPIRE_AFTER_WRITE.key(), "36000");
        properties.put(PARTIAL_CACHE_MAX_ROWS.key(), "100000");
        properties.put(PARTIAL_CACHE_CACHE_MISSING_KEY.key(), "false");

        // test cache
        FlinkTableSource tableSource = (FlinkTableSource) createTableSource(schema, properties);
        DefaultLookupCache cache = (DefaultLookupCache) tableSource.getCache();
        DefaultLookupCache expectedCache =
                DefaultLookupCache.newBuilder()
                        .expireAfterAccess(Duration.ofMillis(18000))
                        .expireAfterWrite(Duration.ofMillis(36000))
                        .maximumSize(100000)
                        .cacheMissingKey(false)
                        .build();
        assertThat(cache).isEqualTo(expectedCache);

        // test async
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "true");
        tableSource = (FlinkTableSource) createTableSource(schema, properties);
        int[][] lookupKey = {{0}, {2}};
        LookupTableSource.LookupRuntimeProvider lookupProvider =
                tableSource.getLookupRuntimeProvider(createLookupContext(lookupKey));
        assertThat(lookupProvider instanceof AsyncLookupFunctionProvider).isTrue();
        AsyncLookupFunction asyncLookupFunction =
                ((AsyncLookupFunctionProvider) lookupProvider).createAsyncLookupFunction();
        assertThat(asyncLookupFunction instanceof FlinkAsyncLookupFunction).isTrue();

        // test sync
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "false");
        tableSource = (FlinkTableSource) createTableSource(schema, properties);
        lookupProvider = tableSource.getLookupRuntimeProvider(createLookupContext(lookupKey));
        assertThat(lookupProvider instanceof LookupFunctionProvider).isTrue();
        LookupFunction lookupFunction =
                ((LookupFunctionProvider) lookupProvider).createLookupFunction();
        assertThat(lookupFunction instanceof FlinkLookupFunction).isTrue();
    }

    @Test
    void testLookupFullCacheProviders() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "FULL");
        int[][] fullPrimaryKey = {{0}, {2}};

        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "false");
        FlinkTableSource source = createFullCacheTableSource(schema, properties);
        if (supportsLookupCustomShuffle()) {
            LookupTableSource.LookupRuntimeProvider provider =
                    source.getLookupRuntimeProvider(createLookupContext(fullPrimaryKey, true));
            assertThat(provider).isInstanceOf(LookupFunctionProvider.class);
            assertThat(((LookupFunctionProvider) provider).createLookupFunction())
                    .isInstanceOf(FlinkFullCacheLookupFunction.class);
            assertThat(source.getPartitionerAdapter()).isPresent();
        } else {
            FlinkTableSource unsupportedSource = source;
            assertThatThrownBy(
                            () ->
                                    unsupportedSource.getLookupRuntimeProvider(
                                            createLookupContext(fullPrimaryKey, true)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("shuffle");
        }

        // the full cache always serves lookups from the local cache with the sync lookup
        // function, so 'lookup.async' doesn't change the full cache provider
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "true");
        source = createFullCacheTableSource(schema, properties);
        if (supportsLookupCustomShuffle()) {
            LookupTableSource.LookupRuntimeProvider provider =
                    source.getLookupRuntimeProvider(createLookupContext(fullPrimaryKey, true));
            assertThat(provider).isInstanceOf(LookupFunctionProvider.class);
            assertThat(((LookupFunctionProvider) provider).createLookupFunction())
                    .isInstanceOf(FlinkFullCacheLookupFunction.class);
        } else {
            FlinkTableSource unsupportedSource = source;
            assertThatThrownBy(
                            () ->
                                    unsupportedSource.getLookupRuntimeProvider(
                                            createLookupContext(fullPrimaryKey, true)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("shuffle");
        }
    }

    @Test
    void testLookupFullCachePrefixLookupProviders() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "FULL");
        // lookup by the bucket-key prefix (first) only; the primary key is (first, third)
        int[][] prefixKeys = {{0}};

        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "false");
        FlinkTableSource source = createFullCacheTableSource(schema, properties);
        if (supportsLookupCustomShuffle()) {
            LookupTableSource.LookupRuntimeProvider provider =
                    source.getLookupRuntimeProvider(createLookupContext(prefixKeys, true));
            assertThat(provider).isInstanceOf(LookupFunctionProvider.class);
            assertThat(((LookupFunctionProvider) provider).createLookupFunction())
                    .isInstanceOf(FlinkFullCacheLookupFunction.class);
            assertThat(source.getPartitionerAdapter()).isPresent();
        } else {
            FlinkTableSource unsupportedSource = source;
            assertThatThrownBy(
                            () ->
                                    unsupportedSource.getLookupRuntimeProvider(
                                            createLookupContext(prefixKeys, true)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("shuffle");
        }

        // the full cache always serves lookups from the local cache with the sync lookup
        // function, so 'lookup.async' doesn't change the full cache provider
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "true");
        source = createFullCacheTableSource(schema, properties);
        if (supportsLookupCustomShuffle()) {
            LookupTableSource.LookupRuntimeProvider provider =
                    source.getLookupRuntimeProvider(createLookupContext(prefixKeys, true));
            assertThat(provider).isInstanceOf(LookupFunctionProvider.class);
            assertThat(((LookupFunctionProvider) provider).createLookupFunction())
                    .isInstanceOf(FlinkFullCacheLookupFunction.class);
        } else {
            FlinkTableSource unsupportedSource = source;
            assertThatThrownBy(
                            () ->
                                    unsupportedSource.getLookupRuntimeProvider(
                                            createLookupContext(prefixKeys, true)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("shuffle");
        }
    }

    @Test
    void testLookupFullCacheAcceptsNonPartitionedLakeTable() {
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "FULL");
        properties.put("table.datalake.enabled", "true");
        properties.put("table.datalake.format", "paimon");
        properties.put("lookup.full-cache.rocksdb.block-cache-size", "16 mb");
        FlinkTableSource original = createFullCacheTableSource(createBasicSchema(), properties);
        original.applyProjection(
                new int[][] {{0}, {2}},
                DataTypes.ROW(
                        DataTypes.FIELD("first", DataTypes.STRING().notNull()),
                        DataTypes.FIELD("third", DataTypes.STRING().notNull())));
        original.applyFilters(Collections.emptyList());
        FlinkTableSource source = (FlinkTableSource) original.copy();
        if (supportsLookupCustomShuffle()) {
            assertThat(
                            source.getLookupRuntimeProvider(
                                    createLookupContext(new int[][] {{0}, {1}}, true)))
                    .isInstanceOf(LookupFunctionProvider.class);
        } else {
            assertThatThrownBy(
                            () ->
                                    source.getLookupRuntimeProvider(
                                            createLookupContext(new int[][] {{0}, {1}}, true)))
                    .hasMessageContaining("shuffle");
        }
        // A full scan must still create the lake reader. The test plugin does not implement it.
        assertThatThrownBy(
                        () ->
                                source.getScanRuntimeProvider(
                                        mock(ScanTableSource.ScanContext.class)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("paimon");
    }

    @Test
    void testLookupFullCacheRejectsMissingCustomShuffle() {
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "FULL");
        FlinkTableSource source = createFullCacheTableSource(createBasicSchema(), properties);

        assertThatThrownBy(
                        () ->
                                source.getLookupRuntimeProvider(
                                        createLookupContext(new int[][] {{0}, {2}}, false)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("shuffle");
    }

    @Test
    void testLookupFullCacheRejectsUnsupportedTableAndLookupOptions() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("lookup.cache", "FULL");

        if (supportsLookupCustomShuffle()) {
            // a prefix lookup must at least carry all bucket keys; "third" alone cannot be
            // normalized into a routable prefix key
            FlinkTableSource source = createFullCacheTableSource(schema, properties);
            assertThatThrownBy(
                            () ->
                                    source.getLookupRuntimeProvider(
                                            createLookupContext(new int[][] {{2}}, true)))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("primary key");
        }

        Map<String, String> noBucketKey = new HashMap<>(properties);
        noBucketKey.remove(BUCKET_KEY.key());
        assertFullCacheRejected(schema, noBucketKey, new int[][] {{0}, {2}}, "bucket keys");

        Map<String, String> insertIfNotExists = new HashMap<>(properties);
        insertIfNotExists.put(FlinkConnectorOptions.LOOKUP_INSERT_IF_NOT_EXISTS.key(), "true");
        assertFullCacheRejected(
                schema, insertIfNotExists, new int[][] {{0}, {2}}, "insert-if-not-exists");

        Map<String, String> rowTtl = new HashMap<>(properties);
        rowTtl.put(ConfigOptions.TABLE_KV_TTL.key(), "1d");
        assertFullCacheRejected(schema, rowTtl, new int[][] {{0}, {2}}, "row TTL");

        assertFullCacheRejected(
                schema,
                properties,
                Collections.singletonList("third"),
                new int[][] {{0}, {2}},
                "non-partitioned");

        ResolvedSchema logSchema =
                new ResolvedSchema(schema.getColumns(), Collections.emptyList(), null);
        assertFullCacheRejected(logSchema, properties, new int[][] {{0}, {2}}, "primary key table");
    }

    private void assertFullCacheRejected(
            ResolvedSchema schema,
            Map<String, String> options,
            int[][] lookupKeys,
            String message) {
        assertFullCacheRejected(schema, options, Collections.emptyList(), lookupKeys, message);
    }

    private FlinkTableSource createFullCacheTableSource(
            ResolvedSchema schema, Map<String, String> options) {
        return (FlinkTableSource)
                createTableSource(
                        OBJECT_IDENTIFIER,
                        schema,
                        options,
                        Collections.emptyMap(),
                        new Configuration(),
                        Collections.emptyList());
    }

    private void assertFullCacheRejected(
            ResolvedSchema schema,
            Map<String, String> options,
            List<String> partitionKeys,
            int[][] lookupKeys,
            String message) {
        FlinkTableSource source =
                (FlinkTableSource)
                        createTableSource(
                                OBJECT_IDENTIFIER,
                                schema,
                                options,
                                Collections.emptyMap(),
                                new Configuration(),
                                partitionKeys);
        assertThatThrownBy(
                        () ->
                                source.getLookupRuntimeProvider(
                                        createLookupContext(lookupKeys, true)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(message);
    }

    @Test
    @MultiVersionTest
    void testSecondaryIndexLookupOptions() {
        Map<String, String> options = getBasicOptionsWithBucketKey();
        options.put("secondary-index.by_second.columns", "second");
        options.put("secondary-index.by_second.visibility", "async");
        int[][] keys = {{1}};
        FlinkTableSource source =
                (FlinkTableSource) createTableSource(createBasicSchema(), options);
        assertThatThrownBy(() -> source.getLookupRuntimeProvider(createLookupContext(keys)))
                .isInstanceOf(TableException.class)
                .hasMessageContaining("lookup.allow-async-index");

        options.put("lookup.allow-async-index", "true");
        FlinkTableSource copy =
                (FlinkTableSource) createTableSource(createBasicSchema(), options).copy();
        assertThat(copy.getLookupRuntimeProvider(createLookupContext(keys)))
                .isInstanceOf(AsyncLookupFunctionProvider.class);
        assertThat(copy.getPartitionerAdapter()).isEmpty();

        if (supportsLookupCustomShuffle()) {
            options.put("lookup.cache", "FULL");
            assertFullCacheRejected(createBasicSchema(), options, keys, "lookup.cache=FULL");
        }
        options.remove("lookup.cache");
        options.put("lookup.insert-if-not-exists", "true");
        FlinkTableSource inserting =
                (FlinkTableSource) createTableSource(createBasicSchema(), options);
        assertThatThrownBy(() -> inserting.getLookupRuntimeProvider(createLookupContext(keys)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("lookup.insert-if-not-exists")
                .hasMessageNotContaining("lookup.cache=FULL");
    }

    @Test
    void testLookupCustomShuffleEligibilityUsesBucketKeys() {
        ResolvedSchema schema = createBasicSchema();
        FlinkTableSource hashDistributedSource =
                (FlinkTableSource) createTableSource(schema, getBasicOptionsWithBucketKey());
        hashDistributedSource.getLookupRuntimeProvider(createLookupContext(new int[][] {{0}, {2}}));
        assertThat(hashDistributedSource.getPartitionerAdapter()).isPresent();

        FlinkTableSource randomlyDistributedSource =
                (FlinkTableSource) createTableSource(schema, getBasicOptions());
        assertThat(randomlyDistributedSource.getBucketKeyIndexes()).isEmpty();
        assertThat(randomlyDistributedSource.getPartitionerAdapter()).isEmpty();
    }

    @Test
    void testVirtualLogTableSourceSupportsBatchMode() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptions();
        Configuration configuration = new Configuration();
        configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);

        assertThat(
                        createTableSource(
                                CHANGELOG_TABLE_IDENTIFIER,
                                schema,
                                properties,
                                Collections.emptyMap(),
                                configuration))
                .isInstanceOf(ChangelogFlinkTableSource.class);

        assertThat(
                        createTableSource(
                                BINLOG_TABLE_IDENTIFIER,
                                createBinlogSchema(),
                                properties,
                                Collections.emptyMap(),
                                configuration))
                .isInstanceOf(BinlogFlinkTableSource.class);

        assertThat(
                        createTableSource(
                                BUCKETS_TABLE_IDENTIFIER,
                                createBucketsSchema(),
                                properties,
                                Collections.emptyMap(),
                                configuration))
                .isInstanceOf(BucketsFlinkTableSource.class);
    }

    @Test
    void testVirtualTableSources() {
        Map<String, String> properties = getBasicOptions();

        DynamicTableSource changelogSource =
                createTableSource(
                        CHANGELOG_TABLE_IDENTIFIER,
                        createChangelogSchema(),
                        properties,
                        Collections.emptyMap(),
                        new Configuration());
        assertThat(changelogSource).isInstanceOf(ChangelogFlinkTableSource.class);

        DynamicTableSource binlogSource =
                createTableSource(
                        BINLOG_TABLE_IDENTIFIER,
                        createBinlogSchema(),
                        properties,
                        Collections.emptyMap(),
                        new Configuration());
        assertThat(binlogSource).isInstanceOf(BinlogFlinkTableSource.class);

        DynamicTableSource bucketsSource =
                createTableSource(
                        BUCKETS_TABLE_IDENTIFIER,
                        createBucketsSchema(),
                        properties,
                        Collections.emptyMap(),
                        new Configuration());
        assertThat(bucketsSource).isInstanceOf(BucketsFlinkTableSource.class);
    }

    @Test
    void testStreamReadSuffix() {
        assertThat(FlinkCatalog.isStreamTableName("fluss_table$stream")).isTrue();
        assertThat(FlinkCatalog.isVirtualTableName("fluss_table$stream")).isFalse();
        assertThat(FlinkCatalog.isStreamTableName("fluss_table$lake$stream")).isFalse();
        assertThat(FlinkCatalog.isVirtualTableName("fluss_table$lake$stream")).isFalse();
        assertThat(FlinkCatalog.isStreamTableName("fluss_table")).isFalse();
    }

    @Test
    void testStreamTableSinkIsRejected() {
        assertThatThrownBy(
                        () ->
                                createTableSink(
                                        STREAM_TABLE_IDENTIFIER,
                                        createBasicSchema(),
                                        getBasicOptions()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only $stream table");
    }

    @Test
    void testStreamingIndexesSource() {
        Configuration config = new Configuration();
        config.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
        assertThat(
                        createTableSource(
                                ObjectIdentifier.of("default", "default", "tbl$indexes"),
                                createBasicSchema(),
                                getBasicOptions(),
                                Collections.emptyMap(),
                                config))
                .isInstanceOf(IndexesFlinkTableSource.class);
    }

    @Test
    void testIndexVirtualTableRestrictions() {
        for (String name : new String[] {"tbl$indexes", "tbl$index$indexes"}) {
            ObjectIdentifier identifier = ObjectIdentifier.of("default", "default", name);
            Map<String, String> options = getBasicOptions();
            assertThatThrownBy(() -> createTableSink(identifier, createBasicSchema(), options))
                    .isInstanceOf(UnsupportedOperationException.class);
            Configuration config = new Configuration();
            config.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.STREAMING);
            options.put("scan.startup.mode", "latest");
            assertThatThrownBy(
                            () ->
                                    createTableSource(
                                            identifier,
                                            createBasicSchema(),
                                            options,
                                            Collections.emptyMap(),
                                            config))
                    .isInstanceOf(ValidationException.class)
                    .hasStackTraceContaining("scan.startup.mode");
        }
    }

    @Test
    void testVirtualTableSinkIsRejected() {
        assertThatThrownBy(
                        () ->
                                createTableSink(
                                        BUCKETS_TABLE_IDENTIFIER,
                                        createBucketsSchema(),
                                        getBasicOptions()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only virtual table");
    }

    @Test
    void testStreamSourceDoesNotLoadLakePlugin() {
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("table.datalake.enabled", "true");
        properties.put("table.datalake.format", "paimon");
        properties.put("table.datalake.paimon.warehouse", "file:///tmp/fluss-test-warehouse");
        Configuration configuration = new Configuration();
        configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        FlinkTableSource original =
                (FlinkTableSource)
                        createTableSource(
                                STREAM_TABLE_IDENTIFIER,
                                createBasicSchema(),
                                properties,
                                Collections.emptyMap(),
                                configuration);
        FlinkTableSource source = (FlinkTableSource) original.copy();
        // A scan provider needs no ScanContext unless it executes a planner-side pushdown.
        assertThat(source.getScanRuntimeProvider(null)).isInstanceOf(SourceProvider.class);
        assertThat(((SourceProvider) source.getScanRuntimeProvider(null)).createSource())
                .isNotNull();

        properties.put("lookup.insert-if-not-exists", "true");
        assertThatThrownBy(
                        () ->
                                createTableSource(
                                        STREAM_TABLE_IDENTIFIER,
                                        createBasicSchema(),
                                        properties,
                                        Collections.emptyMap(),
                                        configuration))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("read-only $stream");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testStreamLookupAcceptsHistoricalPartitionOption(boolean async) {
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("table.datalake.enabled", "true");
        properties.put("table.datalake.format", "paimon");
        properties.put(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED.key(), "true");
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), String.valueOf(async));
        FlinkTableSource source =
                (FlinkTableSource)
                        createTableSource(
                                STREAM_TABLE_IDENTIFIER,
                                createBasicSchema(),
                                properties,
                                Collections.emptyMap(),
                                new Configuration());
        FlinkTableSource copiedSource = (FlinkTableSource) source.copy();
        assertThat(
                        copiedSource.getLookupRuntimeProvider(
                                createLookupContext(new int[][] {{0}, {2}})))
                .isInstanceOf(
                        async ? AsyncLookupFunctionProvider.class : LookupFunctionProvider.class);
    }

    @Test
    void testStreamLookupSupportsRegularPartitions() {
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put("table.datalake.enabled", "true");
        properties.put("table.datalake.format", "paimon");
        properties.put(FlinkConnectorOptions.LOOKUP_ASYNC.key(), "false");
        FlinkTableSource source =
                (FlinkTableSource)
                        createTableSource(
                                STREAM_TABLE_IDENTIFIER,
                                createBasicSchema(),
                                properties,
                                Collections.emptyMap(),
                                new Configuration());
        FlinkTableSource copiedSource = (FlinkTableSource) source.copy();
        assertThat(
                        copiedSource.getLookupRuntimeProvider(
                                createLookupContext(new int[][] {{0}, {2}})))
                .isInstanceOf(LookupFunctionProvider.class);
    }

    @Test
    void testSink() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> properties = getBasicOptionsWithBucketKey();
        properties.put(BUCKET_NUMBER.key(), "100");
        FlinkTableSink tableSink = (FlinkTableSink) createTableSink(schema, properties);
        List<String> bucketKeys = tableSink.getBucketKeys();
        assertThat(bucketKeys)
                .isEqualTo(Arrays.asList(properties.get(BUCKET_KEY.key()).split(",")));

        // test create table sink with custom properties is ok
        properties.put("k1", "v1");
        createTableSink(schema, properties);
    }

    @Test
    void testSinkDistributionModeForMergeEngine() {
        ResolvedSchema schema = createBasicSchema();

        // keyed modes are accepted for every merge engine
        for (String mergeEngine : new String[] {"first_row", "versioned", "aggregation"}) {
            for (String mode : new String[] {"auto", "bucket"}) {
                Map<String, String> properties = getBasicOptionsWithBucketKey();
                properties.put(ConfigOptions.TABLE_MERGE_ENGINE.key(), mergeEngine);
                properties.put(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE.key(), mode);
                createTableSink(schema, properties);
            }
        }

        // unkeyed modes are rejected for every merge engine
        for (String mergeEngine : new String[] {"first_row", "versioned", "aggregation"}) {
            for (String mode : new String[] {"none", "partition_dynamic"}) {
                Map<String, String> properties = getBasicOptionsWithBucketKey();
                properties.put(ConfigOptions.TABLE_MERGE_ENGINE.key(), mergeEngine);
                properties.put(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE.key(), mode);
                assertThatThrownBy(() -> createTableSink(schema, properties))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(
                                "'sink.distribution-mode' must be 'bucket', 'bucket_balance' or 'auto'");
            }
        }

        // bucket_balance is accepted for merge engines without Undo Recovery ...
        for (String mergeEngine : new String[] {"first_row", "versioned"}) {
            Map<String, String> properties = getBasicOptionsWithBucketKey();
            properties.put(ConfigOptions.TABLE_MERGE_ENGINE.key(), mergeEngine);
            properties.put(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE.key(), "bucket_balance");
            createTableSink(schema, properties);
        }

        // ... but rejected for aggregation, whose Undo Recovery assumes one writer per bucket
        Map<String, String> aggregationProperties = getBasicOptionsWithBucketKey();
        aggregationProperties.put(ConfigOptions.TABLE_MERGE_ENGINE.key(), "aggregation");
        aggregationProperties.put(
                FlinkConnectorOptions.SINK_DISTRIBUTION_MODE.key(), "bucket_balance");
        assertThatThrownBy(() -> createTableSink(schema, aggregationProperties))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not supported when Undo Recovery is enabled")
                .hasMessageContaining("BUCKET_BALANCE")
                .hasMessageContaining("Please use 'bucket' or 'auto'");

        // without a merge engine, all modes stay accepted (no Undo Recovery is involved)
        for (DistributionMode mode : DistributionMode.values()) {
            Map<String, String> properties = getBasicOptionsWithBucketKey();
            properties.put(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE.key(), mode.name());
            createTableSink(schema, properties);
        }
    }

    @Test
    void testRetractOptionValidation() {
        ResolvedSchema schema = createBasicSchema();
        Map<String, String> options = getBasicOptionsWithBucketKey();
        options.put(ConfigOptions.TABLE_MERGE_ENGINE.key(), "aggregation");
        options.put(FlinkConnectorOptions.SINK_ENABLE_RETRACT.key(), "true");
        options.put(FlinkConnectorOptions.SINK_IGNORE_DELETE.key(), "false");

        assertThatThrownBy(() -> createTableSink(schema, options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'table.exec.sink.upsert-materialize' = 'NONE'");
        Configuration noMaterializer = new Configuration();
        noMaterializer.setString("table.exec.sink.upsert-materialize", "NONE");
        assertThat(
                        createTableSink(OBJECT_IDENTIFIER, schema, options, noMaterializer)
                                .getChangelogMode(ChangelogMode.all()))
                .isEqualTo(ChangelogMode.all());

        Configuration batchMode = new Configuration();
        batchMode.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        assertThat(createTableSink(OBJECT_IDENTIFIER, schema, options, batchMode))
                .isInstanceOf(FlinkTableSink.class);

        // Sink-level validation runs before the session upsert-materialize check.
        Map<String, String> nonIdempotentOptions = new HashMap<>(options);
        nonIdempotentOptions.put(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE.key(), "false");
        assertThatThrownBy(() -> createTableSink(schema, nonIdempotentOptions))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("client.writer.enable-idempotence");

        options.put(FlinkConnectorOptions.SINK_IGNORE_DELETE.key(), "true");
        assertThatThrownBy(() -> createTableSink(schema, options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sink.enable-retract")
                .hasMessageContaining("sink.ignore-delete");

        options.put(FlinkConnectorOptions.SINK_ENABLE_RETRACT.key(), "false");
        DynamicTableSink sink = createTableSink(schema, options);
        assertThat(sink).isInstanceOf(FlinkTableSink.class);
        assertThat(sink.getChangelogMode(ChangelogMode.all()).getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
    }

    private ResolvedSchema createBasicSchema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("first", DataTypes.STRING().notNull()),
                        Column.physical("second", DataTypes.INT()),
                        Column.physical("third", DataTypes.STRING().notNull())),
                Collections.emptyList(),
                UniqueConstraint.primaryKey("PK_first_third", Arrays.asList("first", "third")));
    }

    private ResolvedSchema createBinlogSchema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("_change_type", DataTypes.STRING().notNull()),
                        Column.physical("_log_offset", DataTypes.BIGINT().notNull()),
                        Column.physical("_commit_timestamp", DataTypes.TIMESTAMP_LTZ(3).notNull()),
                        Column.physical(
                                "before",
                                DataTypes.ROW(
                                        DataTypes.FIELD("first", DataTypes.STRING().notNull()),
                                        DataTypes.FIELD("second", DataTypes.INT()),
                                        DataTypes.FIELD("third", DataTypes.STRING().notNull()))),
                        Column.physical(
                                "after",
                                DataTypes.ROW(
                                        DataTypes.FIELD("first", DataTypes.STRING().notNull()),
                                        DataTypes.FIELD("second", DataTypes.INT()),
                                        DataTypes.FIELD("third", DataTypes.STRING().notNull())))),
                Collections.emptyList(),
                null);
    }

    private ResolvedSchema createChangelogSchema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("_change_type", DataTypes.STRING().notNull()),
                        Column.physical("_log_offset", DataTypes.BIGINT().notNull()),
                        Column.physical("_commit_timestamp", DataTypes.TIMESTAMP_LTZ(3).notNull()),
                        Column.physical("first", DataTypes.STRING().notNull()),
                        Column.physical("second", DataTypes.INT()),
                        Column.physical("third", DataTypes.STRING().notNull())),
                Collections.emptyList(),
                null);
    }

    private ResolvedSchema createBucketsSchema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("table_path", DataTypes.STRING().notNull()),
                        Column.physical("table_id", DataTypes.BIGINT().notNull()),
                        Column.physical("partition_id", DataTypes.BIGINT()),
                        Column.physical("partition_name", DataTypes.STRING()),
                        Column.physical("bucket_id", DataTypes.INT().notNull()),
                        Column.physical("leader_id", DataTypes.INT()),
                        Column.physical("leader_epoch", DataTypes.INT()),
                        Column.physical("bucket_epoch", DataTypes.INT()),
                        Column.physical(
                                "replicas", DataTypes.ARRAY(DataTypes.INT().notNull()).notNull()),
                        Column.physical(
                                "isr", DataTypes.ARRAY(DataTypes.INT().notNull()).notNull())),
                Collections.emptyList(),
                null);
    }

    private static Map<String, String> getBasicOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "fluss");
        options.put(BOOTSTRAP_SERVERS.key(), "0.0.0.1:9092");
        return options;
    }

    private static Map<String, String> getBasicOptionsWithBucketKey() {
        Map<String, String> basicOptions = getBasicOptions();
        basicOptions.put(BUCKET_KEY.key(), "first");
        basicOptions.put(BUCKET_NUMBER.key(), "1");
        return basicOptions;
    }

    private DynamicTableSource createTableSource(
            ResolvedSchema schema, Map<String, String> options) {
        return createTableSource(schema, options, Collections.emptyMap());
    }

    private DynamicTableSource createTableSource(
            ResolvedSchema schema,
            Map<String, String> options,
            Map<String, String> enrichmentOptions) {
        return createTableSource(
                OBJECT_IDENTIFIER, schema, options, enrichmentOptions, new Configuration());
    }

    private DynamicTableSource createTableSource(
            ObjectIdentifier objectIdentifier,
            ResolvedSchema schema,
            Map<String, String> options,
            Map<String, String> enrichmentOptions,
            Configuration configuration) {
        return createTableSource(
                objectIdentifier,
                schema,
                options,
                enrichmentOptions,
                configuration,
                schema.getPrimaryKey()
                        .map(UniqueConstraint::getColumns)
                        .orElse(Collections.emptyList()));
    }

    private DynamicTableSource createTableSource(
            ObjectIdentifier objectIdentifier,
            ResolvedSchema schema,
            Map<String, String> options,
            Map<String, String> enrichmentOptions,
            Configuration configuration,
            List<String> partitionKeys) {
        FlinkTableFactory tableFactory = createFlinkTableFactory();
        FactoryUtil.DefaultDynamicTableContext context =
                new FactoryUtil.DefaultDynamicTableContext(
                        objectIdentifier,
                        new ResolvedCatalogTable(
                                CatalogTableAdapter.toCatalogTable(
                                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                                        "mock source",
                                        partitionKeys,
                                        options),
                                schema),
                        enrichmentOptions,
                        configuration,
                        Thread.currentThread().getContextClassLoader(),
                        false);
        return tableFactory.createDynamicTableSource(context);
    }

    private DynamicTableSink createTableSink(ResolvedSchema schema, Map<String, String> options) {
        return createTableSink(OBJECT_IDENTIFIER, schema, options);
    }

    private DynamicTableSink createTableSink(
            ObjectIdentifier objectIdentifier, ResolvedSchema schema, Map<String, String> options) {
        return createTableSink(objectIdentifier, schema, options, new Configuration());
    }

    private DynamicTableSink createTableSink(
            ObjectIdentifier objectIdentifier,
            ResolvedSchema schema,
            Map<String, String> options,
            Configuration configuration) {
        FlinkTableFactory tableFactory = createFlinkTableFactory();
        FactoryUtil.DefaultDynamicTableContext context =
                new FactoryUtil.DefaultDynamicTableContext(
                        objectIdentifier,
                        new ResolvedCatalogTable(
                                CatalogTableAdapter.toCatalogTable(
                                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                                        "mock sink",
                                        Collections.emptyList(),
                                        options),
                                schema),
                        Collections.emptyMap(),
                        configuration,
                        Thread.currentThread().getContextClassLoader(),
                        false);
        return tableFactory.createDynamicTableSink(context);
    }

    /** Creates a lookup context using the API available in the tested Flink version. */
    protected LookupTableSource.LookupContext createLookupContext(int[][] lookupKeys) {
        return new LookupRuntimeProviderContext(lookupKeys);
    }

    /** Creates a lookup context with the planner's custom-shuffle preference. */
    protected LookupTableSource.LookupContext createLookupContext(
            int[][] lookupKeys, boolean preferCustomShuffle) {
        return createLookupContext(lookupKeys);
    }

    /** Whether this Flink version can report and apply lookup custom shuffle. */
    protected boolean supportsLookupCustomShuffle() {
        return false;
    }

    public static FlinkTableFactory createFlinkTableFactory() {
        Optional<Factory> factory = createDefaultFlinkCatalog().getFactory();
        FlinkTableFactory tableFactory = (FlinkTableFactory) factory.get();
        return tableFactory;
    }

    public static FlinkCatalog createDefaultFlinkCatalog() {
        String catalogName = "my_catalog";
        String bootstrapServers = "localhost:9092";
        String dbName = "my_db";

        Map<String, String> options = new HashMap<>();
        options.put(FlinkConnectorOptions.BOOTSTRAP_SERVERS.key(), bootstrapServers);
        options.put(FlinkCatalogOptions.DEFAULT_DATABASE.key(), dbName);
        options.put(CommonCatalogOptions.CATALOG_TYPE.key(), FlinkCatalogFactory.IDENTIFIER);

        // test create catalog
        FlinkCatalog actualCatalog =
                (FlinkCatalog)
                        FactoryUtil.createCatalog(
                                catalogName,
                                options,
                                new Configuration(),
                                Thread.currentThread().getContextClassLoader());

        return actualCatalog;
    }
}
