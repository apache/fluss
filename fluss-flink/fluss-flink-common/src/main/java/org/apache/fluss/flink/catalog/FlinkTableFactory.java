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
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.lake.LakeFlinkCatalog;
import org.apache.fluss.flink.lake.LakeTableFactory;
import org.apache.fluss.flink.sink.FlinkTableSink;
import org.apache.fluss.flink.sink.PlannedTableSchema;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.source.BinlogFlinkTableSource;
import org.apache.fluss.flink.source.BucketsFlinkTableSource;
import org.apache.fluss.flink.source.ChangelogFlinkTableSource;
import org.apache.fluss.flink.source.FlinkTableSource;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions.UpsertMaterialize;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_SINK_UPSERT_MATERIALIZE;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_FORMAT;
import static org.apache.fluss.config.ConfigOptions.TABLE_DELETE_BEHAVIOR;
import static org.apache.fluss.config.FlussConfigUtils.CLIENT_PREFIX;
import static org.apache.fluss.config.FlussConfigUtils.TABLE_PREFIX;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_BRANCH_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_DATABASE_NAME_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_NAME_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_SPLITTER;
import static org.apache.fluss.flink.catalog.FlinkCatalog.resolveToLakeObjectName;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getBucketKeyIndexes;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getBucketKeys;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.validateDistributionModeForMergeEngine;
import static org.apache.fluss.flink.utils.FlinkConversions.toFlinkOption;

/** Factory to create table source and table sink for Fluss. */
public class FlinkTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    protected final LakeFlinkCatalog lakeFlinkCatalog;
    private final Function<Context, TableInfo> sinkTableInfoLoader;
    private volatile LakeTableFactory lakeTableFactory;

    /** Creates a factory without access to a Fluss Catalog's Admin. */
    public FlinkTableFactory(LakeFlinkCatalog lakeFlinkCatalog) {
        this(lakeFlinkCatalog, context -> null);
    }

    FlinkTableFactory(
            LakeFlinkCatalog lakeFlinkCatalog, Function<Context, TableInfo> sinkTableInfoLoader) {
        this.lakeFlinkCatalog = lakeFlinkCatalog;
        this.sinkTableInfoLoader = sinkTableInfoLoader;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        // check whether should read from datalake
        ObjectIdentifier tableIdentifier = context.getObjectIdentifier();
        String tableName = tableIdentifier.getObjectName();
        if (tableName.contains(LAKE_TABLE_SPLITTER)) {
            ObjectIdentifier lakeIdentifier =
                    resolveToLakeIdentifier(
                            tableIdentifier,
                            context.getCatalogTable().getOptions(),
                            lakeFlinkCatalog.getLakeFormat());
            lakeTableFactory = mayInitLakeTableFactory();
            return lakeTableFactory.createDynamicTableSource(context, lakeIdentifier);
        }

        // Check if this is a $changelog suffix in table name
        if (tableName.endsWith(FlinkCatalog.CHANGELOG_TABLE_SUFFIX)) {
            return createChangelogTableSource(context, tableIdentifier, tableName);
        }

        // Check if this is a $binlog suffix in table name
        if (tableName.endsWith(FlinkCatalog.BINLOG_TABLE_SUFFIX)) {
            return createBinlogTableSource(context, tableIdentifier, tableName);
        }

        if (tableName.endsWith(FlinkCatalog.BUCKETS_TABLE_SUFFIX)) {
            return createBucketsTableSource(context, tableIdentifier, tableName);
        }

        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig tableOptions = helper.getOptions();
        validateSourceOptions(tableOptions);

        boolean isStreamingMode =
                context.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING;

        RowType tableOutputType = (RowType) context.getPhysicalRowDataType().getLogicalType();

        ZoneId timeZone =
                FlinkConnectorOptionsUtils.getLocalTimeZone(
                        context.getConfiguration().get(TableConfigOptions.LOCAL_TIME_ZONE));
        final FlinkConnectorOptionsUtils.StartupOptions startupOptions =
                FlinkConnectorOptionsUtils.getStartupOptions(tableOptions, timeZone);
        final FlinkConnectorOptionsUtils.BoundedOptions boundedOptions =
                FlinkConnectorOptionsUtils.getBoundedOptions(tableOptions, timeZone);

        ResolvedSchema resolvedSchema = context.getCatalogTable().getResolvedSchema();
        ResolvedCatalogTable resolvedCatalogTable = context.getCatalogTable();
        int[] primaryKeyIndexes = resolvedSchema.getPrimaryKeyIndexes();
        int[] partitionKeyIndexes =
                resolvedCatalogTable.getPartitionKeys().stream()
                        .mapToInt(tableOutputType::getFieldIndex)
                        .toArray();
        int[] bucketKeyIndexes = getBucketKeyIndexes(tableOptions, tableOutputType);

        // options for lookup
        LookupCache cache = null;
        LookupOptions.LookupCacheType lookupCacheType = tableOptions.get(LookupOptions.CACHE_TYPE);
        if (lookupCacheType.equals(LookupOptions.LookupCacheType.PARTIAL)) {
            cache = DefaultLookupCache.fromConfig(tableOptions);
        }

        // other option values
        long partitionDiscoveryIntervalMs =
                tableOptions
                        .get(FlinkConnectorOptions.SCAN_PARTITION_DISCOVERY_INTERVAL)
                        .toMillis();
        int splitAssignmentBatchSize =
                tableOptions.get(FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE);

        LeaseContext leaseContext = LeaseContext.fromConf(tableOptions);
        boolean streamTable = FlinkCatalog.isStreamTableName(tableName);
        boolean lakeUnionReadEnabled =
                !streamTable
                        && tableOptions.get(toFlinkOption(ConfigOptions.TABLE_DATALAKE_ENABLED));
        TablePath sourceTablePath = toFlussTablePath(tableIdentifier);
        if (streamTable) {
            sourceTablePath =
                    TablePath.of(
                            tableIdentifier.getDatabaseName(),
                            tableName.substring(
                                    0,
                                    tableName.length()
                                            - FlinkCatalog.STREAM_TABLE_SUFFIX.length()));
            if (tableOptions.get(FlinkConnectorOptions.LOOKUP_INSERT_IF_NOT_EXISTS)) {
                throw new UnsupportedOperationException(
                        "lookup.insert-if-not-exists is not supported for read-only $stream tables.");
            }
        }
        return new FlinkTableSource(
                sourceTablePath,
                toFlussClientConfig(
                        context.getCatalogTable().getOptions(), context.getConfiguration()),
                toFlussTableConfig(tableOptions),
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                isStreamingMode,
                startupOptions,
                boundedOptions,
                tableOptions.get(FlinkConnectorOptions.LOOKUP_ASYNC),
                tableOptions.get(FlinkConnectorOptions.LOOKUP_INSERT_IF_NOT_EXISTS),
                cache,
                lookupCacheType,
                partitionDiscoveryIntervalMs,
                splitAssignmentBatchSize,
                lakeUnionReadEnabled,
                tableOptions.get(toFlinkOption(ConfigOptions.TABLE_MERGE_ENGINE)),
                context.getCatalogTable().getOptions(),
                leaseContext);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        String tableName = context.getObjectIdentifier().getObjectName();
        if (FlinkCatalog.isStreamTableName(tableName)) {
            throw new UnsupportedOperationException(
                    String.format("Cannot write to read-only $stream table %s.", tableName));
        }
        if (FlinkCatalog.isVirtualTableName(tableName)) {
            throw new UnsupportedOperationException(
                    String.format("Cannot write to read-only virtual table %s.", tableName));
        }
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig tableOptions = helper.getOptions();

        boolean isStreamingMode =
                context.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING;

        ResolvedCatalogTable resolvedCatalogTable = context.getCatalogTable();
        List<String> partitionKeys = resolvedCatalogTable.getPartitionKeys();

        RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();

        TablePath tablePath = toFlussTablePath(context.getObjectIdentifier());
        Configuration clientConfig =
                toFlussClientConfig(resolvedCatalogTable.getOptions(), context.getConfiguration());
        boolean enableRetract = tableOptions.get(FlinkConnectorOptions.SINK_ENABLE_RETRACT);
        MergeEngineType mergeEngineType =
                tableOptions.get(toFlinkOption(ConfigOptions.TABLE_MERGE_ENGINE));
        PlannedTableSchema plannedRetractSchema = null;
        if (enableRetract) {
            TableInfo tableInfo = sinkTableInfoLoader.apply(context);
            if (tableInfo != null) {
                // The enclosing Flink ROW can be NOT NULL independently of its fields.
                if (rowType.getFields()
                        .equals(
                                FlinkConversions.toFlinkRowType(tableInfo.getRowType())
                                        .getFields())) {
                    plannedRetractSchema =
                            new PlannedTableSchema(tableInfo.getTableId(), tableInfo.getSchemaId());
                }
                TableConfig persisted = tableInfo.getTableConfig();
                mergeEngineType = persisted.getMergeEngineType().orElse(null);
                for (String column : tableInfo.getSchema().getColumnNames()) {
                    ConfigOption<Boolean> option =
                            toFlinkOption(FlussConfigUtils.fieldIgnoreRetractOption(column));
                    validateRetractOption(
                            tablePath,
                            option.key(),
                            persisted.isFieldIgnoreRetract(column),
                            tableOptions.get(option));
                }
            }
        }

        // SQL hints can change options, but they cannot change the stored merge engine.
        boolean aggregationSink =
                mergeEngineType == MergeEngineType.AGGREGATION
                        || FlinkCatalog.hasAggregationMergeEngine(resolvedCatalogTable.getOrigin());
        if (aggregationSink
                && context.getConfiguration().get(TABLE_EXEC_SINK_UPSERT_MATERIALIZE)
                        != UpsertMaterialize.NONE) {
            throw new ValidationException(
                    "Flink SQL sinks using the aggregation merge engine require the upsert "
                            + "materializer to be disabled. Run SET '"
                            + TABLE_EXEC_SINK_UPSERT_MATERIALIZE.key()
                            + "' = 'NONE' before planning the INSERT.");
        }

        // For primary key tables with any merge engine, keyed shuffle must be enabled
        // to ensure correct data routing.
        int[] primaryKeyIndexes = context.getPrimaryKeyIndexes();
        DistributionMode distributionMode =
                tableOptions.get(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE);
        if (primaryKeyIndexes.length > 0) {
            validateDistributionModeForMergeEngine(mergeEngineType, distributionMode);
        }

        return new FlinkTableSink(
                tablePath,
                clientConfig,
                rowType,
                primaryKeyIndexes,
                partitionKeys,
                isStreamingMode,
                mergeEngineType,
                tableOptions.get(toFlinkOption(TABLE_DATALAKE_FORMAT)),
                tableOptions.get(FlinkConnectorOptions.SINK_IGNORE_DELETE),
                tableOptions.get(toFlinkOption(TABLE_DELETE_BEHAVIOR)),
                tableOptions.get(FlinkConnectorOptions.BUCKET_NUMBER),
                getBucketKeys(tableOptions),
                distributionMode,
                tableOptions.getOptional(FlinkConnectorOptions.SINK_PRODUCER_ID).orElse(null),
                enableRetract,
                plannedRetractSchema);
    }

    private static void validateRetractOption(
            TablePath tablePath, String key, boolean tableValue, boolean statementValue) {
        if (tableValue != statementValue) {
            throw new ValidationException(
                    String.format(
                            "Cannot override Fluss table option '%s' for %s: table value %s, "
                                    + "statement value %s. Configure this option on the Fluss table.",
                            key, tablePath, tableValue, statementValue));
        }
    }

    @Override
    public String factoryIdentifier() {
        return FlinkCatalogFactory.IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(Collections.singletonList(FlinkConnectorOptions.BOOTSTRAP_SERVERS));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        HashSet<ConfigOption<?>> options =
                new HashSet<>(
                        Arrays.asList(
                                FlinkConnectorOptions.AUTO_INCREMENT_FIELDS,
                                FlinkConnectorOptions.BUCKET_KEY,
                                FlinkConnectorOptions.BUCKET_NUMBER,
                                FlinkConnectorOptions.SCAN_STARTUP_MODE,
                                FlinkConnectorOptions.SCAN_STARTUP_TIMESTAMP,
                                FlinkConnectorOptions.SCAN_COMMIT_OFFSET_ON_CHECKPOINT,
                                FlinkConnectorOptions.SCAN_BOUNDED_MODE,
                                FlinkConnectorOptions.SCAN_BOUNDED_TIMESTAMP,
                                FlinkConnectorOptions.SCAN_PARTITION_DISCOVERY_INTERVAL,
                                FlinkConnectorOptions.SCAN_FILTER_UNCHANGED_ROW_ENABLED,
                                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE,
                                FlinkConnectorOptions.SCAN_KV_SNAPSHOT_LEASE_ID,
                                FlinkConnectorOptions.SCAN_KV_SNAPSHOT_LEASE_DURATION,
                                FlinkConnectorOptions.LOOKUP_ASYNC,
                                FlinkConnectorOptions.LOOKUP_INSERT_IF_NOT_EXISTS,
                                FlinkConnectorOptions.LOOKUP_FULL_CACHE_WRITE_BUFFER_SIZE,
                                FlinkConnectorOptions.LOOKUP_FULL_CACHE_WRITE_BUFFER_COUNT,
                                FlinkConnectorOptions.LOOKUP_FULL_CACHE_BLOCK_CACHE_SIZE,
                                FlinkConnectorOptions.LOOKUP_FULL_CACHE_MAX_BACKGROUND_JOBS,
                                FlinkConnectorOptions.LOOKUP_FULL_CACHE_MAX_OPEN_FILES,
                                FlinkConnectorOptions.SINK_IGNORE_DELETE,
                                FlinkConnectorOptions.SINK_ENABLE_RETRACT,
                                FlinkConnectorOptions.SINK_BUCKET_SHUFFLE,
                                FlinkConnectorOptions.SINK_DISTRIBUTION_MODE,
                                FlinkConnectorOptions.SINK_PRODUCER_ID,
                                LookupOptions.MAX_RETRIES,
                                LookupOptions.CACHE_TYPE,
                                LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS,
                                LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE,
                                LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY,
                                LookupOptions.PARTIAL_CACHE_MAX_ROWS));
        // forward all fluss table and client options
        options.addAll(FlinkConnectorOptions.TABLE_OPTIONS);
        options.addAll(FlinkConnectorOptions.CLIENT_OPTIONS);
        return options;
    }

    static ObjectIdentifier resolveToLakeIdentifier(
            ObjectIdentifier flinkIdentifier,
            Map<String, String> lakeTableOptions,
            DataLakeFormat lakeFormat) {
        String lakeDatabaseName =
                lakeTableOptions.getOrDefault(
                        LAKE_TABLE_DATABASE_NAME_OPTION, flinkIdentifier.getDatabaseName());
        String lakeObjectName =
                resolveToLakeObjectName(
                        lakeTableOptions.get(LAKE_TABLE_NAME_OPTION),
                        flinkIdentifier.getObjectName(),
                        lakeFormat,
                        lakeTableOptions.get(LAKE_TABLE_BRANCH_OPTION));
        return ObjectIdentifier.of(
                flinkIdentifier.getCatalogName(), lakeDatabaseName, lakeObjectName);
    }

    private static Configuration toFlussClientConfig(
            Map<String, String> tableOptions, ReadableConfig flinkConfig) {
        Configuration flussConfig = new Configuration();
        flussConfig.setString(
                ConfigOptions.BOOTSTRAP_SERVERS.key(),
                tableOptions.get(FlinkConnectorOptions.BOOTSTRAP_SERVERS.key()));

        tableOptions.forEach(
                (key, value) -> {
                    if (key.startsWith(CLIENT_PREFIX)
                            || key.equals(
                                    FlinkConnectorOptions.SCAN_FILTER_UNCHANGED_ROW_ENABLED
                                            .key())) {
                        flussConfig.setString(key, value);
                    }
                });

        // Todo support LookupOptions.MAX_RETRIES. Currently, Fluss doesn't support connector level
        // retry. The option 'client.lookup.max-retries' is only for dealing with the
        // RetriableException return by server not all exceptions. Trace by:
        // https://github.com/apache/fluss/issues/2099
        return flussConfig;
    }

    private static TableConfig toFlussTableConfig(ReadableConfig tableOptions) {
        Configuration tableConfig = new Configuration();

        // forward all table-level configs by iterating through known table options
        // this approach is safer than using toMap() which may not exist in all Flink versions
        for (ConfigOption<?> option : FlinkConnectorOptions.TABLE_OPTIONS) {
            if (option.key().startsWith(TABLE_PREFIX)) {
                Object value = tableOptions.getOptional(option).orElse(null);
                if (value != null) {
                    // convert value to string for configuration storage
                    tableConfig.setString(option.key(), value.toString());
                }
            }
        }

        return new TableConfig(tableConfig);
    }

    private static TablePath toFlussTablePath(ObjectIdentifier tablePath) {
        return TablePath.of(tablePath.getDatabaseName(), tablePath.getObjectName());
    }

    private LakeTableFactory mayInitLakeTableFactory() {
        if (lakeTableFactory == null) {
            synchronized (this) {
                if (lakeTableFactory == null) {
                    lakeTableFactory = new LakeTableFactory(lakeFlinkCatalog);
                }
            }
        }
        return lakeTableFactory;
    }

    /**
     * Validates table source options explicitly recognized by Flink.
     *
     * @param tableOptions the table options to validate
     */
    private static void validateSourceOptions(ReadableConfig tableOptions) {
        FlinkConnectorOptionsUtils.validateTableSourceOptions(tableOptions);
    }

    /** Creates a ChangelogFlinkTableSource for $changelog virtual tables. */
    private DynamicTableSource createChangelogTableSource(
            Context context, ObjectIdentifier tableIdentifier, String tableName) {
        // Extract the base table name by removing the $changelog suffix
        String baseTableName =
                tableName.substring(
                        0, tableName.length() - FlinkCatalog.CHANGELOG_TABLE_SUFFIX.length());

        boolean isStreamingMode =
                context.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING;

        // tableOutputType includes metadata columns: [_change_type, _log_offset, _commit_timestamp,
        // data_cols...]
        RowType tableOutputType = (RowType) context.getPhysicalRowDataType().getLogicalType();

        // Extract data columns type (skip the 3 metadata columns) for index calculations
        int numMetadataColumns = 3;
        List<RowType.RowField> dataFields =
                tableOutputType
                        .getFields()
                        .subList(numMetadataColumns, tableOutputType.getFieldCount());
        RowType dataColumnsType = new RowType(new ArrayList<>(dataFields));

        Map<String, String> catalogTableOptions = context.getCatalogTable().getOptions();
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig tableOptions = helper.getOptions();
        validateSourceOptions(tableOptions);

        ZoneId timeZone =
                FlinkConnectorOptionsUtils.getLocalTimeZone(
                        context.getConfiguration().get(TableConfigOptions.LOCAL_TIME_ZONE));
        final FlinkConnectorOptionsUtils.StartupOptions startupOptions =
                FlinkConnectorOptionsUtils.getStartupOptions(tableOptions, timeZone);
        final FlinkConnectorOptionsUtils.BoundedOptions boundedOptions =
                FlinkConnectorOptionsUtils.getBoundedOptions(tableOptions, timeZone);

        ResolvedCatalogTable resolvedCatalogTable = context.getCatalogTable();

        // Partition key indexes based on data columns
        int[] partitionKeyIndexes =
                resolvedCatalogTable.getPartitionKeys().stream()
                        .mapToInt(dataColumnsType::getFieldIndex)
                        .toArray();

        long partitionDiscoveryIntervalMs =
                tableOptions
                        .get(FlinkConnectorOptions.SCAN_PARTITION_DISCOVERY_INTERVAL)
                        .toMillis();
        int splitAssignmentBatchSize =
                tableOptions.get(FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE);

        return new ChangelogFlinkTableSource(
                TablePath.of(tableIdentifier.getDatabaseName(), baseTableName),
                toFlussClientConfig(catalogTableOptions, context.getConfiguration()),
                tableOutputType,
                partitionKeyIndexes,
                isStreamingMode,
                startupOptions,
                boundedOptions,
                partitionDiscoveryIntervalMs,
                splitAssignmentBatchSize,
                catalogTableOptions);
    }

    /** Creates a BinlogFlinkTableSource for $binlog virtual tables. */
    private DynamicTableSource createBinlogTableSource(
            Context context, ObjectIdentifier tableIdentifier, String tableName) {
        // Extract the base table name by removing the $binlog suffix
        String baseTableName =
                tableName.substring(
                        0, tableName.length() - FlinkCatalog.BINLOG_TABLE_SUFFIX.length());

        boolean isStreamingMode =
                context.getConfiguration().get(ExecutionOptions.RUNTIME_MODE)
                        == RuntimeExecutionMode.STREAMING;

        // tableOutputType: [_change_type, _log_offset, _commit_timestamp, before ROW<...>, after
        // ROW<...>]
        RowType tableOutputType = (RowType) context.getPhysicalRowDataType().getLogicalType();

        Map<String, String> catalogTableOptions = context.getCatalogTable().getOptions();
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig tableOptions = helper.getOptions();
        validateSourceOptions(tableOptions);

        ZoneId timeZone =
                FlinkConnectorOptionsUtils.getLocalTimeZone(
                        context.getConfiguration().get(TableConfigOptions.LOCAL_TIME_ZONE));
        final FlinkConnectorOptionsUtils.StartupOptions startupOptions =
                FlinkConnectorOptionsUtils.getStartupOptions(tableOptions, timeZone);
        final FlinkConnectorOptionsUtils.BoundedOptions boundedOptions =
                FlinkConnectorOptionsUtils.getBoundedOptions(tableOptions, timeZone);

        // Check if the table is partitioned from the internal option
        boolean isPartitioned =
                tableOptions.get(FlinkConnectorOptions.INTERNAL_BINLOG_IS_PARTITIONED);

        long partitionDiscoveryIntervalMs =
                tableOptions
                        .get(FlinkConnectorOptions.SCAN_PARTITION_DISCOVERY_INTERVAL)
                        .toMillis();
        int splitAssignmentBatchSize =
                tableOptions.get(FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE);

        return new BinlogFlinkTableSource(
                TablePath.of(tableIdentifier.getDatabaseName(), baseTableName),
                toFlussClientConfig(catalogTableOptions, context.getConfiguration()),
                tableOutputType,
                isPartitioned,
                isStreamingMode,
                startupOptions,
                boundedOptions,
                partitionDiscoveryIntervalMs,
                splitAssignmentBatchSize,
                catalogTableOptions);
    }

    /** Creates a bounded source for a {@code $buckets} virtual table. */
    private DynamicTableSource createBucketsTableSource(
            Context context, ObjectIdentifier tableIdentifier, String tableName) {
        String baseTableName =
                tableName.substring(
                        0, tableName.length() - FlinkCatalog.BUCKETS_TABLE_SUFFIX.length());
        RowType tableOutputType = (RowType) context.getPhysicalRowDataType().getLogicalType();
        return new BucketsFlinkTableSource(
                TablePath.of(tableIdentifier.getDatabaseName(), baseTableName),
                toFlussClientConfig(
                        context.getCatalogTable().getOptions(), context.getConfiguration()),
                tableOutputType);
    }
}
