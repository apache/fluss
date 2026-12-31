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

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.catalog.ParsedTableName.TableType;
import org.apache.fluss.flink.lake.LakeFlinkCatalog;
import org.apache.fluss.flink.lake.LakeTableFactory;
import org.apache.fluss.flink.sink.FlinkTableSink;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.source.BinlogFlinkTableSource;
import org.apache.fluss.flink.source.BucketsFlinkTableSource;
import org.apache.fluss.flink.source.ChangelogFlinkTableSource;
import org.apache.fluss.flink.source.FlinkTableSource;
import org.apache.fluss.flink.source.IndexFlinkTableSource;
import org.apache.fluss.flink.source.IndexesFlinkTableSource;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.StringUtils;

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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_SINK_UPSERT_MATERIALIZE;
import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_FORMAT;
import static org.apache.fluss.config.ConfigOptions.TABLE_DELETE_BEHAVIOR;
import static org.apache.fluss.config.FlussConfigUtils.CLIENT_PREFIX;
import static org.apache.fluss.config.FlussConfigUtils.TABLE_PREFIX;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_BRANCH_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_DATABASE_NAME_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.LAKE_TABLE_NAME_OPTION;
import static org.apache.fluss.flink.catalog.FlinkCatalog.resolveToLakeObjectName;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getBucketKeyIndexes;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.getBucketKeys;
import static org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils.validateDistributionModeForMergeEngine;
import static org.apache.fluss.flink.utils.FlinkConversions.toFlinkOption;

/** Factory to create table source and table sink for Fluss. */
public class FlinkTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    protected final LakeFlinkCatalog lakeFlinkCatalog;
    private volatile LakeTableFactory lakeTableFactory;

    public FlinkTableFactory(LakeFlinkCatalog lakeFlinkCatalog) {
        this.lakeFlinkCatalog = lakeFlinkCatalog;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        // check whether should read from datalake
        ObjectIdentifier tableIdentifier = context.getObjectIdentifier();
        ParsedTableName parsed = ParsedTableName.parse(tableIdentifier.getObjectName());
        if (parsed.getTableType() == TableType.LAKE) {
            context = sanitizeLakeTableContext(context, tableIdentifier);
            ObjectIdentifier lakeIdentifier =
                    resolveToLakeIdentifier(
                            tableIdentifier,
                            context.getCatalogTable().getOptions(),
                            lakeFlinkCatalog.getLakeFormat());
            lakeTableFactory = mayInitLakeTableFactory();
            return lakeTableFactory.createDynamicTableSource(context, lakeIdentifier);
        }

        TablePath sourceTablePath =
                TablePath.of(tableIdentifier.getDatabaseName(), parsed.getBaseTableName());
        if (parsed.isIndexVirtualTable()) {
            return createIndexSource(context, sourceTablePath, parsed);
        }
        if (parsed.getTableType() == TableType.CHANGELOG) {
            return createChangelogTableSource(context, sourceTablePath);
        }
        if (parsed.getTableType() == TableType.BINLOG) {
            return createBinlogTableSource(context, sourceTablePath);
        }
        if (parsed.getTableType() == TableType.BUCKETS) {
            return createBucketsTableSource(context, sourceTablePath);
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
        boolean streamTable = parsed.getTableType() == TableType.STREAM;
        boolean lakeUnionReadEnabled =
                !streamTable
                        && tableOptions.get(toFlinkOption(ConfigOptions.TABLE_DATALAKE_ENABLED));
        if (streamTable) {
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
                tableOptions.get(FlinkConnectorOptions.SCAN_READ_MODE),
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
        ParsedTableName parsed = ParsedTableName.parse(tableName);
        if (parsed.getTableType() == TableType.STREAM) {
            throw new UnsupportedOperationException(
                    String.format("Cannot write to read-only $stream table %s.", tableName));
        }
        if (parsed.isVirtualTable()) {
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
        boolean sinkIgnoreDelete = tableOptions.get(FlinkConnectorOptions.SINK_IGNORE_DELETE);
        MergeEngineType mergeEngineType =
                tableOptions.get(toFlinkOption(ConfigOptions.TABLE_MERGE_ENGINE));

        // For primary key tables with any merge engine, keyed shuffle must be enabled
        // to ensure correct data routing.
        int[] primaryKeyIndexes = context.getPrimaryKeyIndexes();
        DistributionMode distributionMode =
                tableOptions.get(FlinkConnectorOptions.SINK_DISTRIBUTION_MODE);
        if (primaryKeyIndexes.length > 0) {
            validateDistributionModeForMergeEngine(mergeEngineType, distributionMode);
        }

        List<Schema.SequenceGroup> sequenceGroups =
                FlinkConversions.parseSequenceGroups(resolvedCatalogTable.getOptions());
        FlinkTableSink sink =
                new FlinkTableSink(
                        tablePath,
                        clientConfig,
                        rowType,
                        primaryKeyIndexes,
                        partitionKeys,
                        isStreamingMode,
                        mergeEngineType,
                        tableOptions.get(toFlinkOption(TABLE_DATALAKE_FORMAT)),
                        sinkIgnoreDelete,
                        tableOptions.get(toFlinkOption(TABLE_DELETE_BEHAVIOR)),
                        tableOptions.get(FlinkConnectorOptions.BUCKET_NUMBER),
                        getBucketKeys(tableOptions),
                        distributionMode,
                        distributionMode == DistributionMode.ADAPTIVE_RANGE
                                ? toFlussTableConfig(tableOptions).getStatisticsColumns()
                                : StatisticsColumnsConfig.disabled(),
                        tableOptions.get(FlinkConnectorOptions.SINK_RANGE_DISTRIBUTION_COLUMNS),
                        tableOptions
                                .getOptional(FlinkConnectorOptions.SINK_PRODUCER_ID)
                                .orElse(null),
                        enableRetract,
                        new HashSet<>(FlinkConversions.getAutoIncrementColumns(tableOptions)),
                        sequenceGroups);
        if (isStreamingMode
                && enableRetract
                && context.getConfiguration().get(TABLE_EXEC_SINK_UPSERT_MATERIALIZE)
                        != UpsertMaterialize.NONE) {
            throw new ValidationException(
                    "Flink SQL aggregation sinks with retract enabled require the upsert "
                            + "materializer to be disabled. Run SET '"
                            + TABLE_EXEC_SINK_UPSERT_MATERIALIZE.key()
                            + "' = 'NONE' before planning the INSERT.");
        }
        return sink;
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
                                FlinkConnectorOptions.SCAN_READ_MODE,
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
                                FlinkConnectorOptions.LOOKUP_ALLOW_ASYNC_INDEX,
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
                                FlinkConnectorOptions.SINK_RANGE_DISTRIBUTION_COLUMNS,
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

    private static Context sanitizeLakeTableContext(
            Context context, ObjectIdentifier tableIdentifier) {
        Map<String, String> options = context.getCatalogTable().getOptions();
        String key = FlinkConnectorOptions.SCAN_READ_MODE.key();
        if (!options.containsKey(key)) {
            return context;
        }
        FlinkConnectorOptions.ScanReadMode mode;
        try {
            mode =
                    org.apache.flink.configuration.Configuration.fromMap(options)
                            .get(FlinkConnectorOptions.SCAN_READ_MODE);
        } catch (IllegalArgumentException invalidMode) {
            throw new ValidationException(
                    "Invalid value for " + key + ": " + options.get(key), invalidMode);
        }
        if (mode == FlinkConnectorOptions.ScanReadMode.SYNC_INDEX_WATERMARK) {
            throw new ValidationException(
                    "scan.read-mode='sync-index-watermark' does not support $lake tables: "
                            + tableIdentifier);
        }
        Map<String, String> lakeOptions = new HashMap<>(options);
        lakeOptions.remove(key);
        return new FactoryUtil.DefaultDynamicTableContext(
                tableIdentifier,
                context.getCatalogTable().copy(lakeOptions),
                context.getEnrichmentOptions(),
                context.getConfiguration(),
                context.getClassLoader(),
                context.isTemporary());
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
    private DynamicTableSource createChangelogTableSource(Context context, TablePath path) {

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
                path,
                toFlussClientConfig(catalogTableOptions, context.getConfiguration()),
                tableOutputType,
                partitionKeyIndexes,
                isStreamingMode,
                tableOptions.get(FlinkConnectorOptions.INTERNAL_CHANGELOG_HAS_PRIMARY_KEY),
                tableOptions.get(FlinkConnectorOptions.SCAN_READ_MODE),
                startupOptions,
                boundedOptions,
                partitionDiscoveryIntervalMs,
                splitAssignmentBatchSize,
                catalogTableOptions);
    }

    /** Creates a BinlogFlinkTableSource for $binlog virtual tables. */
    private DynamicTableSource createBinlogTableSource(Context context, TablePath path) {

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
                path,
                toFlussClientConfig(catalogTableOptions, context.getConfiguration()),
                tableOutputType,
                isPartitioned,
                isStreamingMode,
                tableOptions.get(FlinkConnectorOptions.SCAN_READ_MODE),
                startupOptions,
                boundedOptions,
                partitionDiscoveryIntervalMs,
                splitAssignmentBatchSize,
                catalogTableOptions);
    }

    /** Creates a bounded source for {@code $indexes} or {@code $index$<name>}. */
    private DynamicTableSource createIndexSource(
            Context context, TablePath path, ParsedTableName parsed) {
        Map<String, String> options = context.getCatalogTable().getOptions();
        for (String key : options.keySet()) {
            if (!key.equals(ConfigOptions.BOOTSTRAP_SERVERS.key())
                    && !key.startsWith(CLIENT_PREFIX)
                    && !(FactoryUtil.CONNECTOR.key().equals(key)
                            && FlinkCatalogFactory.IDENTIFIER.equals(options.get(key)))) {
                throw new ValidationException("Unsupported index virtual table option: " + key);
            }
        }
        String bootstrapKey = ConfigOptions.BOOTSTRAP_SERVERS.key();
        if (StringUtils.isNullOrWhitespaceOnly(options.get(bootstrapKey))) {
            throw new ValidationException("Missing or blank required option: " + bootstrapKey);
        }
        Configuration config = toFlussClientConfig(options, context.getConfiguration());
        RowType output = (RowType) context.getPhysicalRowDataType().getLogicalType();
        if (parsed.getTableType() == TableType.INDEXES) {
            return new IndexesFlinkTableSource(path, config, output);
        }
        try (Connection connection = ConnectionFactory.createConnection(config);
                Admin admin = connection.getAdmin()) {
            TableInfo owner = admin.getTableInfo(path).get();
            IndexTableInfo index =
                    IndexFlinkTableSource.resolve(connection, owner, parsed.getIndexName());
            return new IndexFlinkTableSource(config, owner, index, output);
        } catch (ValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new ValidationException(
                    "Failed to resolve index for " + path,
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    private DynamicTableSource createBucketsTableSource(Context context, TablePath path) {
        RowType tableOutputType = (RowType) context.getPhysicalRowDataType().getLogicalType();
        return new BucketsFlinkTableSource(
                path,
                toFlussClientConfig(
                        context.getCatalogTable().getOptions(), context.getConfiguration()),
                tableOutputType);
    }
}
