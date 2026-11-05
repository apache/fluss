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

import org.apache.fluss.client.initializer.OffsetsInitializer;
import org.apache.fluss.client.lookup.LookupType;
import org.apache.fluss.client.table.getter.PartitionGetter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.adapter.SupportsLookupCustomShuffleAdapter;
import org.apache.fluss.flink.adapter.SupportsLookupCustomShuffleAdapter.InputDataPartitionerAdapter;
import org.apache.fluss.flink.row.FlinkAsFlussRow;
import org.apache.fluss.flink.source.deserializer.RowDataDeserializationSchema;
import org.apache.fluss.flink.source.lookup.FlinkAsyncLookupFunction;
import org.apache.fluss.flink.source.lookup.FlinkFullCacheLookupFunction;
import org.apache.fluss.flink.source.lookup.FlinkLookupFunction;
import org.apache.fluss.flink.source.lookup.FlussLookupInputPartitioner;
import org.apache.fluss.flink.source.lookup.FullCacheLookupInputPartitioner;
import org.apache.fluss.flink.source.lookup.LookupNormalizer;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.flink.utils.FlinkUtils;
import org.apache.fluss.flink.utils.PredicateConverter;
import org.apache.fluss.flink.utils.PushdownUtils;
import org.apache.fluss.flink.utils.PushdownUtils.FieldEqual;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PartitionPredicateVisitor;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.predicate.PredicateVisitor;
import org.apache.fluss.types.RowType;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.RowLevelModificationScanContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsAggregatePushDown;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsRowLevelModificationScan;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.PartialCachingAsyncLookupProvider;
import org.apache.flink.table.connector.source.lookup.PartialCachingLookupProvider;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.AggregateExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.types.RowKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.fluss.flink.utils.LakeSourceUtils.createLakeSource;
import static org.apache.fluss.flink.utils.PredicateConverter.convertToFlussPredicate;
import static org.apache.fluss.flink.utils.PushdownUtils.ValueConversion.FLINK_INTERNAL_VALUE;
import static org.apache.fluss.flink.utils.PushdownUtils.extractFieldEquals;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Flink table source to scan Fluss data. */
public class FlinkTableSource
        implements ScanTableSource,
                SupportsProjectionPushDown,
                SupportsFilterPushDown,
                LookupTableSource,
                SupportsRowLevelModificationScan,
                SupportsLimitPushDown,
                SupportsAggregatePushDown,
                SupportsWatermarkPushDown,
                SupportsLookupCustomShuffleAdapter {

    public static final Logger LOG = LoggerFactory.getLogger(FlinkTableSource.class);

    private final TablePath tablePath;
    private final Configuration flussConfig;
    // output type before projection pushdown
    private final org.apache.flink.table.types.logical.RowType tableOutputType;
    // will be empty if no primary key
    private final int[] primaryKeyIndexes;
    // will be empty if no bucket key
    private final int[] bucketKeyIndexes;
    // will be empty if no partition key
    private final int[] partitionKeyIndexes;
    private final boolean streaming;
    private final FlinkConnectorOptionsUtils.StartupOptions startupOptions;
    private final FlinkConnectorOptionsUtils.BoundedOptions boundedOptions;

    // options for lookup source
    private final boolean lookupAsync;
    private final boolean insertIfNotExists;
    @Nullable private final LookupCache cache;
    private final LookupOptions.LookupCacheType lookupCacheType;

    private final long scanPartitionDiscoveryIntervalMs;
    private final int splitPerAssignmentBatchSize;
    private final boolean isDataLakeEnabled;
    private final LeaseContext leaseContext;

    @Nullable private final MergeEngineType mergeEngineType;

    // table-level configuration
    private final TableConfig tableConfig;

    // pre-computed available statistics columns
    private final Set<String> availableStatsColumns;

    // output type after projection pushdown
    private LogicalType producedDataType;

    // projection push down
    @Nullable private int[] projectedFields;

    @Nullable private GenericRowData singleRowFilter;

    // count(*) push down
    private boolean selectRowCount = false;

    private long limit = -1;

    @Nullable private Predicate partitionFilters;

    private final Map<String, String> tableOptions;

    @Nullable private final int[][] secondaryIndexes;

    @Nullable private LakeSource<LakeSplit> lakeSource;
    @Nullable private List<ResolvedExpression> deferredLakeFilters;
    @Nullable private Predicate logRecordBatchFilter;

    /** Watermark strategy that is pushed down by the Flink optimizer. */
    @Nullable private WatermarkStrategy<RowData> watermarkStrategy;

    /** Custom partitioner prepared for the current lookup runtime provider. */
    @Nullable private InputDataPartitionerAdapter lookupInputPartitioner;

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            long scanPartitionDiscoveryIntervalMs,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                lookupAsync,
                insertIfNotExists,
                cache,
                scanPartitionDiscoveryIntervalMs,
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext,
                null);
    }

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            long scanPartitionDiscoveryIntervalMs,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext,
            @Nullable int[][] secondaryIndexes) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                FlinkConnectorOptionsUtils.BoundedOptions.unbounded(),
                lookupAsync,
                insertIfNotExists,
                cache,
                scanPartitionDiscoveryIntervalMs,
                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext,
                secondaryIndexes);
    }

    /**
     * Creates a table source with the legacy default bounded options.
     *
     * @deprecated Use the constructor that explicitly accepts bounded options.
     */
    @Deprecated
    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                FlinkConnectorOptionsUtils.BoundedOptions.unbounded(),
                lookupAsync,
                insertIfNotExists,
                cache,
                scanPartitionDiscoveryIntervalMs,
                splitPerAssignmentBatchSize,
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext,
                null);
    }

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            FlinkConnectorOptionsUtils.BoundedOptions boundedOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                boundedOptions,
                lookupAsync,
                insertIfNotExists,
                cache,
                cache == null
                        ? LookupOptions.LookupCacheType.NONE
                        : LookupOptions.LookupCacheType.PARTIAL,
                scanPartitionDiscoveryIntervalMs,
                splitPerAssignmentBatchSize,
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext);
    }

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            FlinkConnectorOptionsUtils.BoundedOptions boundedOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext,
            @Nullable int[][] secondaryIndexes) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                boundedOptions,
                lookupAsync,
                insertIfNotExists,
                cache,
                cache == null
                        ? LookupOptions.LookupCacheType.NONE
                        : LookupOptions.LookupCacheType.PARTIAL,
                scanPartitionDiscoveryIntervalMs,
                splitPerAssignmentBatchSize,
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext,
                secondaryIndexes);
    }

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            FlinkConnectorOptionsUtils.BoundedOptions boundedOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            LookupOptions.LookupCacheType lookupCacheType,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext) {
        this(
                tablePath,
                flussConfig,
                tableConfig,
                tableOutputType,
                primaryKeyIndexes,
                bucketKeyIndexes,
                partitionKeyIndexes,
                streaming,
                startupOptions,
                boundedOptions,
                lookupAsync,
                insertIfNotExists,
                cache,
                lookupCacheType,
                scanPartitionDiscoveryIntervalMs,
                splitPerAssignmentBatchSize,
                isDataLakeEnabled,
                mergeEngineType,
                tableOptions,
                leaseContext,
                null);
    }

    public FlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            TableConfig tableConfig,
            org.apache.flink.table.types.logical.RowType tableOutputType,
            int[] primaryKeyIndexes,
            int[] bucketKeyIndexes,
            int[] partitionKeyIndexes,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            FlinkConnectorOptionsUtils.BoundedOptions boundedOptions,
            boolean lookupAsync,
            boolean insertIfNotExists,
            @Nullable LookupCache cache,
            LookupOptions.LookupCacheType lookupCacheType,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            boolean isDataLakeEnabled,
            @Nullable MergeEngineType mergeEngineType,
            Map<String, String> tableOptions,
            LeaseContext leaseContext,
            @Nullable int[][] secondaryIndexes) {
        this.tablePath = tablePath;
        this.flussConfig = flussConfig;
        this.tableOutputType = tableOutputType;
        this.producedDataType = tableOutputType;
        this.primaryKeyIndexes = primaryKeyIndexes;
        this.bucketKeyIndexes = bucketKeyIndexes;
        this.partitionKeyIndexes = partitionKeyIndexes;
        this.streaming = streaming;
        this.startupOptions = checkNotNull(startupOptions, "startupOptions must not be null");
        this.boundedOptions = checkNotNull(boundedOptions, "boundedOptions must not be null");

        this.lookupAsync = lookupAsync;
        this.insertIfNotExists = insertIfNotExists;
        this.cache = cache;
        this.lookupCacheType = checkNotNull(lookupCacheType, "lookupCacheType must not be null");

        this.scanPartitionDiscoveryIntervalMs = scanPartitionDiscoveryIntervalMs;
        this.splitPerAssignmentBatchSize = splitPerAssignmentBatchSize;
        this.isDataLakeEnabled = isDataLakeEnabled;
        this.leaseContext = leaseContext;
        this.mergeEngineType = mergeEngineType;
        this.tableOptions = tableOptions;
        this.secondaryIndexes = secondaryIndexes;
        // A FULL lookup reads Fluss snapshots and logs, without requiring a lake reader plugin.
        // Defer creating the lake source until this instance is actually used for a full scan.
        if (isDataLakeEnabled && lookupCacheType != LookupOptions.LookupCacheType.FULL) {
            this.lakeSource =
                    checkNotNull(
                            createLakeSource(tablePath, tableOptions),
                            "LakeSource must not be null if enable datalake");
        }
        this.tableConfig = checkNotNull(tableConfig, "tableConfig must not be null");

        // Pre-compute available statistics columns to avoid repeated calculation
        RowType flussRowType = FlinkConversions.toFlussRowType(tableOutputType);
        this.availableStatsColumns =
                PushdownUtils.computeAvailableStatsColumns(flussRowType, tableConfig);
    }

    private FlinkTableSource(FlinkTableSource source) {
        this.tablePath = source.tablePath;
        this.flussConfig = new Configuration(source.flussConfig);
        this.tableOutputType = source.tableOutputType;
        this.primaryKeyIndexes = source.primaryKeyIndexes.clone();
        this.bucketKeyIndexes = source.bucketKeyIndexes.clone();
        this.partitionKeyIndexes = source.partitionKeyIndexes.clone();
        this.streaming = source.streaming;
        this.startupOptions = copyStartupOptions(source.startupOptions);
        this.boundedOptions = source.boundedOptions;
        this.lookupAsync = source.lookupAsync;
        this.insertIfNotExists = source.insertIfNotExists;
        this.cache = source.cache;
        this.lookupCacheType = source.lookupCacheType;
        this.scanPartitionDiscoveryIntervalMs = source.scanPartitionDiscoveryIntervalMs;
        this.splitPerAssignmentBatchSize = source.splitPerAssignmentBatchSize;
        this.isDataLakeEnabled = source.isDataLakeEnabled;
        this.leaseContext = source.leaseContext;
        this.mergeEngineType = source.mergeEngineType;
        this.tableConfig = source.tableConfig;
        // Note: availableStatsColumns is already computed in the constructor
        this.availableStatsColumns = new HashSet<>(source.availableStatsColumns);
        this.producedDataType = source.producedDataType;
        this.projectedFields =
                source.projectedFields == null ? null : source.projectedFields.clone();
        this.singleRowFilter = copyGenericRowData(source.singleRowFilter);
        this.selectRowCount = source.selectRowCount;
        this.limit = source.limit;
        this.partitionFilters = source.partitionFilters;
        this.tableOptions = new HashMap<>(source.tableOptions);
        this.secondaryIndexes = source.secondaryIndexes;
        this.lakeSource = source.lakeSource == null ? null : source.lakeSource.copy();
        this.deferredLakeFilters =
                source.deferredLakeFilters == null
                        ? null
                        : new ArrayList<>(source.deferredLakeFilters);
        this.logRecordBatchFilter = source.logRecordBatchFilter;
        this.watermarkStrategy = source.watermarkStrategy;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        if (!streaming) {
            return ChangelogMode.insertOnly();
        } else {
            if (hasPrimaryKey()) {
                // pk table
                if (mergeEngineType == MergeEngineType.FIRST_ROW) {
                    return ChangelogMode.insertOnly();
                } else {
                    Configuration tableConf = Configuration.fromMap(tableOptions);
                    DeleteBehavior deleteBehavior =
                            tableConf.get(ConfigOptions.TABLE_DELETE_BEHAVIOR);
                    ChangelogImage changelogImage =
                            tableConf.get(ConfigOptions.TABLE_CHANGELOG_IMAGE);
                    if (changelogImage == ChangelogImage.WAL) {
                        // When using WAL mode, produce INSERT and UPDATE_AFTER (and DELETE if
                        // allowed), without UPDATE_BEFORE. Note: with default merge engine and full
                        // row updates, an optimization converts INSERT to UPDATE_AFTER.
                        if (deleteBehavior == DeleteBehavior.ALLOW) {
                            // DELETE is still produced when delete behavior is allowed
                            return ChangelogMode.newBuilder()
                                    .addContainedKind(RowKind.INSERT)
                                    .addContainedKind(RowKind.UPDATE_AFTER)
                                    .addContainedKind(RowKind.DELETE)
                                    .build();
                        } else {
                            // No DELETE when delete operations are ignored or disabled
                            return ChangelogMode.newBuilder()
                                    .addContainedKind(RowKind.INSERT)
                                    .addContainedKind(RowKind.UPDATE_AFTER)
                                    .build();
                        }
                    }

                    // Using FULL mode, produce full changelog
                    if (deleteBehavior == DeleteBehavior.ALLOW) {
                        return ChangelogMode.all();
                    } else {
                        // If delete operations are ignored or disabled, only insert and update are
                        // relevant
                        return ChangelogMode.newBuilder()
                                .addContainedKind(RowKind.INSERT)
                                .addContainedKind(RowKind.UPDATE_BEFORE)
                                .addContainedKind(RowKind.UPDATE_AFTER)
                                .build();
                    }
                }
            } else {
                // append only
                return ChangelogMode.insertOnly();
            }
        }
    }

    private boolean hasPrimaryKey() {
        return primaryKeyIndexes.length > 0;
    }

    private boolean isPartitioned() {
        return partitionKeyIndexes.length > 0;
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
        // handle single row filter scan
        if (singleRowFilter != null || limit > 0 || selectRowCount) {
            Collection<RowData> results;
            if (singleRowFilter != null) {
                results =
                        PushdownUtils.querySingleRow(
                                singleRowFilter,
                                tablePath,
                                flussConfig,
                                tableOutputType,
                                primaryKeyIndexes,
                                projectedFields);
            } else if (limit > 0) {
                results =
                        PushdownUtils.limitScan(
                                tablePath, flussConfig, tableOutputType, projectedFields, limit);
            } else {
                results =
                        Collections.singleton(
                                GenericRowData.of(
                                        PushdownUtils.countTable(tablePath, flussConfig)));
            }

            TypeInformation<RowData> resultTypeInfo =
                    scanContext.createTypeInformation(producedDataType);
            return new DataStreamScanProvider() {
                @Override
                public DataStream<RowData> produceDataStream(
                        ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
                    return execEnv.fromCollection(results, resultTypeInfo);
                }

                @Override
                public boolean isBounded() {
                    return true;
                }
            };
        }

        // handle normal scan
        RowType flussRowType = FlinkConversions.toFlussRowType(tableOutputType);
        if (projectedFields != null) {
            flussRowType = flussRowType.project(projectedFields);
        }
        OffsetsInitializer offsetsInitializer;
        boolean enableLakeSource = false;
        switch (startupOptions.startupMode) {
            case EARLIEST:
                offsetsInitializer = OffsetsInitializer.earliest();
                break;
            case LATEST:
                offsetsInitializer = OffsetsInitializer.latest();
                break;
            case FULL:
                offsetsInitializer = OffsetsInitializer.full();
                enableLakeSource = isDataLakeEnabled;
                if (enableLakeSource) {
                    initializeLakeSource();
                }
                break;
            case TIMESTAMP:
                offsetsInitializer =
                        OffsetsInitializer.timestamp(startupOptions.startupTimestampMs);
                break;
            case GROUP_OFFSETS:
                offsetsInitializer =
                        OffsetsInitializer.committed(
                                startupOptions.groupId, startupOptions.consumerOffsetReset);
                break;
            default:
                throw new IllegalArgumentException(
                        "Unsupported startup mode: " + startupOptions.startupMode);
        }

        OffsetsInitializer stoppingOffsetsInitializer = createStoppingOffsetsInitializer();

        FlinkSource<RowData> source =
                new FlinkSource<>(
                        flussConfig,
                        tablePath,
                        hasPrimaryKey(),
                        isPartitioned(),
                        flussRowType,
                        projectedFields,
                        logRecordBatchFilter,
                        offsetsInitializer,
                        stoppingOffsetsInitializer,
                        FlinkConnectorOptionsUtils.toBoundedness(streaming, boundedOptions),
                        scanPartitionDiscoveryIntervalMs,
                        splitPerAssignmentBatchSize,
                        new RowDataDeserializationSchema(),
                        FlinkConversions.toFlussRowType(
                                (org.apache.flink.table.types.logical.RowType) producedDataType),
                        streaming,
                        partitionFilters,
                        enableLakeSource ? lakeSource : null,
                        leaseContext,
                        FlinkConnectorOptionsUtils.commitOffsetsOnCheckpoint(tableOptions));

        if (!streaming) {
            // return a bounded source provide to make planner happy,
            // but this should throw exception when used to create source
            return new SourceProvider() {
                @Override
                public boolean isBounded() {
                    return true;
                }

                @Override
                public Source<RowData, ?, ?> createSource() {
                    if (hasPrimaryKey()
                            && startupOptions.startupMode
                                    != FlinkConnectorOptions.ScanStartupMode.FULL) {
                        throw new UnsupportedOperationException(
                                "Currently, Fluss batch scan on primary-key tables only supports "
                                        + "full startup mode.");
                    }
                    return source;
                }
            };
        } else {
            return new DataStreamScanProvider() {
                @Override
                public DataStream<RowData> produceDataStream(
                        ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
                    WatermarkStrategy<RowData> strategy =
                            watermarkStrategy != null
                                    ? watermarkStrategy
                                    : WatermarkStrategy.noWatermarks();
                    return execEnv.fromSource(source, strategy, "FlussSource-" + tablePath);
                }

                @Override
                public boolean isBounded() {
                    return source.getBoundedness() == Boundedness.BOUNDED;
                }
            };
        }
    }

    private void initializeLakeSource() {
        if (lakeSource != null) {
            return;
        }
        lakeSource =
                checkNotNull(
                        createLakeSource(tablePath, tableOptions),
                        "LakeSource must not be null if enable datalake");
        if (projectedFields != null) {
            lakeSource.withProject(
                    Arrays.stream(projectedFields)
                            .mapToObj(field -> new int[] {field})
                            .toArray(int[][]::new));
        }
        if (deferredLakeFilters != null) {
            // The planner kept these as remaining filters; applying them in the lake is also safe.
            pushdownLakeFilters(deferredLakeFilters, new ArrayList<>());
            deferredLakeFilters = null;
        }
    }

    /** Creates the stopping offsets initializer from the configured bounded options. */
    private OffsetsInitializer createStoppingOffsetsInitializer() {
        if (boundedOptions.getBoundedMode() != FlinkConnectorOptions.ScanBoundedMode.UNBOUNDED) {
            validateBoundedModeSupported();
        }
        return FlinkConnectorOptionsUtils.toStoppingOffsetsInitializer(streaming, boundedOptions);
    }

    private void validateBoundedModeSupported() {
        if (hasPrimaryKey()) {
            if (!streaming) {
                throw new UnsupportedOperationException(
                        String.format(
                                "'%s' is not supported for primary key tables in batch execution mode.",
                                FlinkConnectorOptions.SCAN_BOUNDED_MODE.key()));
            }
            if (startupOptions.startupMode == FlinkConnectorOptions.ScanStartupMode.FULL) {
                throw new UnsupportedOperationException(
                        String.format(
                                "'%s' is not supported for primary key tables in '%s' startup mode, "
                                        + "because the snapshot reading phase has no bounded end. "
                                        + "Use 'earliest', 'latest' or 'timestamp' startup mode to "
                                        + "read the changelog of a primary key table with a bounded end.",
                                FlinkConnectorOptions.SCAN_BOUNDED_MODE.key(),
                                FlinkConnectorOptions.ScanStartupMode.FULL));
            }
        }
        if (isDataLakeEnabled
                && startupOptions.startupMode == FlinkConnectorOptions.ScanStartupMode.FULL) {
            throw new UnsupportedOperationException(
                    String.format(
                            "'%s' is not supported for the datalake union read, i.e. '%s' startup "
                                    + "mode on a datalake-enabled table. Use 'earliest', 'latest' "
                                    + "or 'timestamp' startup mode to read only the Fluss log with "
                                    + "a bounded end.",
                            FlinkConnectorOptions.SCAN_BOUNDED_MODE.key(),
                            FlinkConnectorOptions.ScanStartupMode.FULL));
        }
    }

    @Override
    public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
        if (lookupCacheType == LookupOptions.LookupCacheType.FULL) {
            this.lookupInputPartitioner = null;
            validateFullCacheLookup(context);
        }
        LookupNormalizer lookupNormalizer =
                LookupNormalizer.validateAndCreateLookupNormalizer(
                        context.getKeys(),
                        primaryKeyIndexes,
                        bucketKeyIndexes,
                        partitionKeyIndexes,
                        tableOutputType,
                        projectedFields,
                        secondaryIndexes);
        if (lookupCacheType == LookupOptions.LookupCacheType.FULL) {
            if (lookupNormalizer.getLookupType() == LookupType.SECONDARY_INDEX_LOOKUP) {
                throw new UnsupportedOperationException(
                        "Full lookup cache supports only primary-key and prefix lookups.");
            }
            int numBuckets = getResolvedNumBuckets();
            FlussLookupInputPartitioner bucketPartitioner =
                    createLookupInputPartitioner(lookupNormalizer);
            this.lookupInputPartitioner =
                    new FullCacheLookupInputPartitioner(bucketPartitioner, numBuckets);
            return LookupFunctionProvider.of(
                    new FlinkFullCacheLookupFunction(
                            flussConfig,
                            tablePath,
                            tableOutputType,
                            lookupNormalizer,
                            projectedFields,
                            numBuckets,
                            org.apache.flink.configuration.Configuration.fromMap(tableOptions)));
        }
        this.lookupInputPartitioner = createLookupInputPartitioner(lookupNormalizer);
        if (lookupAsync) {
            AsyncLookupFunction asyncLookupFunction =
                    new FlinkAsyncLookupFunction(
                            flussConfig,
                            tablePath,
                            tableOutputType,
                            lookupNormalizer,
                            projectedFields,
                            insertIfNotExists);
            if (cache != null) {
                return PartialCachingAsyncLookupProvider.of(asyncLookupFunction, cache);
            } else {
                return AsyncLookupFunctionProvider.of(asyncLookupFunction);
            }
        } else {
            LookupFunction lookupFunction =
                    new FlinkLookupFunction(
                            flussConfig,
                            tablePath,
                            tableOutputType,
                            lookupNormalizer,
                            projectedFields,
                            insertIfNotExists);
            if (cache != null) {
                return PartialCachingLookupProvider.of(lookupFunction, cache);
            } else {
                return LookupFunctionProvider.of(lookupFunction);
            }
        }
    }

    private void validateFullCacheLookup(LookupContext context) {
        if (!streaming
                || primaryKeyIndexes.length == 0
                || bucketKeyIndexes.length == 0
                || partitionKeyIndexes.length != 0
                || tableConfig.getKvTTL().isPresent()
                || insertIfNotExists) {
            throw new UnsupportedOperationException(
                    "Bucket-sharded full lookup cache requires a streaming, non-partitioned primary key table "
                            + "with bucket keys, without row TTL or lookup.insert-if-not-exists. "
                            + "Partitioned tables are not yet supported: dynamic partition discovery, "
                            + "bootstrap and removal require additional lifecycle management.");
        }
        if (!preferCustomShuffle(context)) {
            throw new UnsupportedOperationException(
                    "Bucket-sharded full lookup cache requires custom bucket shuffle "
                            + "(preferCustomShuffle=true). Each subtask caches only its assigned buckets, "
                            + "so enable LOOKUP('table' = '<alias>', 'shuffle' = 'true') "
                            + "to route each lookup to a subtask holding its bucket.");
        }
    }

    private int getResolvedNumBuckets() {
        return checkNotNull(
                org.apache.flink.configuration.Configuration.fromMap(tableOptions)
                        .get(FlinkConnectorOptions.BUCKET_NUMBER),
                "The resolved table option '%s' must be present for bucket shuffle.",
                FlinkConnectorOptions.BUCKET_NUMBER.key());
    }

    @Nullable
    private FlussLookupInputPartitioner createLookupInputPartitioner(
            LookupNormalizer lookupNormalizer) {
        if (lookupNormalizer.getLookupType() == LookupType.SECONDARY_INDEX_LOOKUP
                || bucketKeyIndexes.length == 0) {
            return null;
        }

        // Fluss Catalog exposes the resolved bucket count through FlinkConversions.toFlinkTable.
        int numBuckets = getResolvedNumBuckets();
        org.apache.flink.table.types.logical.RowType lookupKeyType =
                FlinkUtils.projectRowType(tableOutputType, lookupNormalizer.getLookupKeyIndexes());
        List<String> fieldNames = tableOutputType.getFieldNames();
        List<String> bucketKeyNames = new ArrayList<>(bucketKeyIndexes.length);
        for (int bucketKeyIndex : bucketKeyIndexes) {
            bucketKeyNames.add(fieldNames.get(bucketKeyIndex));
        }
        DataLakeFormat lakeFormat = tableConfig.getDataLakeFormat().orElse(null);
        return new FlussLookupInputPartitioner(
                lookupNormalizer, lookupKeyType, bucketKeyNames, lakeFormat, numBuckets);
    }

    @Override
    public DynamicTableSource copy() {
        return new FlinkTableSource(this);
    }

    @Override
    public Optional<InputDataPartitionerAdapter> getPartitionerAdapter() {
        return Optional.ofNullable(lookupInputPartitioner);
    }

    @Override
    public String asSummaryString() {
        return "FlussTableSource";
    }

    @Override
    public boolean supportsNestedProjection() {
        return false;
    }

    @Override
    public void applyProjection(int[][] projectedFields, DataType producedDataType) {
        this.projectedFields = Arrays.stream(projectedFields).mapToInt(value -> value[0]).toArray();
        this.producedDataType = producedDataType.getLogicalType();
        if (lakeSource != null) {
            lakeSource.withProject(projectedFields);
        }
    }

    @Override
    public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {
        this.watermarkStrategy = watermarkStrategy;
    }

    @Override
    public Result applyFilters(List<ResolvedExpression> filters) {

        List<ResolvedExpression> acceptedFilters = new ArrayList<>();
        List<ResolvedExpression> remainingFilters = new ArrayList<>();

        // primary pushdown
        // (1) batch execution mode,
        // (2) default (full) startup mode,
        // (3) the table is a pk table,
        // (4) all filters are pk field equal expression
        if (!streaming
                && startupOptions.startupMode == FlinkConnectorOptions.ScanStartupMode.FULL
                && hasPrimaryKey()
                && filters.size() == primaryKeyIndexes.length) {

            Map<Integer, LogicalType> primaryKeyTypes = getPrimaryKeyTypes();
            List<FieldEqual> fieldEquals =
                    extractFieldEquals(
                            filters,
                            primaryKeyTypes,
                            acceptedFilters,
                            remainingFilters,
                            FLINK_INTERNAL_VALUE);
            int[] keyRowProjection = getKeyRowProjection();
            HashSet<Integer> visitedPkFields = new HashSet<>();
            GenericRowData lookupRow = new GenericRowData(primaryKeyIndexes.length);
            for (FieldEqual fieldEqual : fieldEquals) {
                lookupRow.setField(keyRowProjection[fieldEqual.fieldIndex], fieldEqual.equalValue);
                visitedPkFields.add(fieldEqual.fieldIndex);
            }

            // if not all primary key fields are in condition, fall through to
            // try partition filter pushdown for partitioned PK tables
            if (visitedPkFields.equals(primaryKeyTypes.keySet())
                    && lookupCoversAllData(lookupRow)) {
                singleRowFilter = lookupRow;
                // FLINK-38635: return all filters as remaining for scan vs lookup safety net
                return Result.of(acceptedFilters, filters);
            }
        }

        if (isPartitioned()) {
            // apply partition filter pushdown
            List<Predicate> converted = new ArrayList<>();

            RowType partitionRowType =
                    FlinkConversions.toFlussRowType(tableOutputType).project(partitionKeyIndexes);
            PredicateVisitor<Boolean> checksOnlyPartitionKeys =
                    new PartitionPredicateVisitor(partitionRowType.getFieldNames());

            for (ResolvedExpression filter : filters) {

                Optional<Predicate> predicateOptional =
                        convertToFlussPredicate(partitionRowType, filter);

                if (predicateOptional.isPresent()) {
                    Predicate p = predicateOptional.get();
                    // partition pushdown can only guarantee to filter out partitions matches the
                    // predicate, but can't guarantee to filter out all data matches to
                    // non-partition filter in the partition
                    if (!p.visit(checksOnlyPartitionKeys)) {
                        remainingFilters.add(filter);
                    } else {
                        acceptedFilters.add(filter);
                    }
                    converted.add(p);
                } else {
                    remainingFilters.add(filter);
                }
            }
            partitionFilters = converted.isEmpty() ? null : PredicateBuilder.and(converted);
        }

        if (acceptedFilters.isEmpty() && remainingFilters.isEmpty()) {
            remainingFilters.addAll(filters);
        }

        if (!hasPrimaryKey()) {
            Result recordBatchResult = pushdownRecordBatchFilter(remainingFilters);
            acceptedFilters.addAll(recordBatchResult.getAcceptedFilters());
        }

        if (lakeSource != null) {
            // Lake pushdown only contributes extra accepted filters; see
            // pushdownLakeFilters(...) for why remainingFilters must stay unchanged.
            pushdownLakeFilters(filters, acceptedFilters);
        } else if (isDataLakeEnabled) {
            // Projection and filters may be pushed before the planner chooses lookup versus scan.
            deferredLakeFilters = new ArrayList<>(filters);
        }

        // FLINK-38635 We cannot determine whether this source will ultimately be used as a
        // scan source or a lookup source. If used as a lookup source, the accepted filters
        // (partition filters, record batch filters) are not enforced in the lookup path.
        // Always return all original filters as remaining so Flink applies them as a safety net.
        return Result.of(acceptedFilters, filters);
    }

    private Result pushdownRecordBatchFilter(List<ResolvedExpression> filters) {
        // Use pre-computed available statistics columns
        LOG.trace("Statistics available columns: {}", availableStatsColumns);

        // Convert to fluss row type for predicate operations
        RowType flussRowType = FlinkConversions.toFlussRowType(tableOutputType);

        List<Predicate> pushdownPredicates = new ArrayList<>();
        List<ResolvedExpression> acceptedFilters = new ArrayList<>();
        List<ResolvedExpression> remainingFilters = new ArrayList<>();

        for (ResolvedExpression filter : filters) {
            Optional<Predicate> predicateOpt =
                    PredicateConverter.convertToFlussPredicate(tableOutputType, filter);

            if (predicateOpt.isPresent()) {
                Predicate predicate = predicateOpt.get();
                LOG.trace("Converted filter to predicate: {}", predicate);
                // Check if predicate can benefit from statistics
                if (PushdownUtils.canPredicateUseStatistics(
                        predicate, flussRowType, availableStatsColumns)) {
                    pushdownPredicates.add(predicate);
                    acceptedFilters.add(filter);
                }
            }
            // All filters are kept as remaining so that Flink can still verify the results
            // after server-side filtering (safety net).
            remainingFilters.add(filter);
        }

        if (!pushdownPredicates.isEmpty()) {
            Predicate merged =
                    pushdownPredicates.size() == 1
                            ? pushdownPredicates.get(0)
                            : PredicateBuilder.and(pushdownPredicates);
            LOG.info("Accept merged predicate for record batch filter: {}", merged);
            this.logRecordBatchFilter = merged;
        } else {
            this.logRecordBatchFilter = null;
        }
        return Result.of(acceptedFilters, remainingFilters);
    }

    private void pushdownLakeFilters(
            List<ResolvedExpression> filters, List<ResolvedExpression> acceptedFilters) {
        List<Predicate> lakePredicates = new ArrayList<>();
        List<ResolvedExpression> convertedFilters = new ArrayList<>();
        for (ResolvedExpression filter : filters) {
            Optional<Predicate> predicateOptional =
                    convertToFlussPredicate(tableOutputType, filter);
            if (predicateOptional.isPresent()) {
                lakePredicates.add(predicateOptional.get());
                convertedFilters.add(filter);
            }
        }

        if (lakePredicates.isEmpty()) {
            checkNotNull(lakeSource).withFilters(Collections.emptyList());
            return;
        }

        LakeSource.FilterPushDownResult filterPushDownResult =
                checkNotNull(lakeSource).withFilters(lakePredicates);
        Set<Predicate> acceptedLakePredicates =
                Collections.newSetFromMap(new IdentityHashMap<Predicate, Boolean>());
        acceptedLakePredicates.addAll(filterPushDownResult.acceptedPredicates());
        for (int i = 0; i < lakePredicates.size(); i++) {
            if (acceptedLakePredicates.contains(lakePredicates.get(i))
                    && !acceptedFilters.contains(convertedFilters.get(i))) {
                acceptedFilters.add(convertedFilters.get(i));
            }
        }
    }

    @Override
    public RowLevelModificationScanContext applyRowLevelModificationScan(
            RowLevelModificationType rowLevelModificationType,
            @Nullable RowLevelModificationScanContext rowLevelModificationScanContext) {
        return null;
    }

    @Override
    public void applyLimit(long limit) {
        this.limit = limit;
    }

    @Override
    public boolean applyAggregates(
            List<int[]> groupingSets,
            List<AggregateExpression> aggregateExpressions,
            DataType dataType) {
        // Only supports global count when an exact row count is available.
        if (streaming
                || aggregateExpressions.size() != 1
                || groupingSets.size() > 1
                || (groupingSets.size() == 1 && groupingSets.get(0).length > 0)
                // The count pushdown feature is not supported when the data lake is enabled.
                // Otherwise, it'll cause miss count data in lake. But In the future, we can push
                // down count into lake.
                || isDataLakeEnabled
                || (hasPrimaryKey() && tableConfig.getKvTTL().isPresent())) {
            return false;
        }

        AggregateExpression aggExpr = aggregateExpressions.get(0);
        String functionName = aggExpr.getFunctionDefinition().getClass().getCanonicalName();

        // Verify that the aggregate function is COUNT(*) or COUNT(1)
        // CountAggFunction: COUNT(*) or COUNT(column)
        // Count1AggFunction: COUNT(1) with constant argument
        boolean isCountAgg =
                "org.apache.flink.table.planner.functions.aggfunctions.CountAggFunction"
                        .equals(functionName);
        boolean isCount1Agg =
                "org.apache.flink.table.planner.functions.aggfunctions.Count1AggFunction"
                        .equals(functionName);
        if (!isCountAgg && !isCount1Agg) {
            return false;
        }

        // For COUNT(column), reject if column is nullable (cannot handle NULL filtering)
        if (isCountAgg) {
            List<org.apache.flink.table.expressions.Expression> args = aggExpr.getChildren();
            if (!args.isEmpty() && args.get(0) instanceof ResolvedExpression) {
                ResolvedExpression arg = (ResolvedExpression) args.get(0);
                if (arg.getOutputDataType().getLogicalType().isNullable()) {
                    return false;
                }
            }
        }

        selectRowCount = true;
        this.producedDataType = dataType.getLogicalType();
        return true;
    }

    private Map<Integer, LogicalType> getPrimaryKeyTypes() {
        Map<Integer, LogicalType> pkTypes = new HashMap<>();
        for (int index : primaryKeyIndexes) {
            pkTypes.put(index, tableOutputType.getTypeAt(index));
        }
        return pkTypes;
    }

    private static FlinkConnectorOptionsUtils.StartupOptions copyStartupOptions(
            FlinkConnectorOptionsUtils.StartupOptions startupOptions) {
        FlinkConnectorOptionsUtils.StartupOptions copy =
                new FlinkConnectorOptionsUtils.StartupOptions();
        copy.startupMode = startupOptions.startupMode;
        copy.startupTimestampMs = startupOptions.startupTimestampMs;
        copy.groupId = startupOptions.groupId;
        copy.consumerOffsetReset = startupOptions.consumerOffsetReset;
        return copy;
    }

    @Nullable
    private static GenericRowData copyGenericRowData(@Nullable GenericRowData rowData) {
        if (rowData == null) {
            return null;
        }

        GenericRowData copy = new GenericRowData(rowData.getRowKind(), rowData.getArity());
        for (int i = 0; i < rowData.getArity(); i++) {
            Object field = rowData.getField(i);
            copy.setField(i, field instanceof byte[] ? ((byte[]) field).clone() : field);
        }
        return copy;
    }

    // projection from pk_field_index to index_in_pk
    private int[] getKeyRowProjection() {
        int[] projection = new int[tableOutputType.getFieldCount()];
        for (int i = 0; i < primaryKeyIndexes.length; i++) {
            projection[primaryKeyIndexes[i]] = i;
        }
        return projection;
    }

    private boolean lookupCoversAllData(GenericRowData lookupRow) {
        if (!isDataLakeEnabled || !isPartitioned()) {
            return true;
        }
        // TODO: drop this gate once FIP-28 lets the lookup path read expired partitions from the
        // lake; then always push the single-row lookup down instead of falling back to a scan.
        // Partition keys are a subset of the primary key, so the partition resolves from lookupRow.
        RowType flussRowType = FlinkConversions.toFlussRowType(tableOutputType);
        PartitionGetter partitionGetter =
                new PartitionGetter(
                        flussRowType.project(primaryKeyIndexes),
                        flussRowType.project(partitionKeyIndexes).getFieldNames());
        PartitionSpec partitionSpec =
                partitionGetter
                        .getResolvedPartitionSpec(new FlinkAsFlussRow(lookupRow))
                        .toPartitionSpec();
        return PushdownUtils.partitionExists(tablePath, flussConfig, partitionSpec);
    }

    @VisibleForTesting
    @Nullable
    public LookupCache getCache() {
        return cache;
    }

    @VisibleForTesting
    public int[] getPrimaryKeyIndexes() {
        return primaryKeyIndexes;
    }

    @VisibleForTesting
    public int[] getBucketKeyIndexes() {
        return bucketKeyIndexes;
    }

    @VisibleForTesting
    public int[] getPartitionKeyIndexes() {
        return partitionKeyIndexes;
    }

    @VisibleForTesting
    @Nullable
    public Predicate getLogRecordBatchFilter() {
        return logRecordBatchFilter;
    }

    @VisibleForTesting
    @Nullable
    public GenericRowData getSingleRowFilter() {
        return singleRowFilter;
    }

    @VisibleForTesting
    @Nullable
    public Predicate getPartitionFilters() {
        return partitionFilters;
    }
}
