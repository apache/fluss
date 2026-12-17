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
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.FlinkConnectorOptions;
import org.apache.fluss.flink.source.deserializer.BinlogDeserializationSchema;
import org.apache.fluss.flink.source.reader.LeaseContext;
import org.apache.fluss.flink.utils.FlinkConnectorOptionsUtils;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.RowType;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.types.DataType;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.flink.FlinkConnectorOptions.SCAN_FILTER_UNCHANGED_ROW_ENABLED;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A Flink table source for the $binlog virtual table. */
public class BinlogFlinkTableSource
        implements ScanTableSource, SupportsProjectionPushDown, SupportsFilterPushDown {

    private final TablePath tablePath;
    private final Configuration flussConfig;
    // The binlog output type (includes metadata + nested before/after ROW columns)
    private final org.apache.flink.table.types.logical.RowType binlogOutputType;
    // The data columns type extracted from the 'before' nested ROW
    private final org.apache.flink.table.types.logical.RowType dataColumnsType;
    private final boolean isPartitioned;
    private final boolean streaming;
    private final FlinkConnectorOptions.ScanReadMode scanReadMode;
    private final FlinkConnectorOptionsUtils.StartupOptions startupOptions;
    private final FlinkConnectorOptionsUtils.BoundedOptions boundedOptions;
    private final long scanPartitionDiscoveryIntervalMs;
    private final int splitPerAssignmentBatchSize;
    private final Map<String, String> tableOptions;

    // Projection pushdown.
    private org.apache.flink.table.types.logical.RowType producedDataType;

    public BinlogFlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            org.apache.flink.table.types.logical.RowType binlogOutputType,
            boolean isPartitioned,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            long scanPartitionDiscoveryIntervalMs,
            Map<String, String> tableOptions) {
        this(
                tablePath,
                flussConfig,
                binlogOutputType,
                isPartitioned,
                streaming,
                startupOptions,
                scanPartitionDiscoveryIntervalMs,
                FlinkConnectorOptions.SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE.defaultValue(),
                tableOptions);
    }

    public BinlogFlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            org.apache.flink.table.types.logical.RowType binlogOutputType,
            boolean isPartitioned,
            boolean streaming,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            Map<String, String> tableOptions) {
        this(
                tablePath,
                flussConfig,
                binlogOutputType,
                isPartitioned,
                streaming,
                FlinkConnectorOptions.ScanReadMode.AUTO,
                startupOptions,
                FlinkConnectorOptionsUtils.BoundedOptions.unbounded(),
                scanPartitionDiscoveryIntervalMs,
                splitPerAssignmentBatchSize,
                tableOptions);
    }

    public BinlogFlinkTableSource(
            TablePath tablePath,
            Configuration flussConfig,
            org.apache.flink.table.types.logical.RowType binlogOutputType,
            boolean isPartitioned,
            boolean streaming,
            FlinkConnectorOptions.ScanReadMode scanReadMode,
            FlinkConnectorOptionsUtils.StartupOptions startupOptions,
            FlinkConnectorOptionsUtils.BoundedOptions boundedOptions,
            long scanPartitionDiscoveryIntervalMs,
            int splitPerAssignmentBatchSize,
            Map<String, String> tableOptions) {
        this.tablePath = tablePath;
        this.flussConfig = flussConfig;
        this.binlogOutputType = binlogOutputType;
        this.isPartitioned = isPartitioned;
        this.streaming = streaming;
        this.scanReadMode = checkNotNull(scanReadMode, "scanReadMode must not be null");
        this.startupOptions = startupOptions;
        this.boundedOptions = boundedOptions;
        this.scanPartitionDiscoveryIntervalMs = scanPartitionDiscoveryIntervalMs;
        this.splitPerAssignmentBatchSize = splitPerAssignmentBatchSize;
        this.tableOptions = tableOptions;

        // Extract data columns from the 'before' nested ROW type (index 3)
        // The binlog schema is: [_change_type, _log_offset, _commit_timestamp, before, after]
        this.dataColumnsType =
                (org.apache.flink.table.types.logical.RowType) binlogOutputType.getTypeAt(3);
        this.producedDataType = binlogOutputType;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
        // Create the Fluss row type for the data columns (the original table columns). The data
        // scan always stays full because the projected before/after columns are whole nested ROWs.
        RowType flussRowType = FlinkConversions.toFlussRowType(dataColumnsType);

        // Determine the offsets initializer based on startup mode
        OffsetsInitializer offsetsInitializer;
        switch (startupOptions.startupMode) {
            case EARLIEST:
            case FULL:
                // For binlog, read all log records from the beginning
                offsetsInitializer = OffsetsInitializer.earliest();
                break;
            case LATEST:
                offsetsInitializer = OffsetsInitializer.latest();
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

        // Create the source with the binlog deserialization schema
        OffsetsInitializer stoppingOffsetsInitializer =
                FlinkConnectorOptionsUtils.toStoppingOffsetsInitializer(streaming, boundedOptions);
        Configuration sourceConf = new Configuration(flussConfig);
        // Preserve change history even when projected values are unchanged.
        sourceConf.setBoolean(SCAN_FILTER_UNCHANGED_ROW_ENABLED.key(), false);
        FlinkSource<RowData> source =
                new FlinkSource<>(
                        sourceConf,
                        tablePath,
                        FlinkConnectorOptionsUtils.resolveVirtualLogScanReadMode(
                                scanReadMode, streaming, tablePath),
                        false,
                        isPartitioned,
                        flussRowType,
                        null,
                        null,
                        null,
                        offsetsInitializer,
                        stoppingOffsetsInitializer,
                        FlinkConnectorOptionsUtils.toBoundedness(streaming, boundedOptions),
                        scanPartitionDiscoveryIntervalMs,
                        splitPerAssignmentBatchSize,
                        new BinlogDeserializationSchema(),
                        FlinkConversions.toFlussRowType(producedDataType),
                        streaming,
                        // $binlog data/partition columns are nested inside before/after ROWs, so no
                        // top-level partition filter is pushable; always scan without one.
                        null,
                        null,
                        LeaseContext.DEFAULT,
                        FlinkConnectorOptionsUtils.commitOffsetsOnCheckpoint(tableOptions));

        return SourceProvider.of(source);
    }

    @Override
    public DynamicTableSource copy() {
        BinlogFlinkTableSource copy =
                new BinlogFlinkTableSource(
                        tablePath,
                        flussConfig,
                        binlogOutputType,
                        isPartitioned,
                        streaming,
                        scanReadMode,
                        startupOptions,
                        boundedOptions,
                        scanPartitionDiscoveryIntervalMs,
                        splitPerAssignmentBatchSize,
                        tableOptions);
        copy.producedDataType = producedDataType;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "FlussBinlogTableSource";
    }

    @Override
    public boolean supportsNestedProjection() {
        return false;
    }

    @Override
    public void applyProjection(int[][] projectedFields, DataType producedDataType) {
        this.producedDataType =
                (org.apache.flink.table.types.logical.RowType) producedDataType.getLogicalType();
    }

    @Override
    public Result applyFilters(List<ResolvedExpression> filters) {
        // The $binlog data and partition columns are nested inside the before/after ROW columns,
        // and the leading columns are non-pushable metadata (_change_type, _log_offset,
        // _commit_timestamp). No top-level filter is convertible to a Fluss predicate, so nothing
        // is pushed down; all filters are returned to Flink. Implemented for interface parity with
        // the normal table.
        return Result.of(Collections.emptyList(), filters);
    }

    @VisibleForTesting
    org.apache.flink.table.types.logical.RowType getProducedDataType() {
        return producedDataType;
    }
}
