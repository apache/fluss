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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.KvSnapshotMetadata;
import org.apache.fluss.client.table.BucketCalculator;
import org.apache.fluss.client.table.ReadDirection;
import org.apache.fluss.client.table.getter.PartitionGetter;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.batch.CompositeBatchScanner;
import org.apache.fluss.client.table.scanner.batch.KvBatchScanner;
import org.apache.fluss.client.table.scanner.batch.KvSnapshotBatchScanner;
import org.apache.fluss.client.table.scanner.batch.LimitBatchScanner;
import org.apache.fluss.client.table.scanner.batch.OrderedBatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.TypedLogScanner;
import org.apache.fluss.client.table.scanner.log.TypedLogScannerImpl;
import org.apache.fluss.client.utils.IndexKeyRange;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.OrderedKeyEncoder;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.InternalRowUtils;
import org.apache.fluss.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** API for configuring and creating {@link LogScanner} and {@link BatchScanner}. */
public class TableScan implements Scan {

    private final FlussConnection conn;
    private final TableInfo tableInfo;
    private final SchemaGetter schemaGetter;

    /** The projected fields to do projection. No projection if is null. */
    @Nullable private final int[] projectedColumns;

    /** The limited row number to read. No limit if is null. */
    @Nullable private final Integer limit;

    /** The record batch filter to apply. No filter if is null. */
    @Nullable private final Predicate recordBatchFilter;

    @Nullable private final VariantFieldProjection variantProjection;
    @Nullable private final List<String> equalityColumns;
    @Nullable private final InternalRow equalityKey;
    @Nullable private final String rangeColumn;
    @Nullable private final IndexKeyRange rangeBounds;
    @Nullable private final ReadDirection direction;

    public TableScan(FlussConnection conn, TableInfo tableInfo, SchemaGetter schemaGetter) {
        this(conn, tableInfo, schemaGetter, null, null, null, null, null, null, null, null, null);
    }

    private TableScan(
            FlussConnection conn,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            @Nullable int[] projectedColumns,
            @Nullable Integer limit,
            @Nullable Predicate recordBatchFilter,
            @Nullable VariantFieldProjection variantProjection,
            @Nullable List<String> equalityColumns,
            @Nullable InternalRow equalityKey,
            @Nullable String rangeColumn,
            @Nullable IndexKeyRange rangeBounds,
            @Nullable ReadDirection direction) {
        this.conn = conn;
        this.tableInfo = tableInfo;
        this.projectedColumns = projectedColumns == null ? null : projectedColumns.clone();
        this.limit = limit;
        this.schemaGetter = schemaGetter;
        this.recordBatchFilter = recordBatchFilter;
        this.variantProjection = variantProjection;
        this.equalityColumns =
                equalityColumns == null
                        ? null
                        : Collections.unmodifiableList(new ArrayList<>(equalityColumns));
        this.equalityKey = equalityKey;
        this.rangeColumn = rangeColumn;
        this.rangeBounds = rangeBounds;
        this.direction = direction;
    }

    @Override
    public Scan direction(ReadDirection direction) {
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                limit,
                recordBatchFilter,
                variantProjection,
                equalityColumns,
                equalityKey,
                rangeColumn,
                rangeBounds,
                checkNotNull(direction, "direction"));
    }

    private void validateReadConfiguration() {
        checkArgument(
                direction == null || tableInfo.getTableConfig().isOrderedKeyEnabled(),
                "Read direction requires table.kv.ordered-key.enabled=true.");
        checkArgument(
                !tableInfo.getTableConfig().isOrderedKeyEnabled() || limit == null || limit >= 0,
                "Ordered scan limit must be nonnegative.");
    }

    @Nullable
    private ReadDirection effectiveDirection() {
        return tableInfo.getTableConfig().isOrderedKeyEnabled()
                ? (direction == null ? ReadDirection.FORWARD : direction)
                : null;
    }

    @Override
    public Scan project(@Nullable int[] projectedColumns) {
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                limit,
                recordBatchFilter,
                null,
                equalityColumns,
                equalityKey,
                rangeColumn,
                rangeBounds,
                direction);
    }

    @Override
    public Scan project(List<String> projectedColumnNames) {
        VariantFieldProjection variant =
                VariantFieldProjection.parse(projectedColumnNames, tableInfo.getRowType());
        if (variant != null) {
            return new TableScan(
                    conn,
                    tableInfo,
                    schemaGetter,
                    variant.getColumns(),
                    limit,
                    recordBatchFilter,
                    variant,
                    equalityColumns,
                    equalityKey,
                    rangeColumn,
                    rangeBounds,
                    direction);
        }
        int[] columnIndexes = new int[projectedColumnNames.size()];
        RowType rowType = tableInfo.getRowType();
        for (int i = 0; i < projectedColumnNames.size(); i++) {
            int index = rowType.getFieldIndex(projectedColumnNames.get(i));
            if (index < 0) {
                throw new IllegalArgumentException(
                        String.format(
                                "Field '%s' not found in table schema. Available fields: %s, Table: %s",
                                projectedColumnNames.get(i),
                                rowType.getFieldNames(),
                                tableInfo.getTablePath()));
            }
            columnIndexes[i] = index;
        }
        return project(columnIndexes);
    }

    @Override
    public Scan projectFields(ScanProjection... projections) {
        VariantFieldProjection variant =
                VariantFieldProjection.of(Arrays.asList(projections), tableInfo.getRowType());
        if (variant == null) {
            return project(
                    Arrays.stream(projections)
                            .mapToInt(
                                    selection ->
                                            tableInfo
                                                    .getRowType()
                                                    .getFieldIndex(selection.getColumnName()))
                            .toArray());
        }
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                variant.getColumns(),
                limit,
                recordBatchFilter,
                variant,
                equalityColumns,
                equalityKey,
                rangeColumn,
                rangeBounds,
                direction);
    }

    @Override
    public Scan limit(int rowNumber) {
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                rowNumber,
                recordBatchFilter,
                variantProjection,
                equalityColumns,
                equalityKey,
                rangeColumn,
                rangeBounds,
                direction);
    }

    @Override
    public Scan filter(@Nullable Predicate predicate) {
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                limit,
                predicate,
                variantProjection,
                equalityColumns,
                equalityKey,
                rangeColumn,
                rangeBounds,
                direction);
    }

    @Override
    public Scan equalTo(List<String> columnNames, InternalRow values) {
        checkNotNull(columnNames, "columnNames");
        checkNotNull(values, "values");
        checkArgument(!columnNames.isEmpty(), "Equality columns must not be empty.");
        checkArgument(
                new HashSet<>(columnNames).size() == columnNames.size(),
                "Duplicate equality fields.");
        checkArgument(
                values.getFieldCount() == columnNames.size(),
                "Equality key arity does not match the equality columns.");
        RowType equalityType = tableInfo.getRowType().project(columnNames);
        for (int i = 0; i < values.getFieldCount(); i++) {
            checkArgument(!values.isNullAt(i), "Null equality keys are not supported.");
        }
        InternalRow copiedValues = InternalRowUtils.copyRow(values, equalityType);
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                limit,
                recordBatchFilter,
                variantProjection,
                columnNames,
                copiedValues,
                rangeColumn,
                rangeBounds,
                direction);
    }

    @Override
    public Scan range(String columnName, Range<? extends InternalRow> bounds) {
        checkNotNull(columnName, "columnName");
        checkNotNull(bounds, "bounds");
        RowType endpointType =
                tableInfo.getRowType().project(Collections.singletonList(columnName));
        IndexKeyRange copiedBounds = IndexKeyRange.encode(new byte[0], endpointType, bounds);
        return new TableScan(
                conn,
                tableInfo,
                schemaGetter,
                projectedColumns,
                limit,
                recordBatchFilter,
                variantProjection,
                equalityColumns,
                equalityKey,
                columnName,
                copiedBounds,
                direction);
    }

    private BatchScanner createRangeScanner(@Nullable TableBucket scope) {
        validateReadConfiguration();
        if (scope != null) {
            validateBucketScope(scope);
        }
        checkArgument(
                rangeBounds != null && equalityColumns != null && equalityKey != null,
                "Configure equalTo and range before creating a range scanner.");
        checkArgument(tableInfo.hasPrimaryKey(), "Range scans require a primary key table.");
        checkArgument(
                tableInfo.getTableConfig().isOrderedKeyEnabled(),
                "Range scans require table.kv.ordered-key.enabled=true.");
        checkArgument(recordBatchFilter == null, "Range scans cannot be combined with filter.");
        checkArgument(!equalityColumns.contains(rangeColumn), "Duplicate condition fields.");
        RowType equalityType = tableInfo.getRowType().project(equalityColumns);
        checkArgument(
                equalityColumns.containsAll(tableInfo.getPartitionKeys()),
                "Range scans require all partition fields.");
        List<String> prefixColumns = new ArrayList<>(equalityColumns);
        prefixColumns.removeAll(tableInfo.getPartitionKeys());
        List<String> primary = tableInfo.getPhysicalPrimaryKeys();
        int count = prefixColumns.size();
        checkArgument(
                count < primary.size()
                        && new HashSet<>(primary.subList(0, count))
                                .equals(new HashSet<>(prefixColumns))
                        && primary.get(count).equals(rangeColumn),
                "Equality fields must form a primary-key prefix followed by the range field.");
        checkArgument(
                prefixColumns.containsAll(tableInfo.getBucketKeys()),
                "Equality fields must contain all bucket keys.");
        prefixColumns = primary.subList(0, count);
        byte[] prefix =
                OrderedKeyEncoder.createKeyEncoder(equalityType, prefixColumns)
                        .encodeKey(equalityKey);
        IndexKeyRange range = rangeBounds.withPrefix(prefix);
        byte[] start = range.getStartKey();
        byte[] end = range.getEndKey();
        Long partitionId = null;
        int bucketCount = tableInfo.getNumBuckets();
        if (tableInfo.isPartitioned()) {
            String name =
                    new PartitionGetter(equalityType, tableInfo.getPartitionKeys())
                            .getPartition(equalityKey);
            PhysicalTablePath path = PhysicalTablePath.of(tableInfo.getTablePath(), name);
            try {
                conn.getMetadataUpdater().checkAndUpdatePartitionMetadata(path);
                Cluster cluster = conn.getMetadataUpdater().getCluster();
                partitionId = cluster.getPartitionIdOrElseThrow(path);
                bucketCount = cluster.getBucketCountOrFallback(tableInfo, partitionId);
            } catch (PartitionNotExistException e) {
                return emptyScanner();
            }
        }
        byte[] bucketKey =
                KeyEncoder.ofBucketKeyEncoder(
                                equalityType,
                                tableInfo.getBucketKeys(),
                                tableInfo.getTableConfig().getDataLakeFormat().orElse(null))
                        .encodeKey(equalityKey);
        int bucket =
                BucketCalculator.bucketingFunctionFor(tableInfo).bucketing(bucketKey, bucketCount);
        TableBucket routedBucket = new TableBucket(tableInfo.getTableId(), partitionId, bucket);
        if (scope != null) {
            if (!Objects.equals(scope.getPartitionId(), partitionId)) {
                return emptyScanner();
            }
            checkArgument(
                    scope.getBucket() < bucketCount,
                    "Bucket ID %s is outside the bucket count %s.",
                    scope.getBucket(),
                    bucketCount);
            if (!scope.equals(routedBucket)) {
                return emptyScanner();
            }
        }
        if (range.isEmpty() || (limit != null && limit == 0)) {
            return emptyScanner();
        }
        return new KvBatchScanner(
                tableInfo,
                routedBucket,
                schemaGetter,
                conn.getMetadataUpdater(),
                kvBatchSizeBytes(),
                projectedColumns,
                start,
                end,
                limit,
                bucketCount,
                effectiveDirection());
    }

    private static BatchScanner emptyScanner() {
        return new BatchScanner() {
            @Override
            public CloseableIterator<InternalRow> pollBatch(Duration timeout) {
                return null;
            }

            @Override
            public void close() {}
        };
    }

    private boolean hasRangeConditions() {
        return equalityColumns != null || rangeBounds != null;
    }

    private void rejectRangeConditions(String scannerName) {
        if (hasRangeConditions() || direction != null) {
            throw new UnsupportedOperationException(
                    scannerName + " does not support index range conditions or read direction.");
        }
    }

    @Override
    public LogScanner createLogScanner() {
        return createLogScanner(ReadMode.HIGH_WATERMARK);
    }

    @Override
    public LogScanner createLogScanner(ReadMode readMode) {
        rejectRangeConditions("LogScanner");
        if (limit != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "LogScanner doesn't support limit pushdown. Table: %s, requested limit: %d",
                            tableInfo.getTablePath(), limit));
        }

        if (recordBatchFilter != null
                && tableInfo.getTableConfig().getLogFormat() != LogFormat.ARROW) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Filter pushdown is only supported for ARROW log format. "
                                    + "Table: %s, current log format: %s",
                            tableInfo.getTablePath(), tableInfo.getTableConfig().getLogFormat()));
        }

        return new LogScannerImpl(
                conn.getConfiguration(),
                tableInfo,
                conn.getMetadataUpdater(),
                conn.getClientMetricGroup(),
                conn.getOrCreateRemoteFileDownloader(),
                projectedColumns,
                schemaGetter,
                recordBatchFilter,
                variantProjection,
                checkNotNull(readMode));
    }

    @Override
    public <T> TypedLogScanner<T> createTypedLogScanner(Class<T> pojoClass) {
        checkNoVariantProjection();
        LogScanner base = createLogScanner();
        return new TypedLogScannerImpl<>(base, pojoClass, tableInfo, projectedColumns);
    }

    @Override
    public BatchScanner createBatchScanner(TableBucket tableBucket) {
        checkNoVariantProjection();
        checkNotNull(tableBucket, "tableBucket");
        validateReadConfiguration();
        if (hasRangeConditions()) {
            return createRangeScanner(tableBucket);
        }
        if (recordBatchFilter != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "BatchScanner doesn't support filter pushdown. Table: %s, bucket: %s",
                            tableInfo.getTablePath(), tableBucket));
        }
        if (effectiveDirection() != null) {
            validateBucketScope(tableBucket);
            if (limit != null && limit == 0) {
                return emptyScanner();
            }
            return createOrderedBucketScanner(tableBucket, projectedColumns, limit);
        }
        if (tableInfo.hasPrimaryKey() && limit == null) {
            return new KvBatchScanner(
                    tableInfo,
                    tableBucket,
                    schemaGetter,
                    conn.getMetadataUpdater(),
                    kvBatchSizeBytes(),
                    projectedColumns);
        }
        if (limit == null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "BatchScanner over a Log Table requires limit to be set. Table: %s, bucket: %s",
                            tableInfo.getTablePath(), tableBucket));
        }
        return new LimitBatchScanner(
                conn.getConfiguration(),
                tableInfo,
                tableBucket,
                schemaGetter,
                conn.getMetadataUpdater(),
                projectedColumns,
                limit);
    }

    private void checkNoVariantProjection() {
        if (variantProjection != null) {
            throw new UnsupportedOperationException(
                    "Variant field projection is only supported by row-based Java log scans.");
        }
    }

    private void validateBucketScope(TableBucket bucket) {
        checkArgument(
                bucket.getTableId() == tableInfo.getTableId(),
                "The bucket must belong to table %s.",
                tableInfo.getTablePath());
        checkArgument(
                tableInfo.isPartitioned() == (bucket.getPartitionId() != null),
                "The bucket partition does not match the table's partitioning.");
        checkArgument(bucket.getBucket() >= 0, "Bucket ID must be nonnegative.");
    }

    private KvBatchScanner createOrderedBucketScanner(
            TableBucket bucket, @Nullable int[] projection, @Nullable Integer rowLimit) {
        return new KvBatchScanner(
                tableInfo,
                bucket,
                schemaGetter,
                conn.getMetadataUpdater(),
                kvBatchSizeBytes(),
                projection,
                null,
                null,
                rowLimit,
                null,
                effectiveDirection());
    }

    private int kvBatchSizeBytes() {
        return (int)
                conn.getConfiguration()
                        .get(ConfigOptions.CLIENT_SCANNER_KV_FETCH_MAX_BYTES)
                        .getBytes();
    }

    @Override
    public BatchScanner createBatchScanner(TableBucket tableBucket, long snapshotId) {
        checkNoVariantProjection();
        rejectRangeConditions("SnapshotBatchScanner");
        if (recordBatchFilter != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "SnapshotBatchScanner doesn't support filter pushdown. Table: %s, bucket: %s, snapshot ID: %d",
                            tableInfo.getTablePath(), tableBucket, snapshotId));
        }
        if (limit != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Currently, SnapshotBatchScanner doesn't support limit pushdown. Table: %s, bucket: %s, snapshot ID: %d, requested limit: %d",
                            tableInfo.getTablePath(), tableBucket, snapshotId, limit));
        }
        String scannerTmpDir = conn.getConfiguration().getString(ConfigOptions.CLIENT_IO_TMP_DIR);
        Admin admin = conn.getAdmin();
        final KvSnapshotMetadata snapshotMeta;
        try {
            snapshotMeta = admin.getKvSnapshotMetadata(tableBucket, snapshotId).get();
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to get snapshot metadata for table bucket %s, snapshot ID: %d, Table: %s",
                            tableBucket, snapshotId, tableInfo.getTablePath()),
                    e);
        }

        return new KvSnapshotBatchScanner(
                tableInfo,
                schemaGetter,
                tableBucket,
                snapshotMeta.getSnapshotFiles(),
                projectedColumns,
                scannerTmpDir,
                conn.getOrCreateRemoteFileDownloader());
    }

    @Override
    public BatchScanner createBatchScanner() throws IOException {
        checkNoVariantProjection();
        validateReadConfiguration();
        if (hasRangeConditions()) {
            return createRangeScanner(null);
        }
        if (recordBatchFilter != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "BatchScanner doesn't support filter pushdown. Table: %s",
                            tableInfo.getTablePath()));
        }
        int bucketCount = tableInfo.getNumBuckets();
        List<TableBucket> tableBuckets;
        if (tableInfo.isPartitioned()) {
            List<PartitionInfo> partitionInfos;
            try {
                partitionInfos = conn.getAdmin().listPartitionInfos(tableInfo.getTablePath()).get();
            } catch (Exception e) {
                throw new IOException(
                        "Failed to list partition infos for table" + tableInfo.getTablePath(), e);
            }
            tableBuckets =
                    partitionInfos.stream()
                            .flatMap(
                                    partitionInfo ->
                                            IntStream.range(0, partitionInfo.getBucketCount())
                                                    .mapToObj(
                                                            bucketId ->
                                                                    new TableBucket(
                                                                            tableInfo.getTableId(),
                                                                            partitionInfo
                                                                                    .getPartitionId(),
                                                                            bucketId)))
                            .collect(Collectors.toList());
        } else {
            tableBuckets =
                    IntStream.range(0, bucketCount)
                            .mapToObj(bucketId -> new TableBucket(tableInfo.getTableId(), bucketId))
                            .collect(Collectors.toList());
        }

        if (direction != null || (tableBuckets.size() == 1 && effectiveDirection() != null)) {
            if (tableBuckets.isEmpty() || (limit != null && limit == 0)) {
                return emptyScanner();
            }
            if (tableBuckets.size() == 1) {
                return createOrderedBucketScanner(tableBuckets.get(0), projectedColumns, limit);
            }
            OrderedKeyEncoder encoder =
                    OrderedKeyEncoder.createKeyEncoder(
                            tableInfo.getRowType(), tableInfo.getPhysicalPrimaryKeys());
            // Compare full rows and apply the requested projection only after choosing the head.
            List<BatchScanner> inputs =
                    tableBuckets.stream()
                            .map(bucket -> createOrderedBucketScanner(bucket, null, null))
                            .collect(Collectors.toList());
            return new OrderedBatchScanner(inputs, encoder, direction, projectedColumns, limit);
        }

        List<BatchScanner> scanners =
                tableBuckets.stream().map(this::createBatchScanner).collect(Collectors.toList());
        return new CompositeBatchScanner(scanners, limit);
    }
}
