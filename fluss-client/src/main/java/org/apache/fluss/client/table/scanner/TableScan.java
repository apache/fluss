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
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.batch.CompositeBatchScanner;
import org.apache.fluss.client.table.scanner.batch.KvBatchScanner;
import org.apache.fluss.client.table.scanner.batch.KvSnapshotBatchScanner;
import org.apache.fluss.client.table.scanner.batch.LimitBatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.client.table.scanner.log.TypedLogScanner;
import org.apache.fluss.client.table.scanner.log.TypedLogScannerImpl;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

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

    public TableScan(FlussConnection conn, TableInfo tableInfo, SchemaGetter schemaGetter) {
        this(conn, tableInfo, schemaGetter, null, null, null, null);
    }

    private TableScan(
            FlussConnection conn,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            @Nullable int[] projectedColumns,
            @Nullable Integer limit,
            @Nullable Predicate recordBatchFilter,
            @Nullable VariantFieldProjection variantProjection) {
        this.conn = conn;
        this.tableInfo = tableInfo;
        this.projectedColumns = projectedColumns;
        this.limit = limit;
        this.schemaGetter = schemaGetter;
        this.recordBatchFilter = recordBatchFilter;
        this.variantProjection = variantProjection;
    }

    @Override
    public Scan project(@Nullable int[] projectedColumns) {
        return new TableScan(
                conn, tableInfo, schemaGetter, projectedColumns, limit, recordBatchFilter, null);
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
                    variant);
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
                variant);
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
                variantProjection);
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
                variantProjection);
    }

    @Override
    public LogScanner createLogScanner() {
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
                variantProjection);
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
        if (recordBatchFilter != null) {
            throw new UnsupportedOperationException(
                    String.format(
                            "BatchScanner doesn't support filter pushdown. Table: %s, bucket: %s",
                            tableInfo.getTablePath(), tableBucket));
        }
        if (tableInfo.hasDeduplicationKey()) {
            if (tableBucket.getTableId() != tableInfo.getTableId()) {
                throw new IllegalArgumentException("The bucket belongs to a different table.");
            }
            Admin admin = conn.getAdmin();
            java.util.concurrent.CompletableFuture<Long> stoppingOffset;
            java.util.Collection<Integer> buckets =
                    java.util.Collections.singleton(tableBucket.getBucket());
            if (tableBucket.getPartitionId() == null) {
                stoppingOffset =
                        admin.listOffsets(
                                        tableInfo.getTablePath(),
                                        buckets,
                                        new org.apache.fluss.client.admin.OffsetSpec.LatestSpec())
                                .bucketResult(tableBucket.getBucket());
            } else {
                stoppingOffset =
                        admin.listPartitionInfos(tableInfo.getTablePath())
                                .thenComposeAsync(
                                        partitions -> {
                                            String name =
                                                    partitions.stream()
                                                            .filter(
                                                                    p ->
                                                                            p.getPartitionId()
                                                                                    == tableBucket
                                                                                            .getPartitionId())
                                                            .findFirst()
                                                            .orElseThrow(
                                                                    () ->
                                                                            new IllegalStateException(
                                                                                    "The partition instance no longer exists."))
                                                            .getPartitionName();
                                            return admin.listOffsets(
                                                            tableInfo.getTablePath(),
                                                            name,
                                                            buckets,
                                                            new org.apache.fluss.client.admin
                                                                    .OffsetSpec.LatestSpec())
                                                    .bucketResult(tableBucket.getBucket());
                                        });
            }
            return new org.apache.fluss.client.table.scanner.batch.LogBatchScanner(
                    new LogScannerImpl(
                            conn.getConfiguration(),
                            tableInfo,
                            conn.getMetadataUpdater(),
                            conn.getClientMetricGroup(),
                            conn.getOrCreateRemoteFileDownloader(),
                            projectedColumns,
                            schemaGetter,
                            null),
                    tableBucket,
                    stoppingOffset,
                    limit == null ? Long.MAX_VALUE : limit);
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

    private int kvBatchSizeBytes() {
        return (int)
                conn.getConfiguration()
                        .get(ConfigOptions.CLIENT_SCANNER_KV_FETCH_MAX_BYTES)
                        .getBytes();
    }

    @Override
    public BatchScanner createBatchScanner(TableBucket tableBucket, long snapshotId) {
        checkNoVariantProjection();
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

        List<BatchScanner> scanners =
                tableBuckets.stream().map(this::createBatchScanner).collect(Collectors.toList());
        return new CompositeBatchScanner(scanners, limit);
    }
}
