/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.IntStream;

import static org.apache.fluss.lake.iceberg.IcebergSchemaUtils.LEGACY_SYSTEM_COLUMNS;

/**
 * Iceberg record reader. The filter is applied during the plan phase of IcebergSplitPlanner, so the
 * RecordReader does not need to apply the filter again.
 *
 * <p>Refer to {@link org.apache.iceberg.data.GenericReader#open(FileScanTask)} and {@link
 * org.apache.iceberg.Scan#ignoreResiduals()} for details.
 */
public class IcebergRecordReader implements RecordReader, SupportsRowPositions {

    /** Sentinel value emitted when the lake table has no per-record offset/timestamp. */
    private static final long NO_SYSTEM_COLUMN_VALUE = -1L;

    private final FileScanTask fileScanTask;
    private final TableScan tableScan;

    public IcebergRecordReader(FileScanTask fileScanTask, Table table, @Nullable int[][] project) {
        this.fileScanTask = fileScanTask;
        this.tableScan = project == null ? table.newScan() : applyProject(table.newScan(), project);
    }

    @Override
    public CloseableIterator<LogRecord> read() throws IOException {
        return new IcebergRecordAsFlussRecordIterator(
                open(tableScan), tableScan.schema().asStruct());
    }

    @Override
    public CloseableIterator<RowWithPosResult> readWithPos() throws IOException {
        List<Types.NestedField> cols = new ArrayList<>(tableScan.schema().columns());
        int posIndex = cols.size();
        cols.add(MetadataColumns.ROW_POSITION);
        return new IcebergRowWithPosIterator(
                open(tableScan.project(new Schema(cols))),
                posIndex,
                IcebergSplit.getFileName(fileScanTask));
    }

    private CloseableIterable<? extends InternalRow> open(TableScan scan) {
        if (fileScanTask.file().format() == FileFormat.PARQUET
                && PropertyUtil.propertyAsBoolean(
                        scan.table().properties(),
                        TableProperties.PARQUET_VECTORIZATION_ENABLED,
                        TableProperties.PARQUET_VECTORIZATION_ENABLED_DEFAULT)) {
            return new IcebergParquetReader(scan).open(fileScanTask);
        }
        IcebergRecordAsFlussRow row = new IcebergRecordAsFlussRow();
        return CloseableIterable.transform(
                new IcebergGenericReader(scan, true).open(fileScanTask), row::replaceIcebergRecord);
    }

    private TableScan applyProject(TableScan tableScan, int[][] projects) {
        Types.StructType structType = tableScan.schema().asStruct();
        List<Types.NestedField> cols = new ArrayList<>(projects.length);
        // The projected column ids reference the user (business) columns; the log offset /
        // timestamp
        // are not read from the lake table (a clean table has none, and for a legacy table we no
        // longer read them), so no system column needs to be projected.
        for (int[] project : projects) {
            cols.add(structType.fields().get(project[0]));
        }
        return tableScan.project(new Schema(cols));
    }

    /** Base iterator that limits the rows of an iceberg data file to their first fields. */
    private abstract static class IcebergRecordIterator<T> implements CloseableIterator<T> {

        private final CloseableIterable<? extends InternalRow> rows;
        private final Iterator<? extends InternalRow> rowIterator;

        private final ProjectedRow projectedRow;

        private IcebergRecordIterator(
                CloseableIterable<? extends InternalRow> rows, int businessFieldCount) {
            this.rows = rows;
            this.rowIterator = rows.iterator();
            this.projectedRow = ProjectedRow.from(IntStream.range(0, businessFieldCount).toArray());
        }

        /** Wraps the first fields of a row. */
        abstract T wrap(InternalRow icebergRow, InternalRow row);

        @Override
        public void close() {
            try {
                rows.close();
            } catch (Exception e) {
                throw new RuntimeException("Fail to close iterator.", e);
            }
        }

        @Override
        public boolean hasNext() {
            return rowIterator.hasNext();
        }

        @Override
        public T next() {
            InternalRow icebergRow = rowIterator.next();
            return wrap(icebergRow, projectedRow.replaceRow(icebergRow));
        }
    }

    /** Iterator for iceberg record as fluss record. */
    public static class IcebergRecordAsFlussRecordIterator
            extends IcebergRecordIterator<LogRecord> {

        public IcebergRecordAsFlussRecordIterator(
                CloseableIterable<? extends InternalRow> rows, Types.StructType struct) {
            super(rows, businessFieldCount(struct));
        }

        // A legacy table read without projection still exposes its three trailing system
        // columns; trim them so only the business columns are emitted. A clean table (or any
        // projected read) has no system columns to trim.
        private static int businessFieldCount(Types.StructType struct) {
            return IcebergUtils.isLegacyTable(new Schema(struct.fields()))
                    ? struct.fields().size() - LEGACY_SYSTEM_COLUMNS.size()
                    : struct.fields().size();
        }

        @Override
        LogRecord wrap(InternalRow icebergRow, InternalRow row) {
            // The lake table does not carry a per-record log offset / timestamp (a clean table has
            // no system columns, and for a legacy table we no longer read them), so a sentinel -1
            // is
            // emitted, consistent with the Paimon reader and the LakeRecordRecordEmitter contract.
            return new GenericRecord(
                    NO_SYSTEM_COLUMN_VALUE, NO_SYSTEM_COLUMN_VALUE, ChangeType.INSERT, row);
        }
    }

    /** Iterator for the rows of an iceberg data file with their positions in it. */
    private static class IcebergRowWithPosIterator extends IcebergRecordIterator<RowWithPosResult> {

        // the position is the last column of the iceberg row, trimmed from the result
        private final int posIndex;
        private final String fileName;
        private final RowWithPosResult result = new RowWithPosResult();

        private IcebergRowWithPosIterator(
                CloseableIterable<? extends InternalRow> rows, int posIndex, String fileName) {
            super(rows, posIndex);
            this.posIndex = posIndex;
            this.fileName = fileName;
        }

        @Override
        RowWithPosResult wrap(InternalRow icebergRow, InternalRow row) {
            return result.set(row, icebergRow.getLong(posIndex), fileName);
        }
    }
}
