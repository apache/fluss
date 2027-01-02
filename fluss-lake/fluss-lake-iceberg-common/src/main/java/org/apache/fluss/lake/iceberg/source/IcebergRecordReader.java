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

import org.apache.iceberg.BaseCombinedScanTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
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

    private final List<FileScanTask> fileScanTasks;
    private final TableScan tableScan;

    public IcebergRecordReader(
            List<FileScanTask> fileScanTasks, Table table, @Nullable int[][] project) {
        this.fileScanTasks = fileScanTasks;
        this.tableScan = project == null ? table.newScan() : applyProject(table.newScan(), project);
    }

    @Override
    public CloseableIterator<LogRecord> read() throws IOException {
        IcebergGenericReader reader = new IcebergGenericReader(tableScan, true);
        return new IcebergRecordAsFlussRecordIterator(
                reader.open(new BaseCombinedScanTask(fileScanTasks)),
                tableScan.schema().asStruct());
    }

    @Override
    public CloseableIterator<RowWithPosResult> readWithPos() throws IOException {
        List<Types.NestedField> cols = new ArrayList<>(tableScan.schema().columns());
        int posIndex = cols.size();
        cols.add(MetadataColumns.ROW_POSITION);
        IcebergGenericReader reader =
                new IcebergGenericReader(tableScan.project(new Schema(cols)), true);
        return new MultiTaskRowWithPosIterator(reader, fileScanTasks, posIndex);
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

    /** Base iterator that converts iceberg records to fluss rows of their first fields. */
    private abstract static class IcebergRecordIterator<T> implements CloseableIterator<T> {

        private final org.apache.iceberg.io.CloseableIterator<Record> icebergRecordIterator;

        private final ProjectedRow projectedRow;
        private final IcebergRecordAsFlussRow icebergRecordAsFlussRow;

        private IcebergRecordIterator(
                CloseableIterable<Record> icebergRecords, int businessFieldCount) {
            this.icebergRecordIterator = icebergRecords.iterator();
            this.projectedRow = ProjectedRow.from(IntStream.range(0, businessFieldCount).toArray());
            this.icebergRecordAsFlussRow = new IcebergRecordAsFlussRow();
        }

        /** Wraps the row converted from the iceberg record. */
        abstract T wrap(Record icebergRecord, InternalRow row);

        @Override
        public void close() {
            try {
                icebergRecordIterator.close();
            } catch (Exception e) {
                throw new RuntimeException("Fail to close iterator.", e);
            }
        }

        @Override
        public boolean hasNext() {
            return icebergRecordIterator.hasNext();
        }

        @Override
        public T next() {
            Record icebergRecord = icebergRecordIterator.next();
            return wrap(
                    icebergRecord,
                    projectedRow.replaceRow(
                            icebergRecordAsFlussRow.replaceIcebergRecord(icebergRecord)));
        }
    }

    /** Iterator for iceberg record as fluss record. */
    public static class IcebergRecordAsFlussRecordIterator
            extends IcebergRecordIterator<LogRecord> {

        public IcebergRecordAsFlussRecordIterator(
                CloseableIterable<Record> icebergRecordIterator, Types.StructType struct) {
            super(icebergRecordIterator, businessFieldCount(struct));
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
        LogRecord wrap(Record icebergRecord, InternalRow row) {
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

        // the position is the last column of the iceberg record, trimmed from the row
        private final int posIndex;
        private final String fileName;
        private final RowWithPosResult result = new RowWithPosResult();

        private IcebergRowWithPosIterator(
                CloseableIterable<Record> icebergRecords, int posIndex, String fileName) {
            super(icebergRecords, posIndex);
            this.posIndex = posIndex;
            this.fileName = fileName;
        }

        @Override
        RowWithPosResult wrap(Record icebergRecord, InternalRow row) {
            return result.set(row, icebergRecord.get(posIndex, Long.class), fileName);
        }
    }

    /** Chains per-task {@link IcebergRowWithPosIterator} instances across a combined split. */
    private static class MultiTaskRowWithPosIterator implements CloseableIterator<RowWithPosResult> {

        private final IcebergGenericReader reader;
        private final List<FileScanTask> fileScanTasks;
        private final int posIndex;
        private int nextTaskIndex;
        private @Nullable IcebergRowWithPosIterator current;

        private MultiTaskRowWithPosIterator(
                IcebergGenericReader reader, List<FileScanTask> fileScanTasks, int posIndex) {
            this.reader = reader;
            this.fileScanTasks = fileScanTasks;
            this.posIndex = posIndex;
            this.nextTaskIndex = 0;
        }

        @Override
        public boolean hasNext() {
            while (current == null || !current.hasNext()) {
                if (current != null) {
                    current.close();
                    current = null;
                }
                if (nextTaskIndex >= fileScanTasks.size()) {
                    return false;
                }
                FileScanTask task = fileScanTasks.get(nextTaskIndex++);
                current =
                        new IcebergRowWithPosIterator(
                                reader.open(task), posIndex, IcebergSplit.getFileName(task));
            }
            return true;
        }

        @Override
        public RowWithPosResult next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return current.next();
        }

        @Override
        public void close() {
            if (current != null) {
                current.close();
                current = null;
            }
        }
    }
}
