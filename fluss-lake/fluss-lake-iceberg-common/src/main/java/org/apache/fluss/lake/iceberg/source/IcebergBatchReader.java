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

import org.apache.fluss.row.columnar.VectorizedColumnBatch;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.parquet.VectorizedReader;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.MessageType;

import java.util.Iterator;
import java.util.Map;
import java.util.stream.IntStream;

/** Reads a Parquet file, one row group at a time. */
abstract class IcebergBatchReader implements VectorizedReader<Iterator<IcebergRow>> {

    static IcebergBatchReader create(Schema schema, MessageType fileSchema, FileScanTask task) {
        IcebergColumnReader.Struct columns =
                IcebergColumnReaderBuilder.create(
                        schema, fileSchema, PartitionUtil.constantsMap(task));
        return columns == null
                ? new GenericReader(schema, fileSchema, task)
                : new ColumnarReader(columns);
    }

    @Override
    public void setBatchSize(int batchSize) {}

    @Override
    public void close() {}

    private static final class ColumnarReader extends IcebergBatchReader {
        private static final int MAX_BATCH_ROWS = 1024;
        private static final long MAX_BATCH_BYTES = 8 * 1024 * 1024;
        // memory of a value with its null flag, levels and position in a buffer
        private static final long VALUE_BYTES = 20;

        private final IcebergColumnReader.Struct columns;
        private int batchRows;

        private ColumnarReader(IcebergColumnReader.Struct columns) {
            this.columns = columns;
        }

        @Override
        public void setRowGroupInfo(
                PageReadStore pages, Map<ColumnPath, ColumnChunkMetaData> metadata) {
            columns.setRowGroup(pages);
            // all rows of a batch are in memory, so it has fewer rows if they are large
            long bytes = 1;
            for (ColumnChunkMetaData column : metadata.values()) {
                bytes +=
                        Math.max(
                                column.getTotalUncompressedSize(),
                                VALUE_BYTES * column.getValueCount());
            }
            long rows = MAX_BATCH_BYTES * pages.getRowCount() / bytes;
            batchRows = (int) Math.max(1, Math.min(rows, MAX_BATCH_ROWS));
        }

        @Override
        public Iterator<IcebergRow> read(Iterator<IcebergRow> reuse, int rows) {
            return new Iterator<IcebergRow>() {
                private IcebergRow.Columnar row;
                private int next;
                private int size;
                private int remaining = rows;

                @Override
                public boolean hasNext() {
                    return next < size || remaining > 0;
                }

                @Override
                public IcebergRow next() {
                    if (next == size) {
                        size = Math.min(remaining, batchRows);
                        remaining -= size;
                        next = 0;
                        columns.read(size);
                        row =
                                new IcebergRow.Columnar(
                                        new VectorizedColumnBatch(columns.fields(size)), 0);
                    }
                    row.setRowId(next++);
                    return row;
                }
            };
        }
    }

    /** Reads files that {@link IcebergColumnReaderBuilder} has no readers for. */
    private static final class GenericReader extends IcebergBatchReader {
        private final ParquetValueReader<Record> reader;
        private final InternalRecordWrapper struct;

        private GenericReader(Schema schema, MessageType fileSchema, FileScanTask task) {
            this.reader =
                    GenericParquetReaders.buildReader(
                            schema,
                            fileSchema,
                            PartitionUtil.constantsMap(
                                    task, IdentityPartitionConverters::convertConstant));
            this.struct = new InternalRecordWrapper(schema.asStruct());
        }

        @Override
        public void setRowGroupInfo(
                PageReadStore pages, Map<ColumnPath, ColumnChunkMetaData> metadata) {
            reader.setPageSource(pages);
        }

        @Override
        public Iterator<IcebergRow> read(Iterator<IcebergRow> reuse, int rows) {
            return IntStream.range(0, rows)
                    .<IcebergRow>mapToObj(
                            row -> new IcebergRow.Generic(struct.copyFor(reader.read(null))))
                    .iterator();
        }
    }
}
