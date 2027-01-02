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

import org.apache.fluss.shaded.guava32.com.google.common.collect.Iterators;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;

import java.util.Iterator;

/**
 * Reads the rows of Parquet data files column by column. Like Iceberg's generic reader, it leaves
 * out rows that are deleted or that don't match the filter.
 */
final class IcebergParquetReader {

    private final TableScan scan;
    private final FileIO io;

    IcebergParquetReader(TableScan scan) {
        this.scan = scan;
        this.io = scan.table().io();
    }

    /** Opens a part of a file. The returned row is reused. */
    CloseableIterable<IcebergRow> open(FileScanTask task) {
        Deletes deletes = new Deletes(task);
        Schema schema = deletes.requiredSchema();
        CloseableIterable<Iterator<IcebergRow>> batches =
                Parquet.read(io.newInputFile(task.file()))
                        .project(schema)
                        .split(task.start(), task.length())
                        .caseSensitive(scan.isCaseSensitive())
                        .filter(task.residual())
                        // the reader divides a row group into batches by itself
                        .recordsPerBatch(Integer.MAX_VALUE)
                        .createBatchedReaderFunc(
                                fileSchema -> IcebergBatchReader.create(schema, fileSchema, task))
                        .build();
        CloseableIterable<IcebergRow> rows =
                deletes.filter(
                        CloseableIterable.combine(
                                () -> Iterators.concat(batches.iterator()), batches));
        if (task.residual() == Expressions.alwaysTrue()) {
            return rows;
        }
        Evaluator filter =
                new Evaluator(schema.asStruct(), task.residual(), scan.isCaseSensitive());
        return CloseableIterable.filter(rows, filter::eval);
    }

    private final class Deletes extends DeleteFilter<IcebergRow> {
        private final int position =
                requiredSchema().columns().indexOf(MetadataColumns.ROW_POSITION);

        private Deletes(FileScanTask task) {
            super(task.file().location(), task.deletes(), scan.table().schema(), scan.schema());
        }

        @Override
        protected long pos(IcebergRow row) {
            return row.getLong(position);
        }

        @Override
        protected StructLike asStructLike(IcebergRow row) {
            return row;
        }

        @Override
        protected InputFile getInputFile(String location) {
            return io.newInputFile(location);
        }
    }
}
