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

import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.columnar.ColumnarRow;
import org.apache.fluss.row.columnar.VectorizedColumnBatch;

import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;

/** A row of a data file, for Fluss and for the deletes and expressions of Iceberg. */
interface IcebergRow extends InternalRow, StructLike {

    @Override
    default <T> void set(int pos, T value) {
        throw new UnsupportedOperationException();
    }

    /** A row whose values are stored in {@link IcebergColumn}s. */
    final class Columnar extends ColumnarRow implements IcebergRow {
        private final VectorizedColumnBatch batch;
        private int rowId;

        Columnar(VectorizedColumnBatch batch, int rowId) {
            super(batch, rowId);
            this.batch = batch;
            this.rowId = rowId;
        }

        @Override
        public void setRowId(int rowId) {
            super.setRowId(rowId);
            this.rowId = rowId;
        }

        @Override
        public int size() {
            return batch.getFieldCount();
        }

        @Override
        public <T> T get(int pos, Class<T> javaClass) {
            IcebergColumn column = (IcebergColumn) batch.columns[pos];
            return column.isNullAt(rowId) ? null : javaClass.cast(column.icebergValue(rowId));
        }
    }

    /** A row from Iceberg's generic reader. */
    final class Generic extends IcebergRecordAsFlussRow implements IcebergRow {
        private final InternalRecordWrapper struct;

        Generic(InternalRecordWrapper struct) {
            super((Record) struct.get());
            this.struct = struct;
        }

        @Override
        public int size() {
            return struct.size();
        }

        @Override
        public <T> T get(int pos, Class<T> javaClass) {
            return struct.get(pos, javaClass);
        }
    }
}
