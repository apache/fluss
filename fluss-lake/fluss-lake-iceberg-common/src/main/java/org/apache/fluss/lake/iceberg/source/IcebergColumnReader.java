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

import org.apache.iceberg.types.Types;
import org.apache.parquet.column.page.PageReadStore;

import javax.annotation.Nullable;

/**
 * Reads a column of a Parquet file, or a part of a nested column.
 *
 * <p>Parquet stores only the innermost values of a nested column. Each of them has two levels: the
 * repetition level tells in which of the surrounding lists or maps it starts a new element, 0 is a
 * new row. The definition level tells how many of the optional or repeated fields around it exist.
 */
interface IcebergColumnReader {

    default void setRowGroup(PageReadStore pages) {}

    /** Reads the next rows. */
    default void read(int rows) {}

    /**
     * Returns what the last call of {@link #read} has read: a value for each row, or inside of a
     * list or map a value for each of its elements.
     */
    IcebergColumn column(int size);

    /** Returns a column whose levels show the structure around it, null if there is none. */
    default @Nullable PrimitiveColumnReader leaf() {
        return null;
    }

    /** The levels of a value that is not null. */
    final class Levels {
        final int repetition;
        final int definition;
        // definition level of an element of the list or map around the value
        final int outerDefinition;

        Levels(int repetition, int definition, int outerDefinition) {
            this.repetition = repetition;
            this.definition = definition;
            this.outerDefinition = outerDefinition;
        }
    }

    /** Reads a struct, or all columns of a file. */
    final class Struct implements IcebergColumnReader {
        private final IcebergColumnReader[] fields;
        private final Levels levels;

        Struct(IcebergColumnReader[] fields, Levels levels) {
            this.fields = fields;
            this.levels = levels;
        }

        @Override
        public void setRowGroup(PageReadStore pages) {
            for (IcebergColumnReader field : fields) {
                field.setRowGroup(pages);
            }
        }

        @Override
        public void read(int rows) {
            for (IcebergColumnReader field : fields) {
                field.read(rows);
            }
        }

        IcebergColumn[] fields(int size) {
            IcebergColumn[] columns = new IcebergColumn[fields.length];
            for (int i = 0; i < fields.length; i++) {
                columns[i] = fields[i].column(size);
            }
            return columns;
        }

        @Override
        public IcebergColumn column(int size) {
            PrimitiveColumnReader leaf = leaf();
            boolean[] nulls = new boolean[size];
            int structs = 0;
            for (int i = 0; structs < size; i++) {
                if (leaf.repetition(i) <= levels.repetition
                        && leaf.definition(i) >= levels.outerDefinition) {
                    nulls[structs++] = leaf.definition(i) < levels.definition;
                }
            }
            return new IcebergColumn.Structs(new VectorizedColumnBatch(fields(size)), nulls);
        }

        @Override
        public @Nullable PrimitiveColumnReader leaf() {
            for (IcebergColumnReader field : fields) {
                if (field.leaf() != null) {
                    return field.leaf();
                }
            }
            return null;
        }
    }

    /** Reads a list or a map. */
    final class Repeated implements IcebergColumnReader {
        // the elements of a list, or the keys and the values of a map
        private final IcebergColumnReader[] elements;
        private final Levels levels;

        Repeated(IcebergColumnReader[] elements, Levels levels) {
            this.elements = elements;
            this.levels = levels;
        }

        @Override
        public void setRowGroup(PageReadStore pages) {
            for (IcebergColumnReader element : elements) {
                element.setRowGroup(pages);
            }
        }

        @Override
        public void read(int rows) {
            for (IcebergColumnReader element : elements) {
                element.read(rows);
            }
        }

        @Override
        public IcebergColumn column(int size) {
            PrimitiveColumnReader leaf = leaf();
            boolean[] nulls = new boolean[size];
            int[] offsets = new int[size + 1];
            int lists = 0;
            int count = 0;
            for (int i = 0; i < leaf.levelCount(); i++) {
                int repetition = leaf.repetition(i);
                int definition = leaf.definition(i);
                if (repetition < levels.repetition && definition >= levels.outerDefinition) {
                    // one level less is an empty list, anything below is null
                    nulls[lists] = definition < levels.definition - 1;
                    offsets[lists++] = count;
                }
                if (repetition <= levels.repetition && definition >= levels.definition) {
                    count++;
                }
            }
            offsets[lists] = count;
            IcebergColumn[] columns = new IcebergColumn[elements.length];
            for (int i = 0; i < elements.length; i++) {
                columns[i] = elements[i].column(count);
            }
            return new IcebergColumn.Repeated(columns, offsets, nulls);
        }

        @Override
        public PrimitiveColumnReader leaf() {
            return elements[0].leaf();
        }
    }

    /** The positions of the rows in the file. */
    final class Positions implements IcebergColumnReader {
        private long next;

        @Override
        public void setRowGroup(PageReadStore pages) {
            next =
                    pages.getRowIndexOffset()
                            .orElseThrow(
                                    () -> new IllegalStateException("Missing row index offset"));
        }

        @Override
        public void read(int rows) {
            next += rows;
        }

        @Override
        public IcebergColumn column(int size) {
            long[] values = new long[size];
            for (int i = 0; i < size; i++) {
                values[i] = next - size + i;
            }
            return new IcebergColumn.Numbers(Types.LongType.get(), values, new boolean[size]);
        }
    }
}
