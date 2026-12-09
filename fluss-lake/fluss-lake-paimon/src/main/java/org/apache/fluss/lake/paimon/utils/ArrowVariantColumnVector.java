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

package org.apache.fluss.lake.paimon.utils;

import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.row.arrow.vectors.ShreddedVariantColumnVector;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.columnar.BytesColumnVector;
import org.apache.paimon.data.columnar.ColumnVector;
import org.apache.paimon.data.columnar.RowColumnVector;
import org.apache.paimon.data.columnar.VectorizedColumnBatch;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

/** Presents a shredded Fluss Arrow column as Paimon's complete [value, metadata] Variant rows. */
public final class ArrowVariantColumnVector implements RowColumnVector {
    private final ShreddedVariantColumnVector<FieldVector> reader;
    private final StructVector vector;

    /** Creates a reader for the physical layout of one batch. */
    public ArrowVariantColumnVector(StructVector vector) {
        this.vector = vector;
        // The shared validator uses shaded Arrow types; schema serialization does not copy data.
        ArrowVariantShredding.validateVariantField(
                org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema.deserialize(
                                ByteBuffer.wrap(
                                        new Schema(Collections.singletonList(vector.getField()))
                                                .toByteArray()))
                        .getFields()
                        .get(0));
        reader = new ShreddedVariantColumnVector<>(vector, new UnshadedVectorAccess());
    }

    @Override
    public boolean isNullAt(int index) {
        return reader.isNullAt(index);
    }

    @Override
    public InternalRow getRow(int index) {
        Variant variant = reader.getVariant(index);
        return variant == null ? null : GenericRow.of(variant.value(), variant.metadata());
    }

    @Override
    public VectorizedColumnBatch getBatch() {
        VectorizedColumnBatch batch =
                new VectorizedColumnBatch(
                        new ColumnVector[] {binaryColumn(false), binaryColumn(true)});
        batch.setNumRows(vector.getValueCount());
        return batch;
    }

    private BytesColumnVector binaryColumn(boolean metadata) {
        return new BytesColumnVector() {
            @Override
            public boolean isNullAt(int index) {
                return reader.isNullAt(index);
            }

            @Override
            public Bytes getBytes(int index) {
                Variant variant = reader.getVariant(index);
                byte[] bytes = metadata ? variant.metadata() : variant.value();
                return new Bytes(bytes, 0, bytes.length);
            }
        };
    }

    private static final class UnshadedVectorAccess
            implements ShreddedVariantColumnVector.VectorAccess<FieldVector> {
        @Override
        public FieldVector child(FieldVector parent, String name) {
            return ((StructVector) parent).getChild(name);
        }

        @Override
        public List<FieldVector> children(FieldVector parent) {
            return parent.getChildrenFromFields();
        }

        @Override
        public String name(FieldVector vector) {
            return vector.getName();
        }

        @Override
        public boolean isNull(FieldVector vector, int row) {
            return vector.isNull(row);
        }

        @Override
        public byte[] binary(FieldVector vector, int row) {
            return ((VarBinaryVector) vector).get(row);
        }

        @Override
        public byte[] scalar(FieldVector vector, int row) {
            if (vector instanceof BitVector) {
                return VariantUtil.encodeBoolean(((BitVector) vector).get(row) != 0);
            } else if (vector instanceof TinyIntVector) {
                return VariantUtil.encodeByte(((TinyIntVector) vector).get(row));
            } else if (vector instanceof SmallIntVector) {
                return VariantUtil.encodeShort(((SmallIntVector) vector).get(row));
            } else if (vector instanceof IntVector) {
                return VariantUtil.encodeInt(((IntVector) vector).get(row));
            } else if (vector instanceof BigIntVector) {
                return VariantUtil.encodeLong(((BigIntVector) vector).get(row));
            } else if (vector instanceof Float4Vector) {
                return VariantUtil.encodeFloat(((Float4Vector) vector).get(row));
            } else if (vector instanceof Float8Vector) {
                return VariantUtil.encodeDouble(((Float8Vector) vector).get(row));
            } else if (vector instanceof VarCharVector) {
                return VariantUtil.encodeString(((VarCharVector) vector).get(row));
            } else if (vector instanceof DateDayVector) {
                return VariantUtil.encodeDate(((DateDayVector) vector).get(row));
            } else if (vector instanceof TimeStampVector) {
                long micros =
                        vector.getDataBuffer().getLong((long) row * TimeStampVector.TYPE_WIDTH);
                return ((ArrowType.Timestamp) vector.getField().getType()).getTimezone() == null
                        ? VariantUtil.encodeTimestampNtz(micros)
                        : VariantUtil.encodeTimestamp(micros);
            }
            throw new IllegalArgumentException("Unsupported shredded scalar: " + vector.getField());
        }
    }
}
