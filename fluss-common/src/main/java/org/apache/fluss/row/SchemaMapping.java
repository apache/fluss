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

package org.apache.fluss.row;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.SchemaChangeException;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.Immutable;

import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Maps one physical batch layout to the fields bound by a reader of the same table. The current
 * schema is used only for validating the reader. Historical values are resolved by ID, independent
 * of the current field names and positions.
 */
@Internal
@Immutable
public final class SchemaMapping {
    private final int[] indexes;
    private final boolean identity;
    @Nullable private final Conversion[] conversions;

    private SchemaMapping(int[] indexes, int writerCount, @Nullable Conversion[] conversions) {
        this.indexes = indexes;
        this.conversions = conversions;
        this.identity = conversions == null && indexes.length == writerCount && isIdentity(indexes);
    }

    /**
     * Plans a reusable mapping. The writer type must describe the actual (possibly projected) input
     * row. The view preserves reader positions for the prebuilt getters, which handle order and
     * duplicates. Unselected slots are null. A null projection selects every field.
     */
    public static SchemaMapping create(
            RowType writer, RowType reader, @Nullable int[] projectedFields) {
        int[] indexes = sourceIndexes(writer, reader, null);
        BitSet selected = null;
        if (projectedFields != null) {
            selected = new BitSet(indexes.length);
            for (int field : projectedFields) {
                selected.set(field);
            }
        }
        Conversion[] conversions = null;
        for (int i = 0; i < indexes.length; i++) {
            if (selected != null && !selected.get(i)) {
                indexes[i] = ProjectedRow.UNEXIST_MAPPING;
                continue;
            }
            int source = indexes[i];
            DataField field = reader.getFields().get(i);
            DataType target = field.getType();
            if (source == ProjectedRow.UNEXIST_MAPPING) {
                if (!target.isNullable()) {
                    throw new SchemaChangeException(
                            "Missing non-nullable field '"
                                    + field.getName()
                                    + "' in writer schema.");
                }
                continue;
            }

            DataType stored = writer.getTypeAt(source);
            if (hasSamePhysicalType(stored, target)) {
                continue;
            }
            if (conversions == null) {
                conversions = new Conversion[indexes.length];
            }
            SchemaMapping nested = null;
            if (stored instanceof RowType
                    && target instanceof RowType
                    && stored.isNullable() == target.isNullable()) {
                nested = create((RowType) stored, (RowType) target, null);
            } else if (!DataTypeChecks.canWiden(stored, target)) {
                throw new SchemaChangeException(
                        "Cannot read field '"
                                + field.getName()
                                + "' from "
                                + stored
                                + " as "
                                + target
                                + ".");
            }
            conversions[i] = new Conversion(stored, nested);
        }
        return new SchemaMapping(indexes, writer.getFieldCount(), conversions);
    }

    /** Returns the physical position of a reader field, or -1 for a field added later. */
    public int sourceIndex(int readerField) {
        return indexes[readerField];
    }

    /** Returns whether a positional projection alone is insufficient for this mapping. */
    public boolean requiresConversion() {
        return conversions != null;
    }

    /** Returns whether a field requires widening or nested projection. */
    public boolean requiresConversion(int readerField) {
        return conversions != null && conversions[readerField] != null;
    }

    /** Returns the child mapping for a converted ROW field. */
    @Nullable
    public SchemaMapping nestedMapping(int readerField) {
        return requiresConversion(readerField) ? conversions[readerField].nested : null;
    }

    /** Creates an independent row view for an iterator, or null for an identity mapping. */
    @Nullable
    public ProjectedRow createOutputRow() {
        if (identity) {
            return null;
        }
        return conversions == null
                ? ProjectedRow.from(indexes)
                : new ConvertingRow(indexes, conversions);
    }

    private static boolean isIdentity(int[] positions) {
        for (int i = 0; i < positions.length; i++) {
            if (positions[i] != i) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks required top-level reader positions against the current schema. An omitted projection
     * requires all reader fields, including all descendants of any selected ROW.
     */
    public static void validateReader(
            RowType reader, RowType current, @Nullable int[] requiredFields) {
        if (reader == current) {
            return;
        }
        int[] positions = sourceIndexes(current, reader, requiredFields);
        for (int i = 0; i < positions.length; i++) {
            DataField field =
                    reader.getFields().get(requiredFields == null ? i : requiredFields[i]);
            int index = positions[i];
            validateField(field, index < 0 ? null : current.getFields().get(index), true);
        }
    }

    /**
     * Checks selected IDs, including the identity and nullability of each ancestor of a nested
     * field. Selecting a child does not bind its siblings. A null selection binds all reader
     * fields.
     */
    public static void validateReaderById(
            RowType reader, RowType current, @Nullable int[] fieldIds) {
        if (fieldIds == null || idsMatchPositions(reader, fieldIds)) {
            validateReader(reader, current, fieldIds);
            return;
        }
        Set<Integer> remaining = new HashSet<>();
        for (int id : fieldIds) {
            remaining.add(id);
        }
        validateFields(reader, current, remaining);
        if (!remaining.isEmpty()) {
            throw unknownField(remaining.iterator().next());
        }
    }

    /**
     * Resolves reader field IDs to their enclosing top-level positions, retaining order and
     * duplicates. A null selection returns every top-level position.
     */
    public static int[] resolveFieldIds(RowType reader, @Nullable int[] fieldIds) {
        if (fieldIds == null) {
            int[] all = new int[reader.getFieldCount()];
            Arrays.setAll(all, i -> i);
            return all;
        }
        if (idsMatchPositions(reader, fieldIds)) {
            return fieldIds;
        }
        Map<Integer, Integer> positions = new HashMap<>();
        for (int i = 0; i < reader.getFieldCount(); i++) {
            addFieldPositions(reader.getFields().get(i), i, positions);
        }
        int[] fields = new int[fieldIds.length];
        for (int i = 0; i < fieldIds.length; i++) {
            Integer position = positions.get(fieldIds[i]);
            if (position == null) {
                throw unknownField(fieldIds[i]);
            }
            fields[i] = position;
        }
        return fields;
    }

    /** Returns the distinct, present writer positions in source order for a reader projection. */
    public static int[] physicalProjection(
            RowType writer, RowType reader, @Nullable int[] projectedFields) {
        BitSet selected = new BitSet(writer.getFieldCount());
        for (int source : sourceIndexes(writer, reader, projectedFields)) {
            if (source >= 0) {
                selected.set(source);
            }
        }
        return selected.stream().toArray();
    }

    /**
     * Compares stored and requested types, ignoring the outer nullability as in legacy log reads.
     * Nested IDs must still match even if the names and types are identical.
     */
    private static boolean hasSamePhysicalType(DataType stored, DataType target) {
        return DataTypeChecks.equalsWithFieldId(
                stored,
                stored.isNullable() == target.isNullable()
                        ? target
                        : target.copy(stored.isNullable()));
    }

    /**
     * Resolves the requested reader positions to writer positions by ID without checking types.
     * Missing fields map to -1. A null projection selects all fields in the reader schema.
     */
    private static int[] sourceIndexes(
            RowType writer, RowType reader, @Nullable int[] projectedFields) {
        // ADD LAST keeps the shared prefix in place. Check IDs before assuming the tail is absent.
        int common = Math.min(writer.getFieldCount(), reader.getFieldCount());
        Map<Integer, Integer> positions = null;
        for (int i = 0; i < common; i++) {
            if (writer.getFields().get(i).getFieldId() != reader.getFields().get(i).getFieldId()) {
                positions = positionsById(writer);
                break;
            }
        }
        int[] indexes =
                new int[projectedFields == null ? reader.getFieldCount() : projectedFields.length];
        for (int i = 0; i < indexes.length; i++) {
            int index = projectedFields == null ? i : projectedFields[i];
            indexes[i] =
                    positions == null
                            ? (index < common ? index : ProjectedRow.UNEXIST_MAPPING)
                            : positions.getOrDefault(
                                    reader.getFields().get(index).getFieldId(),
                                    ProjectedRow.UNEXIST_MAPPING);
        }
        return indexes;
    }

    // Flat, append-only tables usually assign each field its ordinal. Check only requested IDs.
    private static boolean idsMatchPositions(RowType reader, int[] fieldIds) {
        for (int id : fieldIds) {
            if (id < 0
                    || id >= reader.getFieldCount()
                    || reader.getFields().get(id).getFieldId() != id) {
                return false;
            }
        }
        return true;
    }

    private static Map<Integer, Integer> positionsById(RowType type) {
        Map<Integer, Integer> positions = new HashMap<>();
        for (int i = 0; i < type.getFieldCount(); i++) {
            positions.put(type.getFields().get(i).getFieldId(), i);
        }
        return positions;
    }

    private static void addFieldPositions(
            DataField field, int position, Map<Integer, Integer> positions) {
        positions.put(field.getFieldId(), position);
        if (field.getType() instanceof RowType) {
            for (DataField child : ((RowType) field.getType()).getFields()) {
                addFieldPositions(child, position, positions);
            }
        }
    }

    private static InvalidColumnProjectionException unknownField(int id) {
        return new InvalidColumnProjectionException("Unknown reader field ID " + id + ".");
    }

    private static boolean validateFields(
            RowType reader, @Nullable RowType current, Set<Integer> remaining) {
        int before = remaining.size();
        Map<Integer, Integer> positions = current == null ? null : positionsById(current);
        for (DataField field : reader.getFields()) {
            if (remaining.isEmpty()) {
                break;
            }
            boolean selected = remaining.remove(field.getFieldId());
            Integer index = positions == null ? null : positions.get(field.getFieldId());
            DataField actual = index == null ? null : current.getFields().get(index);
            boolean childSelected = false;
            if (field.getType() instanceof RowType && !remaining.isEmpty()) {
                RowType nested =
                        actual != null && actual.getType() instanceof RowType
                                ? (RowType) actual.getType()
                                : null;
                childSelected = validateFields((RowType) field.getType(), nested, remaining);
            }
            if (selected || childSelected) {
                validateField(field, actual, selected);
            }
        }
        return remaining.size() < before;
    }

    private static void validateField(
            DataField expected, @Nullable DataField actual, boolean wholeField) {
        if (actual == null
                || !expected.getName().equals(actual.getName())
                || expected.getType().isNullable() != actual.getType().isNullable()
                || (wholeField
                        && !DataTypeChecks.equalsWithFieldId(
                                expected.getType(), actual.getType()))) {
            throw new SchemaChangeException(
                    "Incompatible schema change for required field '"
                            + expected.getName()
                            + "' (ID "
                            + expected.getFieldId()
                            + "). Expected "
                            + expected.getType()
                            + ", found "
                            + (actual == null ? "no such field" : actual.asSummaryString())
                            + ".");
        }
    }

    private static final class Conversion {
        private final DataType stored;
        @Nullable private final SchemaMapping nested;

        private Conversion(DataType stored, @Nullable SchemaMapping nested) {
            this.stored = stored;
            this.nested = nested;
        }
    }

    /** Read with the stored physical type before widening. Unaccessed fields are never decoded. */
    private static final class ConvertingRow extends ProjectedRow {
        private final Conversion[] conversions;
        private final ProjectedRow[] nested;

        private ConvertingRow(int[] indexes, Conversion[] conversions) {
            super(indexes);
            this.conversions = conversions;
            nested = new ProjectedRow[indexes.length];
            for (int i = 0; i < conversions.length; i++) {
                if (conversions[i] != null && conversions[i].nested != null) {
                    nested[i] = conversions[i].nested.createOutputRow();
                }
            }
        }

        @Override
        public short getShort(int pos) {
            return conversions[pos] == null ? super.getShort(pos) : super.getByte(pos);
        }

        @Override
        public int getInt(int pos) {
            if (conversions[pos] == null) {
                return super.getInt(pos);
            }
            return conversions[pos].stored.is(DataTypeRoot.TINYINT)
                    ? super.getByte(pos)
                    : super.getShort(pos);
        }

        @Override
        public long getLong(int pos) {
            if (conversions[pos] == null) {
                return super.getLong(pos);
            }
            return conversions[pos].stored.is(DataTypeRoot.INTEGER)
                    ? super.getInt(pos)
                    : getInt(pos);
        }

        @Override
        public double getDouble(int pos) {
            return conversions[pos] == null ? super.getDouble(pos) : super.getFloat(pos);
        }

        @Override
        public Decimal getDecimal(int pos, int precision, int scale) {
            if (conversions[pos] == null) {
                return super.getDecimal(pos, precision, scale);
            }
            DecimalType source = (DecimalType) conversions[pos].stored;
            Decimal value = super.getDecimal(pos, source.getPrecision(), source.getScale());
            return Decimal.fromBigDecimal(value.toBigDecimal(), precision, scale);
        }

        @Override
        public InternalRow getRow(int pos, int numFields) {
            if (nested[pos] == null) {
                return super.getRow(pos, numFields);
            }
            int count = ((RowType) conversions[pos].stored).getFieldCount();
            return nested[pos].replaceRow(super.getRow(pos, count));
        }
    }
}
