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

package org.apache.fluss.server.kv.partialupdate;

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.InvalidTargetColumnException;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.InternalRowUtils;
import org.apache.fluss.utils.InternalRowUtils.FieldComparator;
import org.apache.fluss.utils.SchemaUtil;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Merges partial rows and arbitrates sequence groups on partial or full writes. */
@NotThreadSafe
public class PartialUpdater {

    private static final ResolvedSequenceGroup[] EMPTY_SEQUENCE_GROUPS =
            new ResolvedSequenceGroup[0];

    private final short targetSchemaId;
    private final InternalRow.FieldGetter[] flussFieldGetters;

    private final RowEncoder rowEncoder;

    private final BitSet requestedColumns = new BitSet();
    private final boolean fullRow;
    private final BitSet primaryKeyCols = new BitSet();
    private final BitSet sequenceCols = new BitSet();
    private final BitSet sequenceGroupCols = new BitSet();
    private final boolean updatePrimaryKeyOnly;
    private final RowType rowType;
    private final DataType[] fieldDataTypes;
    private final ResolvedSequenceGroup[] sequenceGroups;
    private final BitSet filteredTargets;

    /** Creates an updater for the target columns, or the full row for null targets. */
    public PartialUpdater(
            KvFormat kvFormat,
            short schemaId,
            Schema schema,
            @Nullable int[] targetColumns,
            boolean enforceSequenceGroups) {
        this.targetSchemaId = schemaId;
        this.rowType = schema.getRowType();
        this.fieldDataTypes = rowType.getChildren().toArray(new DataType[0]);
        for (int pkIndex : schema.getPrimaryKeyIndexes()) {
            primaryKeyCols.set(pkIndex);
        }
        fullRow = targetColumns == null;
        if (targetColumns == null) {
            requestedColumns.set(0, fieldDataTypes.length);
        } else {
            for (int targetColumn : targetColumns) {
                requestedColumns.set(targetColumn);
            }
            sanityCheck(schema, targetColumns, enforceSequenceGroups);
        }
        updatePrimaryKeyOnly = requestedColumns.equals(primaryKeyCols);
        flussFieldGetters = InternalRow.createFieldGetters(rowType);
        sequenceGroups =
                enforceSequenceGroups ? resolveSequenceGroups(schema) : EMPTY_SEQUENCE_GROUPS;
        filteredTargets = sequenceGroups.length == 0 ? null : new BitSet(fieldDataTypes.length);
        this.rowEncoder = RowEncoder.create(kvFormat, fieldDataTypes);
    }

    private void sanityCheck(Schema schema, int[] targetColumns, boolean enforceSequenceGroups) {
        // check the target columns contains the primary key
        for (int pkIndex : schema.getPrimaryKeyIndexes()) {
            if (!requestedColumns.get(pkIndex)) {
                throw new InvalidTargetColumnException(
                        String.format(
                                "The target write columns %s must contain the primary key columns %s.",
                                schema.getColumnNames(targetColumns),
                                schema.getColumnNames(schema.getPrimaryKeyIndexes())));
            }
        }

        if (enforceSequenceGroups) {
            Schema.SequenceGroup incomplete =
                    SchemaUtil.findIncompleteSequenceGroup(schema, requestedColumns);
            if (incomplete != null) {
                throw new InvalidTargetColumnException(
                        String.format(
                                "The target write columns must cover the sequence group '%s' (ordered by %s) entirely or not at all.",
                                incomplete.getName(), incomplete.getSequenceColumnNames()));
            }
        }

        for (int i = 0; i < fieldDataTypes.length; i++) {
            // the columns not in primary key should be nullable
            if (!primaryKeyCols.get(i)) {
                if (!fieldDataTypes[i].isNullable()) {
                    throw new InvalidTargetColumnException(
                            String.format(
                                    "Partial Update requires all columns except primary key to be nullable, but column %s is NOT NULL.",
                                    rowType.getFields().get(i).getName()));
                }
            }
        }
    }

    private ResolvedSequenceGroup[] resolveSequenceGroups(Schema schema) {
        List<ResolvedSequenceGroup> groups = new ArrayList<>();
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            int[] sequenceFields = schema.getColumnIndexes(group.getSequenceColumnNames());
            if (requestedColumns.get(sequenceFields[0])) {
                for (int field : sequenceFields) {
                    sequenceCols.set(field);
                }
                ResolvedSequenceGroup resolved =
                        new ResolvedSequenceGroup(
                                fieldDataTypes,
                                sequenceFields,
                                schema.getColumnIndexes(
                                        SchemaUtil.resolveProtectedColumnNames(schema, group)),
                                group.isRemoveRecordOnDelete());
                groups.add(resolved);
                sequenceGroupCols.or(resolved.members);
            }
        }
        return groups.toArray(new ResolvedSequenceGroup[0]);
    }

    /**
     * Merges the incoming value into the targeted columns. Returns the original value for a no-op,
     * including null when filtering leaves only the primary key on a first write.
     */
    @Nullable
    public BinaryValue updateRow(@Nullable BinaryValue oldValue, BinaryValue incomingValue) {
        if (updatePrimaryKeyOnly && oldValue != null) {
            return oldValue;
        }

        BinaryRow oldRow = oldValue == null ? null : oldValue.row;
        BitSet targets = filterRejectedGroups(oldRow, incomingValue.row);
        if (targets == null) {
            if (fullRow) {
                return incomingValue;
            }
            targets = requestedColumns;
        } else if (targets.equals(primaryKeyCols)) {
            // An explicit PK-only write can still insert a row. Only filtering can cancel it.
            return oldValue;
        }

        rowEncoder.startNewRow();
        for (int i = 0; i < fieldDataTypes.length; i++) {
            InternalRow source = targets.get(i) ? incomingValue.row : oldRow;
            if (source == null || i >= source.getFieldCount()) {
                rowEncoder.encodeField(i, null);
            } else {
                rowEncoder.encodeField(i, flussFieldGetters[i].getFieldOrNull(source));
            }
        }
        return new BinaryValue(targetSchemaId, rowEncoder.finishRow());
    }

    /** Returns the remaining targets, or null if no group rejected the update. */
    @Nullable
    private BitSet filterRejectedGroups(@Nullable InternalRow oldRow, InternalRow incomingRow) {
        BitSet targets = null;
        for (ResolvedSequenceGroup group : sequenceGroups) {
            if (group.acceptsIncoming(oldRow, incomingRow)) {
                continue;
            }
            if (targets == null) {
                filteredTargets.clear();
                filteredTargets.or(requestedColumns);
                targets = filteredTargets;
            }
            targets.andNot(group.members);
        }
        return targets;
    }

    /** Deletes the requested columns regardless of which groups accepted the last update. */
    public @Nullable BinaryValue deleteRow(BinaryValue value) {
        if (fullRow || isFieldsNull(value.row, requestedColumns)) {
            return null;
        } else {
            rowEncoder.startNewRow();
            // write each field
            for (int i = 0; i < fieldDataTypes.length; i++) {
                // neither in target columns not primary key columns,
                // write null value,
                if (!primaryKeyCols.get(i) && requestedColumns.get(i)) {
                    rowEncoder.encodeField(i, null);
                } else {
                    // use the old row value, the old row may be old schema with fewer fields,
                    // in this case, the missing fields will be set to null
                    if (value.row.getFieldCount() < i + 1) {
                        rowEncoder.encodeField(i, null);
                    } else {
                        rowEncoder.encodeField(i, flussFieldGetters[i].getFieldOrNull(value.row));
                    }
                }
            }
            return new BinaryValue(targetSchemaId, rowEncoder.finishRow());
        }
    }

    /** Returns whether this updater applies sequence groups. */
    public boolean hasSequenceGroups() {
        return sequenceGroups.length > 0;
    }

    /** Clears accepted targets, retaining incoming sequences to block stale writes. */
    public @Nullable BinaryValue conditionalDeleteRow(
            BinaryValue oldValue, BinaryValue deleteValue) {
        checkState(hasSequenceGroups(), "Conditional deletes require sequence groups.");
        validateDeleteSequences(deleteValue.row);
        BitSet targets = sequenceGroupCols;
        for (ResolvedSequenceGroup group : sequenceGroups) {
            if (group.acceptsIncoming(oldValue.row, deleteValue.row)) {
                if (group.removeRecordOnDelete) {
                    return null;
                }
                continue;
            }
            if (targets == sequenceGroupCols) {
                filteredTargets.clear();
                filteredTargets.or(sequenceGroupCols);
                targets = filteredTargets;
            }
            targets.andNot(group.members);
        }
        if (targets.isEmpty()) {
            return oldValue;
        }

        rowEncoder.startNewRow();
        for (int i = 0; i < fieldDataTypes.length; i++) {
            InternalRow source = oldValue.row;
            if (targets.get(i)) {
                source = sequenceCols.get(i) ? deleteValue.row : null;
                if (source == null && !fieldDataTypes[i].isNullable()) {
                    throw new InvalidKvMutationException(
                            String.format(
                                    "Cannot clear NOT NULL column '%s' during a conditional delete; make the column nullable or enable remove-record-on-delete.",
                                    rowType.getFields().get(i).getName()));
                }
            }
            rowEncoder.encodeField(
                    i,
                    source == null || i >= source.getFieldCount()
                            ? null
                            : flussFieldGetters[i].getFieldOrNull(source));
        }
        return new BinaryValue(targetSchemaId, rowEncoder.finishRow());
    }

    private void validateDeleteSequences(InternalRow row) {
        for (int i = sequenceCols.nextSetBit(0); i >= 0; i = sequenceCols.nextSetBit(i + 1)) {
            if (!fieldDataTypes[i].isNullable() && isMissingOrNull(row, i)) {
                throw new InvalidKvMutationException(
                        String.format(
                                "Sequence column '%s' must not be null during a conditional delete.",
                                rowType.getFields().get(i).getName()));
            }
        }
    }

    private boolean isFieldsNull(InternalRow internalRow, BitSet excludeColumns) {
        for (int i = 0; i < internalRow.getFieldCount(); i++) {
            // not in exclude columns and is not null
            if (!excludeColumns.get(i) && !internalRow.isNullAt(i)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isMissingOrNull(@Nullable InternalRow row, int field) {
        return row == null || field >= row.getFieldCount() || row.isNullAt(field);
    }

    private static final class ResolvedSequenceGroup {
        private final int[] sequenceFields;
        private final boolean removeRecordOnDelete;
        private final FieldComparator[] comparators;
        private final BitSet members = new BitSet();

        private ResolvedSequenceGroup(
                DataType[] fieldDataTypes,
                int[] sequenceFields,
                int[] protectedFields,
                boolean removeRecordOnDelete) {
            this.removeRecordOnDelete = removeRecordOnDelete;
            this.sequenceFields = sequenceFields;
            comparators = new FieldComparator[sequenceFields.length];
            for (int i = 0; i < sequenceFields.length; i++) {
                int field = sequenceFields[i];
                comparators[i] =
                        InternalRowUtils.createFieldComparator(fieldDataTypes[field], field);
                members.set(field);
            }
            for (int field : protectedFields) {
                members.set(field);
            }
        }

        private boolean acceptsIncoming(@Nullable InternalRow oldRow, InternalRow incomingRow) {
            boolean hasNonNullSequence = false;
            for (int i = 0; i < sequenceFields.length; i++) {
                int field = sequenceFields[i];
                boolean storedMissing = isMissingOrNull(oldRow, field);
                if (isMissingOrNull(incomingRow, field)) {
                    if (!storedMissing) {
                        return false;
                    }
                    continue;
                }
                hasNonNullSequence = true;
                if (storedMissing) {
                    return true;
                }
                int comparison = comparators[i].compare(incomingRow, oldRow);
                if (comparison != 0) {
                    return comparison > 0;
                }
            }
            // Equal sequences advance unless every component is null.
            return hasNonNullSequence;
        }
    }
}
