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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.client.table.BucketCalculator;
import org.apache.fluss.client.write.WriteFormat;
import org.apache.fluss.client.write.WriteRecord;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.SchemaUtil;

import javax.annotation.Nullable;

import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** The writer to write data to the primary key table. */
class UpsertWriterImpl extends AbstractTableWriter implements UpsertWriter {

    private final TableInfo tableInfo;
    private final KeyEncoder primaryKeyEncoder;
    private final @Nullable int[] targetColumns;
    private final BucketCalculator bucketCalculator;

    private final KvFormat kvFormat;
    private final WriteFormat writeFormat;
    private final RowEncoder rowEncoder;
    private final FieldGetter[] fieldGetters;

    /** The merge mode for this writer. This controls how the server handles data merging. */
    private final MergeMode mergeMode;

    /** Whether this table supports retract (only AGGREGATION merge engine). */
    private final boolean supportsRetract;

    private final boolean conditionalDeleteEnabled;
    private volatile boolean emitMutationType;

    UpsertWriterImpl(
            TablePath tablePath,
            TableInfo tableInfo,
            @Nullable int[] partialUpdateColumns,
            WriterClient writerClient,
            MergeMode mergeMode) {
        super(tablePath, tableInfo, writerClient);
        RowType rowType = tableInfo.getRowType();
        sanityCheck(tableInfo.getSchema(), partialUpdateColumns);

        this.targetColumns = partialUpdateColumns;
        // encode primary key using physical primary key
        this.primaryKeyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        this.bucketCalculator = BucketCalculator.forPrimaryKeyRow(tableInfo, primaryKeyEncoder);

        this.kvFormat = tableInfo.getTableConfig().getKvFormat();
        this.writeFormat = WriteFormat.fromKvFormat(this.kvFormat);
        this.rowEncoder = RowEncoder.create(kvFormat, rowType);
        this.fieldGetters = InternalRow.createFieldGetters(rowType);

        this.tableInfo = tableInfo;
        this.mergeMode = mergeMode;
        this.conditionalDeleteEnabled =
                mergeMode == MergeMode.DEFAULT
                        && targetsAnySequenceGroup(tableInfo.getSchema(), targetColumns);
        this.supportsRetract =
                tableInfo
                        .getTableConfig()
                        .getMergeEngineType()
                        .filter(t -> t == MergeEngineType.AGGREGATION)
                        .isPresent();
    }

    boolean isConditionalDeleteEnabled() {
        return conditionalDeleteEnabled;
    }

    private static boolean targetsAnySequenceGroup(Schema schema, @Nullable int[] targetColumns) {
        if (targetColumns == null) {
            return !schema.getSequenceGroups().isEmpty();
        }
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            int firstSequence =
                    schema.getRowType().getFieldIndex(group.getSequenceColumnNames().get(0));
            for (int target : targetColumns) {
                if (target == firstSequence) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void sanityCheck(Schema schema, @Nullable int[] targetColumns) {
        RowType rowType = schema.getRowType();
        List<String> primaryKeys = schema.getPrimaryKeyColumnNames();
        List<String> autoIncrementColumnNames = schema.getAutoIncrementColumnNames();
        // skip check when target columns is null
        if (targetColumns == null) {
            if (!autoIncrementColumnNames.isEmpty()) {
                throw new IllegalArgumentException(
                        String.format(
                                "This table has auto increment column %s. "
                                        + "Explicitly specifying values for an auto increment column is not allowed. "
                                        + "Please specify non-auto-increment columns as target columns using partialUpdate first.",
                                autoIncrementColumnNames));
            }
            return;
        }
        BitSet targetColumnsSet = new BitSet();
        for (int targetColumnIndex : targetColumns) {
            targetColumnsSet.set(targetColumnIndex);
        }

        BitSet pkColumnSet = new BitSet();
        // check the target columns contains the primary key
        for (String key : primaryKeys) {
            int pkIndex = rowType.getFieldIndex(key);
            if (!targetColumnsSet.get(pkIndex)) {
                throw new IllegalArgumentException(
                        String.format(
                                "The target write columns %s must contain the primary key columns %s.",
                                rowType.project(targetColumns).getFieldNames(), primaryKeys));
            }
            pkColumnSet.set(pkIndex);
        }

        Schema.SequenceGroup incomplete =
                SchemaUtil.findIncompleteSequenceGroup(schema, targetColumnsSet);
        if (incomplete != null) {
            throw new IllegalArgumentException(
                    String.format(
                            "The target write columns must cover the sequence group ordered by %s entirely or not at all.",
                            incomplete.getSequenceColumnNames()));
        }

        BitSet autoIncrementColumnSet = new BitSet();
        // explicitly specifying values for an auto increment column is not allowed
        for (String autoIncrementColumnName : autoIncrementColumnNames) {
            int autoIncrementColumnIndex = rowType.getFieldIndex(autoIncrementColumnName);
            if (targetColumnsSet.get(autoIncrementColumnIndex)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Explicitly specifying values for the auto increment column %s is not allowed.",
                                autoIncrementColumnName));
            }
            autoIncrementColumnSet.set(autoIncrementColumnIndex);
        }

        // check the columns not in targetColumns should be nullable
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            // column not in primary key and not in auto increment column
            if (!pkColumnSet.get(i) && !autoIncrementColumnSet.get(i)) {
                // the column should be nullable
                if (!rowType.getTypeAt(i).isNullable()) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Partial Update requires all columns except primary key to be nullable, but column %s is NOT NULL.",
                                    rowType.getFieldNames().get(i)));
                }
            }
        }
    }

    /**
     * Inserts row into Fluss table if they do not already exist, or updates them if they do exist.
     *
     * @param row the row to upsert.
     * @return A {@link CompletableFuture} that returns upsert result with bucket and offset info.
     */
    @Override
    public CompletableFuture<UpsertResult> upsert(InternalRow row) {
        checkFieldCount(row);
        byte[] key = primaryKeyEncoder.encodeKey(row);
        byte[] bucketKey = bucketCalculator.encodeKey(row, key);
        BinaryRow encodedRow = encodeRow(row);
        WriteRecord record =
                emitMutationType
                        ? WriteRecord.forMutation(
                                MutationType.UPSERT,
                                tableInfo,
                                getPhysicalPath(row),
                                encodedRow,
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode)
                        : WriteRecord.forUpsert(
                                tableInfo,
                                getPhysicalPath(row),
                                encodedRow,
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode);
        return sendWithResult(record, UpsertResult::new);
    }

    /**
     * Delete certain row by the input row in Fluss table, the input row must contain the primary
     * key.
     *
     * @param row the row to delete.
     * @return A {@link CompletableFuture} that returns delete result with bucket and offset info.
     */
    @Override
    public CompletableFuture<DeleteResult> delete(InternalRow row) {
        checkFieldCount(row);
        byte[] key = primaryKeyEncoder.encodeKey(row);
        byte[] bucketKey = bucketCalculator.encodeKey(row, key);
        WriteRecord record =
                (conditionalDeleteEnabled || emitMutationType)
                        ? WriteRecord.forMutation(
                                MutationType.DELETE,
                                tableInfo,
                                getPhysicalPath(row),
                                conditionalDeleteEnabled ? encodeRow(row) : null,
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode)
                        : WriteRecord.forDelete(
                                tableInfo,
                                getPhysicalPath(row),
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode);
        if (conditionalDeleteEnabled) {
            emitMutationType = true;
        }
        return sendWithResult(record, DeleteResult::new);
    }

    @Override
    public CompletableFuture<RetractResult> retract(InternalRow row) {
        if (!supportsRetract) {
            throw new IllegalStateException(
                    "retract() is only supported for tables with AGGREGATION merge engine. "
                            + "Table: "
                            + tablePath);
        }
        if (mergeMode != MergeMode.DEFAULT) {
            throw new IllegalStateException(
                    "RETRACT cannot be applied in " + mergeMode + " merge mode.");
        }
        checkIdempotenceEnabledForRetract(writerClient);
        checkFieldCount(row);
        byte[] key = primaryKeyEncoder.encodeKey(row);
        byte[] bucketKey = bucketCalculator.encodeKey(row, key);
        WriteRecord record =
                WriteRecord.forRetract(
                        tableInfo,
                        getPhysicalPath(row),
                        encodeRow(row),
                        key,
                        bucketKey,
                        writeFormat,
                        targetColumns,
                        mergeMode);
        emitMutationType = true;
        return sendWithResult(record, RetractResult::new);
    }

    private static void checkIdempotenceEnabledForRetract(WriterClient writerClient) {
        // Retract is not idempotent (a duplicated retract subtracts twice), so it must not be
        // used when the idempotent writer is disabled: retries could silently corrupt the
        // aggregated value without server-side batch deduplication.
        if (!writerClient.isIdempotenceEnabled()) {
            throw new IllegalStateException(
                    "RETRACT requires the idempotent writer to be enabled, because retract is "
                            + "not idempotent and relies on server-side batch deduplication for "
                            + "retry correctness. Please enable 'client.writer.enable-idempotence'.");
        }
    }

    private BinaryRow encodeRow(InternalRow row) {
        if (kvFormat == KvFormat.INDEXED && row instanceof IndexedRow) {
            return (IndexedRow) row;
        } else if (kvFormat == KvFormat.COMPACTED && row instanceof CompactedRow) {
            return (CompactedRow) row;
        }

        // encode the row to target format
        rowEncoder.startNewRow();
        for (int i = 0; i < fieldCount; i++) {
            rowEncoder.encodeField(i, fieldGetters[i].getFieldOrNull(row));
        }
        return rowEncoder.finishRow();
    }
}
