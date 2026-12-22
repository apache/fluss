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
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.decode.FixedSchemaDecoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.rpc.protocol.ReturnMode;
import org.apache.fluss.rpc.protocol.WriteStatus;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ExceptionUtils;

import javax.annotation.Nullable;

import java.util.BitSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;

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

    private final ReturnMode returnMode;
    private final SchemaGetter schemaGetter;
    private final Set<CompletableFuture<?>> pendingDecodes = ConcurrentHashMap.newKeySet();
    private final @Nullable ConcurrentMap<Short, FixedSchemaDecoder> decoders;

    /** Whether this table supports retract (only AGGREGATION merge engine). */
    private final boolean supportsRetract;

    private volatile boolean emitMutationType;

    UpsertWriterImpl(
            TablePath tablePath,
            TableInfo tableInfo,
            @Nullable int[] partialUpdateColumns,
            WriterClient writerClient,
            MergeMode mergeMode,
            SchemaGetter schemaGetter,
            ReturnMode returnMode) {
        super(tablePath, tableInfo, writerClient);
        RowType rowType = tableInfo.getRowType();
        sanityCheck(
                rowType,
                tableInfo.getPrimaryKeys(),
                tableInfo.getSchema().getAutoIncrementColumnNames(),
                partialUpdateColumns);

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
        this.returnMode = returnMode;
        this.schemaGetter = schemaGetter;
        if (returnMode.includesRow()) {
            decoders = new ConcurrentHashMap<>();
            decoders.put(
                    (short) tableInfo.getSchemaId(),
                    new FixedSchemaDecoder(kvFormat, tableInfo.getSchema()));
        } else {
            decoders = null;
        }
        this.writeFormat = WriteFormat.fromKvFormat(this.kvFormat);
        this.rowEncoder = RowEncoder.create(kvFormat, rowType);
        this.fieldGetters = InternalRow.createFieldGetters(rowType);

        this.tableInfo = tableInfo;
        this.mergeMode = mergeMode;
        this.supportsRetract =
                tableInfo
                        .getTableConfig()
                        .getMergeEngineType()
                        .filter(t -> t == MergeEngineType.AGGREGATION)
                        .isPresent();
    }

    private static void sanityCheck(
            RowType rowType,
            List<String> primaryKeys,
            List<String> autoIncrementColumnNames,
            @Nullable int[] targetColumns) {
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
                                mergeMode,
                                returnMode)
                        : WriteRecord.forUpsert(
                                tableInfo,
                                getPhysicalPath(row),
                                encodedRow,
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode,
                                returnMode);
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
                emitMutationType
                        ? WriteRecord.forMutation(
                                MutationType.DELETE,
                                tableInfo,
                                getPhysicalPath(row),
                                null,
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode,
                                returnMode)
                        : WriteRecord.forDelete(
                                tableInfo,
                                getPhysicalPath(row),
                                key,
                                bucketKey,
                                writeFormat,
                                targetColumns,
                                mergeMode,
                                returnMode);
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
                        mergeMode,
                        returnMode);
        emitMutationType = true;
        return sendWithResult(record, RetractResult::new);
    }

    /** Waits for acknowledgements and any outstanding schema lookups for returned rows. */
    @Override
    public void flush() {
        super.flush();
        for (CompletableFuture<?> pending : pendingDecodes) {
            try {
                pending.get();
            } catch (ExecutionException | CancellationException ignored) {
                // Failure is already propagated to the caller's returned future.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlussRuntimeException(
                        "Flush interrupted while waiting for returned row decoding", e);
            }
        }
    }

    private <T> CompletableFuture<T> sendWithResult(WriteRecord record, ResultFactory<T> factory) {
        CompletableFuture<T> future = new CompletableFuture<>();
        writerClient.send(
                record,
                (bucket, offset, rowResult, error) -> {
                    if (error != null) {
                        future.completeExceptionally(
                                ExceptionUtils.stripCompletionException(error));
                        return;
                    }
                    if (rowResult == null) {
                        future.complete(factory.create(bucket, offset, null));
                        return;
                    }
                    try {
                        WriteStatus status = rowResult.getStatus();
                        byte[] oldRow = rowResult.getOldRow();
                        byte[] newRow = rowResult.getNewRow();
                        if (oldRow == null && newRow == null) {
                            future.complete(
                                    factory.create(
                                            bucket, offset, RowChange.of(status, null, null)));
                            return;
                        }
                        MemorySegment before = oldRow == null ? null : MemorySegment.wrap(oldRow);
                        MemorySegment after = newRow == null ? null : MemorySegment.wrap(newRow);
                        FixedSchemaDecoder oldDecoder = cachedDecoder(before);
                        FixedSchemaDecoder newDecoder = cachedDecoder(after);
                        if ((before == null || oldDecoder != null)
                                && (after == null || newDecoder != null)) {
                            future.complete(
                                    factory.create(
                                            bucket,
                                            offset,
                                            RowChange.of(
                                                    status,
                                                    before == null
                                                            ? null
                                                            : oldDecoder.decode(before),
                                                    after == null
                                                            ? null
                                                            : newDecoder.decode(after))));
                            return;
                        }
                        pendingDecodes.add(future);
                        future.whenComplete((result, failure) -> pendingDecodes.remove(future));
                        decodeRowAsync(before, oldDecoder)
                                .thenCombine(
                                        decodeRowAsync(after, newDecoder),
                                        (oldValue, newValue) ->
                                                factory.create(
                                                        bucket,
                                                        offset,
                                                        RowChange.of(status, oldValue, newValue)))
                                .whenComplete(
                                        (result, failure) -> {
                                            if (failure == null) {
                                                future.complete(result);
                                            } else {
                                                future.completeExceptionally(
                                                        ExceptionUtils.stripCompletionException(
                                                                failure));
                                            }
                                        });
                    } catch (Throwable failure) {
                        future.completeExceptionally(
                                ExceptionUtils.stripCompletionException(failure));
                    }
                });
        return future;
    }

    private @Nullable FixedSchemaDecoder cachedDecoder(@Nullable MemorySegment value) {
        return value == null ? null : decoders.get(KvValueLayout.PLAIN.readSchemaId(value));
    }

    private CompletableFuture<InternalRow> decodeRowAsync(
            @Nullable MemorySegment value, @Nullable FixedSchemaDecoder decoder) {
        if (value == null || decoder != null) {
            return CompletableFuture.completedFuture(value == null ? null : decoder.decode(value));
        }
        short schemaId = KvValueLayout.PLAIN.readSchemaId(value);
        return schemaGetter
                .getSchemaInfoAsync(schemaId)
                .thenApply(
                        info ->
                                decoders.computeIfAbsent(
                                        schemaId,
                                        ignored ->
                                                new FixedSchemaDecoder(
                                                        kvFormat,
                                                        info.getSchema(),
                                                        tableInfo.getSchema())))
                .thenApply(resolved -> resolved.decode(value));
    }

    @FunctionalInterface
    private interface ResultFactory<T> {
        T create(@Nullable TableBucket bucket, long logEndOffset, @Nullable RowChange rowChange);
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
