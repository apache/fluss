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

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.protocol.MergeMode;

import java.util.concurrent.CompletableFuture;

/**
 * The writer to write data to the primary key table.
 *
 * @since 0.2
 */
@PublicEvolving
public interface UpsertWriter extends TableWriter {

    /**
     * Inserts a record into Fluss table if it does not already exist, or updates it if it does.
     *
     * @param record the record to upsert.
     * @return A {@link CompletableFuture} that always returns upsert result when complete normally.
     */
    CompletableFuture<UpsertResult> upsert(InternalRow record);

    /**
     * Applies field-level aggregation retraction to the supplied input contribution. The row must
     * contain the primary key fields and the aggregation values to retract.
     *
     * <p>Each target field applies its aggregate function's retract rule. SUM subtracts the input
     * (or negates it when the accumulator is null). PRODUCT divides using the numeric type's
     * division rules; a null accumulator remains null. COLLECT removes matching occurrences, while
     * MERGE_MAP removes entries by key without restoring overwritten values. Their best-effort
     * rules do not remember retracts received before the contribution. LAST_VALUE clears the field,
     * and LAST_VALUE_IGNORE_NULLS (the default aggregate function) clears it on a non-null input
     * while preserving the current value on a null input; neither restores earlier values.
     * Retraction also applies to keys without a current row. Zero and all-null aggregate fields do
     * not delete the record. Primary keys and non-target fields are preserved. Use {@link
     * #delete(InternalRow)} to request deletion instead. Fields configured with {@link
     * org.apache.fluss.metadata.AggFunction#withIgnoreRetract(boolean)
     * AggFunction.withIgnoreRetract(true)} (or {@code fields.<column>.ignore-retract=true} in Flink
     * SQL) keep their accumulators. This explicit API is independent of {@code
     * table.delete.behavior} and Flink's sink opt-in.
     *
     * <p>RETRACT requires the default merge mode. OVERWRITE bypasses aggregation and rejects
     * retract calls before enqueueing the write.
     *
     * <p>When removing a previously added contribution, use its original primary key and input
     * values for the target fields being retracted. Upstream lookup joins and non-deterministic
     * expressions must preserve those values for retraction. A key-changing update retracts the old
     * key's contribution and upserts the new key's contribution.
     *
     * <p>Writes from the same writer to the same bucket are applied in order. Each retract is
     * applied independently of adjacent writes. Atomicity is not provided across separate requests.
     *
     * <p>An arithmetic failure, such as integer or decimal division by zero or non-terminating
     * decimal division, rejects the write batch. The error identifies the field, aggregation
     * function, table bucket and encoded primary key.
     *
     * <p><b>Retract is NOT idempotent.</b> Applying the same retract twice subtracts the
     * contribution twice (e.g., for SUM). Correctness under retries relies on the server-side
     * writer batch deduplication, therefore retract requires {@code
     * client.writer.enable-idempotence} to be enabled (the default) and implementations must reject
     * retract when it is disabled. Note that deduplication is scoped to a single writer session: if
     * the application itself resends a retract after a restart (a new writer id), the server cannot
     * detect the duplicate. Callers that need exactly-once semantics across restarts must handle it
     * externally (e.g., the Flink connector restores checkpoint state via undo recovery before
     * replaying).
     *
     * @param record the input contribution to retract, including primary key fields
     * @return a future with the retract result, or one that completes exceptionally with {@link
     *     org.apache.fluss.exception.InvalidKvMutationException} on server-side retract validation
     *     or arithmetic failure
     * @throws IllegalStateException if the table does not use the AGGREGATION merge engine, the
     *     writer uses OVERWRITE merge mode, or writer idempotence is disabled
     * @throws IllegalArgumentException if the record's field count does not match the writer schema
     * @since 1.1
     */
    CompletableFuture<RetractResult> retract(InternalRow record);

    /**
     * Delete a certain record from the Fluss table. The input must contain the primary key fields.
     * When targeting sequence groups in {@link MergeMode#DEFAULT}, the delete compares the input
     * sequences and clears accepted groups while retaining their sequences, or removes the record
     * if configured. Otherwise, deletes are unconditional: full writes remove the record and
     * partial writes clear the target value fields. The configured table delete behavior determines
     * whether deletion is allowed. Non-key values in the input are not used as aggregation
     * contributions; use {@link #retract(InternalRow)} for field-level retraction.
     *
     * @param record the record to delete.
     * @return A future containing the delete result.
     */
    CompletableFuture<DeleteResult> delete(InternalRow record);
}
