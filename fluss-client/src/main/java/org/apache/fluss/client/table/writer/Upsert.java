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
import org.apache.fluss.rpc.protocol.MergeMode;

import javax.annotation.Nullable;

/**
 * Used to configure and create {@link UpsertWriter} to upsert and delete data to a Primary Key
 * Table.
 *
 * <p>{@link Upsert} objects are immutable and can be shared between threads. Refinement methods,
 * like {@link #partialUpdate(int[])} and {@link #mergeMode(MergeMode)}, create new Upsert
 * instances.
 *
 * @since 0.6
 */
@PublicEvolving
public interface Upsert {

    /**
     * Apply partial update columns and returns a new Upsert instance.
     *
     * <p>For upsert operations, only the specified columns will be updated and other columns will
     * remain unchanged if the row exists or set to null if the row doesn't exist.
     *
     * <p>When targeting sequence groups in {@link MergeMode#DEFAULT}, {@link UpsertWriter#delete}
     * compares the input sequences and clears accepted groups while retaining their sequences, or
     * removes the row if configured. Otherwise, subject to {@code table.delete.behavior}, deletes
     * unconditionally clear the specified non-key columns and remove the row if all non-key columns
     * are then null.
     *
     * <p>Note: The specified columns must contain all columns of primary key, and all columns
     * except primary key should be nullable.
     *
     * @param targetColumns the column indexes to partial update
     */
    Upsert partialUpdate(@Nullable int[] targetColumns);

    /**
     * @see #partialUpdate(int[]) for more details.
     * @param targetColumnNames the column names to partial update
     */
    Upsert partialUpdate(String... targetColumnNames);

    /**
     * Specify merge mode for the UpsertWriter and returns a new Upsert instance.
     *
     * <p>This method controls how the created UpsertWriter handles data merging for tables with a
     * configured merge engine or sequence groups:
     *
     * <ul>
     *   <li>{@link MergeMode#DEFAULT} (default): Data is merged through the server-side merge
     *       engine. The behavior depends on the configured merge engine type:
     *       <ul>
     *         <li>For the default merge engine with sequence groups: compares sequences on upserts
     *             and conditional deletes.
     *         <li>For aggregation merge engine: applies aggregation functions (e.g., SUM, MAX,
     *             MIN).
     *         <li>For first-row merge engine: retains the first observed row.
     *         <li>For versioned merge engine: keeps the row with the highest version.
     *       </ul>
     *   <li>{@link MergeMode#OVERWRITE}: Data directly overwrites values, bypassing the merge
     *       engine. On default merge engine tables with sequence groups, it bypasses sequence
     *       comparisons and makes deletes unconditional, subject to {@code table.delete.behavior}.
     *       It cannot be used with {@code table.upsert.skip-unchanged} enabled.
     * </ul>
     *
     * <p>Example usage:
     *
     * <pre>{@code
     * // Default merge mode
     * UpsertWriter normalWriter = table.newUpsert()
     *     .mergeMode(MergeMode.DEFAULT)
     *     .createWriter();
     *
     * // Overwrite mode for undo recovery
     * UpsertWriter undoWriter = table.newUpsert()
     *     .mergeMode(MergeMode.OVERWRITE)
     *     .createWriter();
     * }</pre>
     *
     * @param mode the merge mode
     * @return a new Upsert instance with the specified merge mode
     * @since 0.9
     */
    Upsert mergeMode(MergeMode mode);

    /**
     * Create a new {@link UpsertWriter} using {@code InternalRow} with the optional {@link
     * #partialUpdate(String...)} and {@link #mergeMode(MergeMode)} information to upsert, retract,
     * and delete data in a Primary Key Table.
     */
    UpsertWriter createWriter();

    /** Create a new typed {@link UpsertWriter} to write POJOs directly. */
    <T> TypedUpsertWriter<T> createTypedWriter(Class<T> pojoClass);
}
