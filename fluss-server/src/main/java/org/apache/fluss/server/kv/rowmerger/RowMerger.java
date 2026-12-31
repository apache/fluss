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

package org.apache.fluss.server.kv.rowmerger;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.BinaryValue;

import javax.annotation.Nullable;

import java.util.Optional;

/** A merging interface defines how to merge a new row with existing row. */
public interface RowMerger {

    /** Error returned when a merge engine has no contribution removal semantics. */
    static InvalidKvMutationException unsupportedRetract() {
        return new InvalidKvMutationException(
                "RETRACT requires an aggregation merge engine in MergeMode.DEFAULT.");
    }

    /** Returns the exception thrown when conditional delete is unsupported. */
    static InvalidKvMutationException unsupportedConditionalDelete() {
        return new InvalidKvMutationException(
                "Conditional deletes require sequence groups in the default merge engine.");
    }

    /**
     * Merge the old value with the new value.
     *
     * @param oldValue the old value, or null if this is a first insert (no existing row)
     * @param newValue the new row
     * @return the merged value, or the same {@code oldValue} for a no-op. Returning null on a first
     *     insert skips both state mutation and changelog emission. When {@code oldValue} is
     *     non-null the result must be non-null: a merge cannot delete a row.
     */
    @Nullable
    BinaryValue merge(@Nullable BinaryValue oldValue, BinaryValue newValue);

    /**
     * Retract the input contribution. An unchanged result returns {@code oldValue} itself.
     *
     * @throws InvalidKvMutationException if this merge engine cannot retract
     */
    BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue);

    /**
     * Merge the old row with a delete row.
     *
     * <p>This method will be invoked only when {@link #deleteBehavior()} returns {@link
     * DeleteBehavior#ALLOW}.
     *
     * @param oldRow the old row.
     * @return the merged row, or null if the row is deleted.
     */
    @Nullable
    BinaryValue delete(BinaryValue oldRow);

    /** Returns whether this merger supports conditional deletes carrying a row payload. */
    boolean supportsConditionalDelete();

    /**
     * Conditionally deletes or clears fields from {@code oldRow} using {@code deleteRow}.
     *
     * <p>Returns {@code oldRow} by identity for a no-op, {@code null} for removal, or the updated
     * row.
     *
     * @throws InvalidKvMutationException if this merger does not support conditional deletes
     */
    @Nullable
    BinaryValue conditionalDelete(BinaryValue oldRow, BinaryValue deleteRow);

    /**
     * The behavior of delete operations on primary key tables.
     *
     * @return {@link DeleteBehavior}
     */
    DeleteBehavior deleteBehavior();

    /**
     * Dynamically configure the target columns to merge and return the effective merger.
     *
     * @param targetColumns the partial update target column positions, null means full update
     * @param latestShemaId the schema id used to generate new rows
     * @param latestSchema the schema used to generate new rows
     */
    RowMerger configureTargetColumns(
            @Nullable int[] targetColumns, short latestShemaId, Schema latestSchema);

    /**
     * Create a row merger based on the given configuration.
     *
     * @param tableConf the table configuration
     * @param kvFormat the kv format
     * @param schemaGetter the schema getter for retrieving schemas by schema id (required for
     *     schema evolution support)
     * @return the created row merger
     */
    static RowMerger create(TableConfig tableConf, KvFormat kvFormat, SchemaGetter schemaGetter) {
        Optional<MergeEngineType> mergeEngineType = tableConf.getMergeEngineType();
        @Nullable DeleteBehavior deleteBehavior = tableConf.getDeleteBehavior().orElse(null);

        if (mergeEngineType.isPresent()) {
            switch (mergeEngineType.get()) {
                case FIRST_ROW:
                    return new FirstRowRowMerger(deleteBehavior);
                case VERSIONED:
                    Optional<String> versionColumn = tableConf.getMergeEngineVersionColumn();
                    if (!versionColumn.isPresent()) {
                        throw new IllegalArgumentException(
                                String.format(
                                        "'%s' must be set for versioned merge engine.",
                                        ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN.key()));
                    }
                    return new VersionedRowMerger(
                            versionColumn.get(),
                            tableConf.isMergeEngineVersionUpdateOnEqual(),
                            deleteBehavior);
                case AGGREGATION:
                    return new AggregateRowMerger(tableConf, kvFormat, schemaGetter);
                default:
                    throw new IllegalArgumentException(
                            "Unsupported merge engine type: " + mergeEngineType.get());
            }
        } else {
            return new DefaultRowMerger(kvFormat, deleteBehavior);
        }
    }
}
