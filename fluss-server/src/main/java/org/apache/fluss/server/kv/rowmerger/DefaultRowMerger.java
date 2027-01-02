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

import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.server.kv.TargetColumns;
import org.apache.fluss.server.kv.partialupdate.PartialUpdater;
import org.apache.fluss.server.kv.partialupdate.PartialUpdaterCache;

import javax.annotation.Nullable;

/**
 * Replaces the stored row on a full write, including an explicit update of every column. Partial
 * writes and full writes with sequence groups use {@link PartialUpdater} to merge individual
 * columns. {@link #forOverwrite(KvFormat, DeleteBehavior)} bypasses sequence group arbitration for
 * {@link org.apache.fluss.rpc.protocol.MergeMode#OVERWRITE}.
 */
public class DefaultRowMerger implements RowMerger {

    private final PartialUpdaterCache partialUpdaterCache;
    private final KvFormat kvFormat;
    private final DeleteBehavior deleteBehavior;
    private final boolean enforceSequenceGroups;

    public DefaultRowMerger(KvFormat kvFormat, @Nullable DeleteBehavior deleteBehavior) {
        this(kvFormat, deleteBehavior, true);
    }

    private DefaultRowMerger(
            KvFormat kvFormat,
            @Nullable DeleteBehavior deleteBehavior,
            boolean enforceSequenceGroups) {
        this.kvFormat = kvFormat;
        // for compatibility, default to ALLOW if not specified
        this.deleteBehavior = deleteBehavior != null ? deleteBehavior : DeleteBehavior.ALLOW;
        this.enforceSequenceGroups = enforceSequenceGroups;
        // TODO: share cache in server level when PartialUpdater is thread-safe
        this.partialUpdaterCache = new PartialUpdaterCache();
    }

    /**
     * Creates a merger for {@link org.apache.fluss.rpc.protocol.MergeMode#OVERWRITE} that directly
     * replaces target columns without sequence-group arbitration.
     */
    public static DefaultRowMerger forOverwrite(KvFormat kvFormat, DeleteBehavior deleteBehavior) {
        return new DefaultRowMerger(kvFormat, deleteBehavior, false);
    }

    @Nullable
    @Override
    public BinaryValue merge(@Nullable BinaryValue oldValue, BinaryValue newValue) {
        // always retain the new row (latest row)
        return newValue;
    }

    @Override
    public BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue) {
        throw RowMerger.unsupportedRetract();
    }

    @Override
    public boolean supportsConditionalDelete() {
        return false;
    }

    @Override
    public BinaryValue conditionalDelete(BinaryValue oldRow, BinaryValue deleteRow) {
        throw RowMerger.unsupportedConditionalDelete();
    }

    @Nullable
    @Override
    public BinaryValue delete(BinaryValue oldRow) {
        // returns null to indicate the row is deleted
        return null;
    }

    @Override
    public DeleteBehavior deleteBehavior() {
        return deleteBehavior;
    }

    @Override
    public RowMerger configureTargetColumns(
            @Nullable int[] targetColumns, short latestSchemaId, Schema latestSchema) {
        boolean isFullRow =
                targetColumns == null
                        || TargetColumns.specifiesAllSchemaFieldIndexes(
                                latestSchema, targetColumns);
        boolean applySequenceGroups =
                enforceSequenceGroups && !latestSchema.getSequenceGroups().isEmpty();
        if (isFullRow && !applySequenceGroups) {
            return this;
        }
        PartialUpdater partialUpdater =
                partialUpdaterCache.getOrCreatePartialUpdater(
                        kvFormat,
                        latestSchemaId,
                        latestSchema,
                        isFullRow ? null : targetColumns,
                        applySequenceGroups);
        return new PartialUpdateRowMerger(partialUpdater, deleteBehavior);
    }

    /** Applies partial updates and sequence groups to the configured target columns. */
    private static class PartialUpdateRowMerger implements RowMerger {

        private final PartialUpdater partialUpdater;
        private final DeleteBehavior deleteBehavior;

        public PartialUpdateRowMerger(
                PartialUpdater partialUpdater, DeleteBehavior deleteBehavior) {
            this.partialUpdater = partialUpdater;
            this.deleteBehavior = deleteBehavior;
        }

        @Override
        public RowMerger configureTargetColumns(
                @Nullable int[] targetColumns, short schemaId, Schema schema) {
            throw new IllegalStateException(
                    "PartialUpdateRowMerger does not support reconfigure target merge columns.");
        }

        @Nullable
        @Override
        public BinaryValue merge(@Nullable BinaryValue oldValue, BinaryValue newValue) {
            return partialUpdater.updateRow(oldValue, newValue);
        }

        @Override
        public BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue) {
            throw RowMerger.unsupportedRetract();
        }

        @Override
        public boolean supportsConditionalDelete() {
            return partialUpdater.hasSequenceGroups();
        }

        @Nullable
        @Override
        public BinaryValue conditionalDelete(BinaryValue oldRow, BinaryValue deleteRow) {
            if (!partialUpdater.hasSequenceGroups()) {
                throw RowMerger.unsupportedConditionalDelete();
            }
            return partialUpdater.conditionalDeleteRow(oldRow, deleteRow);
        }

        @Nullable
        @Override
        public BinaryValue delete(BinaryValue oldRow) {
            return partialUpdater.deleteRow(oldRow);
        }

        @Override
        public DeleteBehavior deleteBehavior() {
            return deleteBehavior;
        }
    }
}
