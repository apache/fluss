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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.getter.PartitionGetter;
import org.apache.fluss.client.write.WriteCallback;
import org.apache.fluss.client.write.WriteFormat;
import org.apache.fluss.client.write.WriteRecord;
import org.apache.fluss.client.write.WriterClient;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MutationType;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.CompactedRowEncoder;
import org.apache.fluss.row.encode.ConditionalDeleteRowEncoder;
import org.apache.fluss.row.encode.IndexedRowEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Default implementation of {@link MultiTableWriter}. */
@Internal
class MultiTableWriterImpl implements MultiTableWriter {

    private final MetadataUpdater metadataUpdater;
    private final Admin admin;
    /** Owned by this writer; created per writer instance and closed in {@link #close()}. */
    private final WriterClient writerClient;

    /** Per-table encoder states keyed by schemaId, supporting writes against historical schemas. */
    private final Map<TablePath, Map<Integer, TableWriteState>> states = new HashMap<>();

    /** The latest known schemaId per table, for fast-path lookup of the current encoder state. */
    private final Map<TablePath, Integer> latestSchemaIdByPath = new HashMap<>();

    private volatile boolean closed;

    MultiTableWriterImpl(MetadataUpdater metadataUpdater, Admin admin, WriterClient writerClient) {
        this.metadataUpdater = checkNotNull(metadataUpdater, "metadataUpdater");
        this.admin = checkNotNull(admin, "admin");
        this.writerClient = checkNotNull(writerClient, "writerClient");
    }

    @Override
    public CompletableFuture<WriteResult> write(MultiTableWriteRecord record) {
        checkNotNull(record, "record");
        checkState(!closed, "MultiTableWriter is already closed.");

        TablePath tablePath = record.getTablePath();
        MultiTableWriteRecord.Operation operation = record.getOperation();
        InternalRow row = record.getRow();
        Integer bucketId = record.getBucketId();

        final WriteRecord writeRecord;
        CompletableFuture<WriteResult> future = new CompletableFuture<>();
        try {
            TableWriteState state = resolveWriteState(tablePath, record.getSchemaId());
            state.checkFieldCount(row);
            WriteRecord encoded = state.build(operation, row);
            writeRecord = bucketId == null ? encoded : encoded.withBucket(bucketId);
        } catch (Exception e) {
            future.completeExceptionally(e);
            return future;
        }

        WriteCallback callback =
                (bucket, logEndOffset, exception) -> {
                    if (exception == null) {
                        future.complete(new WriteResult());
                    } else {
                        future.completeExceptionally(exception);
                    }
                };
        if (bucketId == null) {
            writerClient.send(writeRecord, callback);
        } else {
            try {
                writerClient.send(writeRecord, callback);
            } catch (Exception e) {
                future.completeExceptionally(e);
            }
        }
        return future;
    }

    @Override
    public void flush() {
        writerClient.flush();
    }

    @Override
    public void close() throws Exception {
        if (closed) {
            return;
        }

        try {
            try {
                writerClient.flush();
            } finally {
                // The writer owns its WriterClient: release its sender thread and buffers even
                // when the final flush fails.
                writerClient.close(Duration.ofMillis(Long.MAX_VALUE));
            }
        } finally {
            // Drop per-table encoder state to help GC on long-lived connections that may
            // create and close many MultiTableWriter instances.
            states.clear();
            latestSchemaIdByPath.clear();
            closed = true;
        }
    }

    /**
     * Resolve the encoding state for the schemaId carried by the record: return the cached state
     * (latest or historical) if present, so consecutive records carrying the same schemaId never
     * re-trigger a refresh; otherwise refresh metadata (force-refresh once if the record's schemaId
     * is ahead of the known latest), fail fast if it is still ahead, and otherwise encode against
     * the latest or the matching historical schema.
     */
    private TableWriteState resolveWriteState(TablePath tablePath, int recordSchemaId) {
        TableWriteState cached = getCachedState(tablePath, recordSchemaId);
        if (cached != null) {
            return cached;
        }

        TableWriteState latest = resolveLatestState(tablePath, false);
        if (recordSchemaId > latest.tableInfo.getSchemaId()) {
            // record may reference a newer schema; force-refresh metadata once.
            latest = resolveLatestState(tablePath, true);
        }
        int latestSchemaId = latest.tableInfo.getSchemaId();
        if (recordSchemaId > latestSchemaId) {
            throw new IllegalArgumentException(
                    "SchemaId mismatch for table "
                            + tablePath
                            + ": record schemaId="
                            + recordSchemaId
                            + " is ahead of the current table schemaId="
                            + latestSchemaId
                            + " (after metadata refresh).");
        }
        // encode against the latest schema directly.
        if (recordSchemaId == latestSchemaId) {
            return latest;
        }
        return resolveHistoricalState(tablePath, latest.tableInfo, recordSchemaId);
    }

    @Nullable
    private TableWriteState getCachedState(TablePath tablePath, int schemaId) {
        Map<Integer, TableWriteState> bySchema = states.get(tablePath);
        return bySchema == null ? null : bySchema.get(schemaId);
    }

    /**
     * Resolve the encoding state for the table's latest schema. When {@code forceUpdate} is true,
     * force-refresh metadata to avoid stale schema, matching {@code FlussConnection.getTable(...)}.
     */
    private TableWriteState resolveLatestState(TablePath tablePath, boolean forceUpdate) {
        Integer latestSchemaId = latestSchemaIdByPath.get(tablePath);
        if (latestSchemaId != null && !forceUpdate) {
            return states.get(tablePath).get(latestSchemaId);
        }
        metadataUpdater.updateTableOrPartitionMetadata(tablePath, null);
        TableInfo info = getTableInfo(tablePath);
        TableWriteState state = TableWriteState.forTable(tablePath, info);
        cacheState(tablePath, info.getSchemaId(), state);
        latestSchemaIdByPath.put(tablePath, info.getSchemaId());
        return state;
    }

    /**
     * Resolve (or build and cache) the encoding state for a historical {@code schemaId}. The
     * historical {@link TableInfo} reuses every non-schema attribute of the latest table info and
     * only swaps in the historical schema / schemaId, so the produced {@link WriteRecord} carries
     * the record's original schemaId (see {@link WriteRecord#getSchemaId()}).
     */
    private TableWriteState resolveHistoricalState(
            TablePath tablePath, TableInfo latestTableInfo, int schemaId) {
        Map<Integer, TableWriteState> bySchema = states.get(tablePath);
        if (bySchema != null) {
            TableWriteState cached = bySchema.get(schemaId);
            if (cached != null) {
                return cached;
            }
        }
        Schema historicalSchema = getTableSchema(tablePath, schemaId);
        TableInfo historicalTableInfo = withSchema(latestTableInfo, schemaId, historicalSchema);
        TableWriteState state = TableWriteState.forTable(tablePath, historicalTableInfo);
        cacheState(tablePath, schemaId, state);
        return state;
    }

    private void cacheState(TablePath tablePath, int schemaId, TableWriteState state) {
        states.computeIfAbsent(tablePath, k -> new HashMap<>()).put(schemaId, state);
    }

    /**
     * Build a {@link TableInfo} for a historical schema by reusing every non-schema attribute of
     * {@code base}. This assumes schema evolution does not change bucket keys / partition keys /
     * bucket count (compatible evolution such as adding columns); otherwise encoding would fail
     * fast downstream.
     */
    private static TableInfo withSchema(TableInfo base, int schemaId, Schema schema) {
        return new TableInfo(
                base.getTablePath(),
                base.getTableId(),
                schemaId,
                schema,
                base.getBucketKeys(),
                base.getPartitionKeys(),
                base.getNumBuckets(),
                base.getProperties(),
                base.getCustomProperties(),
                base.getRemoteDataDir(),
                base.getComment().orElse(null),
                base.getCreatedTime(),
                base.getModifiedTime(),
                base.getBucketCountEpoch());
    }

    private TableInfo getTableInfo(TablePath tablePath) {
        try {
            return admin.getTableInfo(tablePath).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while resolving table info: " + tablePath, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw new RuntimeException("Failed to resolve table info: " + tablePath, cause);
        }
    }

    private Schema getTableSchema(TablePath tablePath, int schemaId) {
        try {
            return admin.getTableSchema(tablePath, schemaId).get().getSchema();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while resolving table schema: " + tablePath, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw new RuntimeException("Failed to resolve table schema: " + tablePath, cause);
        }
    }

    /**
     * Per-table encoding state, lazily constructed on first write. Mirrors the encoder setup done
     * in the constructors of {@link AppendWriterImpl} and {@link UpsertWriterImpl}. Sub-classed for
     * log tables ({@link LogTableWriteState}) and primary-key tables ({@link
     * PrimaryTableWriteState}) so that each path only carries the encoders it actually uses, and
     * operation validation is owned by the table-shape that supports it.
     */
    private abstract static class TableWriteState {
        final TablePath tablePath;
        final TableInfo tableInfo;
        final int fieldCount;
        @Nullable final PartitionGetter partitionGetter;
        final FieldGetter[] fieldGetters;
        final NullMapKeyChecker nullMapKeyChecker;

        TableWriteState(TablePath tablePath, TableInfo tableInfo) {
            this.tablePath = tablePath;
            this.tableInfo = tableInfo;
            RowType rowType = tableInfo.getRowType();
            this.fieldCount = rowType.getFieldCount();
            this.partitionGetter =
                    tableInfo.isPartitioned()
                            ? new PartitionGetter(rowType, tableInfo.getPartitionKeys())
                            : null;
            this.fieldGetters = InternalRow.createFieldGetters(rowType);
            this.nullMapKeyChecker = new NullMapKeyChecker(rowType, null /*targetColumns*/);
        }

        /** Factory: pick the right shape based on whether the table has a primary key. */
        static TableWriteState forTable(TablePath tablePath, TableInfo tableInfo) {
            return tableInfo.hasPrimaryKey()
                    ? new PrimaryTableWriteState(tablePath, tableInfo)
                    : new LogTableWriteState(tablePath, tableInfo);
        }

        void checkFieldCount(InternalRow row) {
            if (row.getFieldCount() != fieldCount) {
                throw new IllegalArgumentException(
                        "The field count of the row does not match the table schema for "
                                + tablePath
                                + ". Expected: "
                                + fieldCount
                                + ", Actual: "
                                + row.getFieldCount());
            }
        }

        PhysicalTablePath getPhysicalPath(InternalRow row) {
            if (partitionGetter == null) {
                return PhysicalTablePath.of(tablePath);
            }
            return PhysicalTablePath.of(tablePath, partitionGetter.getPartition(row));
        }

        /**
         * Encode the row into a {@link WriteRecord} for the given operation. Throws {@link
         * IllegalArgumentException} if the operation is not supported by the underlying table
         * shape.
         */
        abstract WriteRecord build(MultiTableWriteRecord.Operation operation, InternalRow row);
    }

    /** Encoding state for a log (non-PK) table; only supports APPEND. */
    private static final class LogTableWriteState extends TableWriteState {
        final LogFormat logFormat;
        /**
         * Per-row encoder for the {@link #logFormat}. Only initialized for {@link
         * LogFormat#INDEXED} and {@link LogFormat#COMPACTED}; {@code null} for {@link
         * LogFormat#ARROW} which accepts a general {@link InternalRow} directly.
         */
        @Nullable final RowEncoder rowEncoder;

        @Nullable final KeyEncoder logBucketKeyEncoder;

        LogTableWriteState(TablePath tablePath, TableInfo tableInfo) {
            super(tablePath, tableInfo);
            RowType rowType = tableInfo.getRowType();
            if (tableInfo.getBucketKeys().isEmpty()) {
                this.logBucketKeyEncoder = null;
            } else {
                this.logBucketKeyEncoder =
                        KeyEncoder.ofBucketKeyEncoder(
                                rowType,
                                tableInfo.getBucketKeys(),
                                tableInfo.getTableConfig().getDataLakeFormat().orElse(null));
            }
            this.logFormat = tableInfo.getTableConfig().getLogFormat();
            if (logFormat == LogFormat.INDEXED) {
                this.rowEncoder = new IndexedRowEncoder(rowType);
            } else if (logFormat == LogFormat.COMPACTED) {
                DataType[] fieldDataTypes =
                        tableInfo.getSchema().getRowType().getChildren().toArray(new DataType[0]);
                this.rowEncoder = new CompactedRowEncoder(fieldDataTypes);
            } else {
                // ARROW format accepts a general InternalRow; no per-row encoder needed.
                this.rowEncoder = null;
            }
        }

        @Override
        WriteRecord build(MultiTableWriteRecord.Operation operation, InternalRow row) {
            if (operation == MultiTableWriteRecord.Operation.APPEND) {
                return buildAppendRecord(row);
            }
            throw new IllegalArgumentException(
                    "Operation "
                            + operation
                            + " is not supported for log table "
                            + tablePath
                            + "; please use MultiTableWriteRecord.forAppend(...).");
        }

        WriteRecord buildAppendRecord(InternalRow row) {
            nullMapKeyChecker.check(row);
            PhysicalTablePath physicalPath = getPhysicalPath(row);
            byte[] bucketKey =
                    logBucketKeyEncoder != null ? logBucketKeyEncoder.encodeKey(row) : null;
            if (logFormat == LogFormat.INDEXED) {
                IndexedRow indexedRow =
                        row instanceof IndexedRow ? (IndexedRow) row : (IndexedRow) encodeRow(row);
                return WriteRecord.forIndexedAppend(tableInfo, physicalPath, indexedRow, bucketKey);
            } else if (logFormat == LogFormat.COMPACTED) {
                CompactedRow compactedRow =
                        row instanceof CompactedRow
                                ? (CompactedRow) row
                                : (CompactedRow) encodeRow(row);
                return WriteRecord.forCompactedAppend(
                        tableInfo, physicalPath, compactedRow, bucketKey);
            } else {
                // ARROW format accepts a general InternalRow.
                return WriteRecord.forArrowAppend(tableInfo, physicalPath, row, bucketKey);
            }
        }

        private BinaryRow encodeRow(InternalRow row) {
            assert rowEncoder != null;
            rowEncoder.startNewRow();
            for (int i = 0; i < fieldCount; i++) {
                rowEncoder.encodeField(i, fieldGetters[i].getFieldOrNull(row));
            }
            return rowEncoder.finishRow();
        }
    }

    /** Encoding state for a primary-key (KV) table; only supports UPSERT / DELETE. */
    private static final class PrimaryTableWriteState extends TableWriteState {
        final KeyEncoder primaryKeyEncoder;
        final KeyEncoder kvBucketKeyEncoder;
        final KvFormat kvFormat;
        final WriteFormat kvWriteFormat;
        final RowEncoder kvRowEncoder;
        @Nullable private final ConditionalDeleteRowEncoder conditionalDeleteRowEncoder;
        private volatile boolean emitMutationType;

        PrimaryTableWriteState(TablePath tablePath, TableInfo tableInfo) {
            super(tablePath, tableInfo);
            RowType rowType = tableInfo.getRowType();
            this.primaryKeyEncoder =
                    KeyEncoder.ofPrimaryKeyEncoder(
                            rowType,
                            tableInfo.getPhysicalPrimaryKeys(),
                            tableInfo.getTableConfig(),
                            tableInfo.isDefaultBucketKey());
            this.kvBucketKeyEncoder =
                    tableInfo.isDefaultBucketKey()
                            ? this.primaryKeyEncoder
                            : KeyEncoder.ofBucketKeyEncoder(
                                    rowType,
                                    tableInfo.getBucketKeys(),
                                    tableInfo.getTableConfig().getDataLakeFormat().orElse(null));
            this.kvFormat = tableInfo.getTableConfig().getKvFormat();
            this.kvWriteFormat = WriteFormat.fromKvFormat(this.kvFormat);
            this.kvRowEncoder = RowEncoder.create(this.kvFormat, rowType);
            this.conditionalDeleteRowEncoder =
                    ConditionalDeleteRowEncoder.create(tableInfo.getSchema(), this.kvFormat, null);
        }

        @Override
        WriteRecord build(MultiTableWriteRecord.Operation operation, InternalRow row) {
            if (operation == MultiTableWriteRecord.Operation.UPSERT) {
                return buildUpsertRecord(row);
            }
            if (operation == MultiTableWriteRecord.Operation.DELETE) {
                return buildDeleteRecord(row);
            }
            throw new IllegalArgumentException(
                    "Operation "
                            + operation
                            + " is not supported for primary-key table "
                            + tablePath
                            + "; please use MultiTableWriteRecord.forUpsert(...) or "
                            + "MultiTableWriteRecord.forDelete(...).");
        }

        WriteRecord buildUpsertRecord(InternalRow row) {
            nullMapKeyChecker.check(row);
            byte[] key = primaryKeyEncoder.encodeKey(row);
            if (emitMutationType) {
                return WriteRecord.forMutation(
                        MutationType.UPSERT,
                        tableInfo,
                        getPhysicalPath(row),
                        encodeKvRow(row),
                        key,
                        encodeBucketKey(row, key),
                        kvWriteFormat,
                        null /*targetColumns*/,
                        MergeMode.DEFAULT);
            }
            return WriteRecord.forUpsert(
                    tableInfo,
                    getPhysicalPath(row),
                    encodeKvRow(row),
                    key,
                    encodeBucketKey(row, key),
                    kvWriteFormat,
                    null /*targetColumns*/,
                    MergeMode.DEFAULT);
        }

        WriteRecord buildDeleteRecord(InternalRow row) {
            byte[] key = primaryKeyEncoder.encodeKey(row);
            if (conditionalDeleteRowEncoder != null) {
                WriteRecord record =
                        WriteRecord.forMutation(
                                MutationType.DELETE,
                                tableInfo,
                                getPhysicalPath(row),
                                conditionalDeleteRowEncoder.encode(row),
                                key,
                                encodeBucketKey(row, key),
                                kvWriteFormat,
                                null /*targetColumns*/,
                                MergeMode.DEFAULT);
                emitMutationType = true;
                return record;
            }
            return WriteRecord.forDelete(
                    tableInfo,
                    getPhysicalPath(row),
                    key,
                    encodeBucketKey(row, key),
                    kvWriteFormat,
                    null /*targetColumns*/,
                    MergeMode.DEFAULT);
        }

        /**
         * When the bucket key equals the primary key (default-bucket-key tables), reuse the already
         * encoded primary key bytes to avoid a second encode pass.
         */
        private byte[] encodeBucketKey(InternalRow row, byte[] primaryKey) {
            return kvBucketKeyEncoder == primaryKeyEncoder
                    ? primaryKey
                    : kvBucketKeyEncoder.encodeKey(row);
        }

        private BinaryRow encodeKvRow(InternalRow row) {
            if (kvFormat == KvFormat.INDEXED && row instanceof IndexedRow) {
                return (IndexedRow) row;
            } else if (kvFormat == KvFormat.COMPACTED && row instanceof CompactedRow) {
                return (CompactedRow) row;
            }
            kvRowEncoder.startNewRow();
            for (int i = 0; i < fieldCount; i++) {
                kvRowEncoder.encodeField(i, fieldGetters[i].getFieldOrNull(row));
            }
            return kvRowEncoder.finishRow();
        }
    }

    // ----- test hooks -----

    /** For tests: number of resolved tables (lazy registration count). */
    int resolvedTableCount() {
        return states.size();
    }
}
