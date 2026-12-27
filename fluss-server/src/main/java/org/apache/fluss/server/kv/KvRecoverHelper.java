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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.row.indexed.IndexedRow;
import org.apache.fluss.server.kv.autoinc.AutoIncIDRange;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager;
import org.apache.fluss.server.kv.deletionvectors.PendingDeletesRebuilder.ChangeConsumer;
import org.apache.fluss.server.kv.historical.HistoricalKvKeyEncoder;
import org.apache.fluss.server.kv.historical.HistoricalKvTombstone;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.function.ThrowingConsumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** A helper for recovering Kv from log. */
public class KvRecoverHelper {
    private static final Logger LOG = LoggerFactory.getLogger(KvRecoverHelper.class);

    private final KvTablet kvTablet;
    private final LogTablet logTablet;
    private final long recoverPointOffset;
    @Nullable private final Long recoverPointRowCount;
    @Nullable private final AutoIncIDRange autoIncRange;
    private final TableInfo tableInfo;
    private final int maxFetchLogSizeInRecoverKv;
    private final KvFormat kvFormat;
    private final LogFormat logFormat;
    private final RemoteLogFetcher remoteLogFetcher;
    private final boolean historicalPartition;

    // will be initialized when first encounter a log record during recovering from log
    private Integer currentSchemaId;
    private RowType currentRowType;

    private KeyEncoder keyEncoder;
    private final KvKeyLayout keyLayout;
    @Nullable private final SystemKvCodec systemCodec;
    private RowEncoder rowEncoder;
    private final KvStateValueEncoder stateValueEncoder;
    @Nullable private final RowTtlTimestampProvider rowTtlTimestampProvider;
    private final SchemaGetter schemaGetter;

    private InternalRow.FieldGetter[] currentFieldGetters;
    private @Nullable RowPartitionGetter historicalPartitionGetter;

    public KvRecoverHelper(
            KvTablet kvTablet,
            LogTablet logTablet,
            long recoverPointOffset,
            @Nullable Long recoverPointRowCount,
            @Nullable AutoIncIDRange autoIncRange,
            int maxFetchLogSizeInRecoverKv,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            RemoteLogFetcher remoteLogFetcher,
            boolean historicalPartition) {
        this.kvTablet = kvTablet;
        this.logTablet = logTablet;
        this.recoverPointOffset = recoverPointOffset;
        this.recoverPointRowCount = recoverPointRowCount;
        this.autoIncRange = autoIncRange;
        this.maxFetchLogSizeInRecoverKv = maxFetchLogSizeInRecoverKv;
        this.tableInfo = tableInfo;
        TableConfig tableConfig = tableInfo.getTableConfig();
        this.kvFormat = tableConfig.getKvFormat();
        this.logFormat = tableConfig.getLogFormat();
        this.keyLayout = tableConfig.getKvKeyLayout();
        this.systemCodec =
                keyLayout == KvKeyLayout.NAMESPACED
                        ? new SystemKvCodec(kvTablet.getKvValueLayout())
                        : null;
        this.schemaGetter = schemaGetter;
        this.stateValueEncoder = kvTablet.getStateValueEncoder();
        this.rowTtlTimestampProvider = kvTablet.getRowTtlTimestampProvider();
        this.remoteLogFetcher = remoteLogFetcher;
        this.historicalPartition = historicalPartition;
    }

    public void recover() throws Exception {
        // first step: read to high watermark and apply them to kv directly; that's for the data
        // acked

        // second step: read from high watermark to log end offset which is not acked, and write
        // them into pre-write buffer to make the data in kv(underlying kv + pre-write buffer)
        // align with the local log; the data in pre-write will be flush after the corresponding log
        // offset is acked(when high watermark is advanced to the offset)

        initSchema(schemaGetter.getLatestSchemaInfo().getSchemaId());

        Schema schema = schemaGetter.getLatestSchemaInfo().getSchema();

        long nextLogOffset = recoverPointOffset;
        RowCountUpdater rowCountUpdater =
                recoverPointRowCount != null
                        ? new RowCountUpdaterImpl(recoverPointRowCount)
                        : new NoOpRowCountUpdater();
        AutoIncIDRangeUpdater autoIncIdRangeUpdater =
                autoIncRange != null
                        ? new AutoIncIDRangeUpdaterImpl(
                                schema, autoIncRange, kvTablet.getAutoIncrementCacheSize())
                        : new NoOpAutoIncIDRangeUpdater();

        // Read to high watermark. If the recover point offset is before localLogStartOffset,
        // remote log records are fetched first, then local log records are read — both share
        // the same KvBatchWriter and LogRecordReadContext.
        try (KvBatchWriter kvBatchWriter = kvTablet.createKvBatchWriter()) {
            ThrowingConsumer<KeyValueAndLogOffset, Exception> resumeRecordApplier =
                    (resumeRecord) -> {
                        if (resumeRecord.value == null) {
                            if (historicalPartition) {
                                kvBatchWriter.put(
                                        resumeRecord.key,
                                        HistoricalKvTombstone.encode(resumeRecord.logOffset));
                            } else {
                                kvBatchWriter.delete(resumeRecord.key);
                            }
                        } else {
                            kvBatchWriter.put(resumeRecord.key, resumeRecord.value);
                        }
                    };

            nextLogOffset =
                    readLogRecordsAndApply(
                            nextLogOffset,
                            rowCountUpdater,
                            autoIncIdRangeUpdater,
                            FetchIsolation.HIGH_WATERMARK,
                            resumeRecordApplier);
        }

        DeletionVectorManager deletionVectorManager = kvTablet.getDeletionVectorManager();
        if (deletionVectorManager != null) {
            // the previous leader can have acknowledged changes above this high watermark
            deletionVectorManager.setReadBarrierOffset(logTablet.localLogEndOffset());
            deletionVectorManager.markNeedsRebuild(nextLogOffset);
        }
        // read to log end offset
        ThrowingConsumer<KeyValueAndLogOffset, Exception> resumeRecordApplier =
                (resumeRecord) ->
                        kvTablet.putToPreWriteBuffer(
                                resumeRecord.namespace,
                                resumeRecord.changeType,
                                resumeRecord.key,
                                resumeRecord.value,
                                resumeRecord.logOffset);
        readLogRecordsAndApply(
                nextLogOffset,
                // records in pre-write-buffer shouldn't affect the row count, the high-watermark
                // of pre-write-buffer records will update the row-count async
                new NoOpRowCountUpdater(),
                // we should update auto-inc-id for pre-write-buffer, because id has been used.
                autoIncIdRangeUpdater,
                FetchIsolation.LOG_END,
                resumeRecordApplier);

        if (autoIncRange != null) {
            AutoIncIDRange newRange = autoIncIdRangeUpdater.getNewRange();
            kvTablet.updateAutoIncrementIDRange(newRange);
            LOG.info(
                    "Updated auto inc id range to [{}, {}] for tablet '{}' after recovering from log",
                    newRange.getStart(),
                    newRange.getEnd(),
                    kvTablet.getTableBucket());
        }
        kvTablet.finishRecovery(
                nextLogOffset, recoverPointRowCount == null ? null : rowCountUpdater.getRowCount());
        if (recoverPointRowCount != null) {
            LOG.info(
                    "Updated row count to {} for tablet '{}' after recovering from log",
                    rowCountUpdater.getRowCount(),
                    kvTablet.getTableBucket());
        } else {
            LOG.info(
                    "Skipping row count update after recovering from log, because this table '{}' doesn't support row count.",
                    kvTablet.getTablePath());
        }
    }

    /** Reads the changes from the recover point to {@code endOffset} without recovering the KV. */
    public void readChanges(long endOffset, ChangeConsumer consumer) throws Exception {
        initSchema(schemaGetter.getLatestSchemaInfo().getSchemaId());
        try (LogRecordReadContext readContext = createLogRecordReadContext()) {
            long readEndOffset =
                    readBatches(
                            recoverPointOffset,
                            endOffset,
                            FetchIsolation.HIGH_WATERMARK,
                            batch -> readChanges(batch, readContext, endOffset, consumer));
            checkState(
                    readEndOffset >= endOffset,
                    "The log of %s ends at offset %s, before %s.",
                    logTablet.getTableBucket(),
                    readEndOffset,
                    endOffset);
        }
    }

    private void readChanges(
            LogRecordBatch batch,
            LogRecordReadContext readContext,
            long endOffset,
            ChangeConsumer consumer)
            throws Exception {
        try (CloseableIterator<LogRecord> records = batch.records(readContext)) {
            while (records.hasNext()) {
                LogRecord record = records.next();
                long offset = record.logOffset();
                // the batch can reach beyond the range
                if (offset < recoverPointOffset
                        || offset >= endOffset
                        || record.getChangeType() == ChangeType.UPDATE_BEFORE) {
                    continue;
                }
                consumer.accept(
                        record.getChangeType(), keyEncoder.encodeKey(record.getRow()), offset);
            }
        }
    }

    private long readLogRecordsAndApply(
            long startFetchOffset,
            RowCountUpdater rowCountUpdater,
            AutoIncIDRangeUpdater autoIncIdRangeUpdater,
            FetchIsolation fetchIsolation,
            ThrowingConsumer<KeyValueAndLogOffset, Exception> resumeRecordConsumer)
            throws Exception {
        try (LogRecordReadContext readContext = createLogRecordReadContext()) {
            return readBatches(
                    startFetchOffset,
                    Long.MAX_VALUE,
                    fetchIsolation,
                    logRecordBatch -> {
                        applyLogRecordBatch(
                                logRecordBatch,
                                readContext,
                                rowCountUpdater,
                                autoIncIdRangeUpdater,
                                resumeRecordConsumer);
                        if (fetchIsolation == FetchIsolation.LOG_END) {
                            kvTablet.getKvPreWriteBuffer()
                                    .markWalBatchEnd(logRecordBatch.nextLogOffset());
                        }
                    });
        }
    }

    /**
     * Reads the batches from {@code startOffset} up to {@code endOffset} or the end of the log,
     * from the remote log where the local log no longer has them.
     *
     * @return the next log offset after the last batch
     */
    private long readBatches(
            long startOffset,
            long endOffset,
            FetchIsolation fetchIsolation,
            ThrowingConsumer<LogRecordBatch, Exception> batchConsumer)
            throws Exception {
        long nextFetchOffset = startOffset;
        while (nextFetchOffset < endOffset) {
            long localLogStartOffset = logTablet.localLogStartOffset();
            final Iterable<LogRecordBatch> batches;
            if (nextFetchOffset < localLogStartOffset) {
                batches =
                        remoteLogFetcher.fetch(
                                nextFetchOffset, Math.min(localLogStartOffset, endOffset));
            } else {
                LogRecords logRecords =
                        logTablet
                                .read(
                                        nextFetchOffset,
                                        maxFetchLogSizeInRecoverKv,
                                        fetchIsolation,
                                        true,
                                        null,
                                        null)
                                .getRecords();
                if (logRecords == MemoryLogRecords.EMPTY) {
                    break;
                }
                batches = logRecords.batches();
            }

            for (LogRecordBatch logRecordBatch : batches) {
                batchConsumer.accept(logRecordBatch);
                nextFetchOffset = logRecordBatch.nextLogOffset();
            }
        }
        return nextFetchOffset;
    }

    /**
     * Apply a single log record batch: iterate through each record, update row count and auto-inc
     * id, encode key/value, and call the consumer.
     */
    private void applyLogRecordBatch(
            LogRecordBatch logRecordBatch,
            LogRecordReadContext readContext,
            RowCountUpdater rowCountUpdater,
            AutoIncIDRangeUpdater autoIncIdRangeUpdater,
            ThrowingConsumer<KeyValueAndLogOffset, Exception> resumeRecordConsumer)
            throws Exception {
        if (rowTtlTimestampProvider != null) {
            rowTtlTimestampProvider.prepareForBatch(logRecordBatch.commitTimestamp());
        }
        int dataFieldCount = currentRowType.getFieldCount();
        try (CloseableIterator<LogRecord> logRecordIter = logRecordBatch.records(readContext)) {
            while (logRecordIter.hasNext()) {
                LogRecord logRecord = logRecordIter.next();
                ChangeType changeType = logRecord.getChangeType();
                InternalRow logRow = null;
                if (systemCodec != null) {
                    logRow = logRecord.getRow();
                    SystemKvCodec.EncodedSystemRecord sys =
                            systemCodec.tryDecodeSystemWalRow(logRow, changeType, dataFieldCount);
                    if (sys != null) {
                        resumeRecordConsumer.accept(
                                new KeyValueAndLogOffset(
                                        sys.namespace,
                                        sys.changeType,
                                        sys.key,
                                        sys.kvValue(),
                                        logRecord.logOffset()));
                        continue;
                    }
                }
                rowCountUpdater.applyChange(changeType);

                if (changeType != ChangeType.UPDATE_BEFORE) {
                    if (logRow == null) {
                        logRow = logRecord.getRow();
                    }
                    byte[] key = keyEncoder.encodeKey(logRow);
                    if (historicalPartition) {
                        key =
                                HistoricalKvKeyEncoder.encode(
                                        checkNotNull(historicalPartitionGetter)
                                                .getPartition(logRow),
                                        key);
                    } else {
                        key = keyLayout.encode(KvNamespace.DATA, key);
                    }
                    byte[] value = null;
                    if (changeType != ChangeType.DELETE) {
                        // the log row format may not compatible with kv row format,
                        // e.g, arrow vs. compacted, thus needs a conversion here.
                        BinaryRow row = toKvRow(logRow);
                        BinaryValue binaryValue =
                                new BinaryValue(currentSchemaId.shortValue(), row);
                        value = stateValueEncoder.encodeValue(binaryValue, logRecord.logOffset());
                    }
                    resumeRecordConsumer.accept(
                            new KeyValueAndLogOffset(
                                    KvNamespace.DATA,
                                    changeType,
                                    key,
                                    value,
                                    logRecord.logOffset()));

                    // reuse the logRow instance which is usually a CompactedRow which
                    // has been deserialized during toKvRow(..)
                    autoIncIdRangeUpdater.applyRecord(changeType, logRow);
                }
            }
        }
    }

    private LogRecordReadContext createLogRecordReadContext() {
        SchemaGetter walSchemas =
                systemCodec == null ? schemaGetter : SystemKvCodec.walSchemaGetter(schemaGetter);
        RowType walRowType =
                systemCodec == null
                        ? currentRowType
                        : walSchemas.getSchema(currentSchemaId).getRowType();
        if (logFormat == LogFormat.ARROW) {
            return LogRecordReadContext.createArrowReadContext(
                    walRowType, currentSchemaId, walSchemas);
        } else if (logFormat == LogFormat.COMPACTED) {
            return LogRecordReadContext.createCompactedRowReadContext(
                    walRowType, currentSchemaId, walSchemas);
        } else {
            throw new UnsupportedOperationException("Unsupported log format: " + logFormat);
        }
    }

    // TODO: this is very in-efficient, because the conversion is CPU heavy. Should be optimized in
    //  the future.
    private BinaryRow toKvRow(InternalRow originalRow) {
        if (kvFormat == KvFormat.INDEXED) {
            // if the row is in indexed row format, just return the original row directly
            if (originalRow instanceof IndexedRow) {
                return (IndexedRow) originalRow;
            }
        }

        // then, we need to reconstruct the row
        rowEncoder.startNewRow();
        for (int i = 0; i < currentRowType.getFieldCount(); i++) {
            rowEncoder.encodeField(i, currentFieldGetters[i].getFieldOrNull(originalRow));
        }
        return rowEncoder.finishRow();
    }

    private void initSchema(int schemaId) throws Exception {
        currentRowType = schemaGetter.getSchema(schemaId).getRowType();
        DataType[] dataTypes = currentRowType.getChildren().toArray(new DataType[0]);
        currentSchemaId = schemaId;

        keyEncoder =
                tableInfo.isIndexTable()
                        ? KeyEncoder.ofIndexKeyEncoder(
                                tableInfo.getRowType(), tableInfo.getPhysicalPrimaryKeys())
                        : KeyEncoder.ofPrimaryKeyEncoder(
                                tableInfo.getRowType(),
                                tableInfo.getPhysicalPrimaryKeys(),
                                tableInfo.getTableConfig(),
                                tableInfo.isDefaultBucketKey());
        if (historicalPartition) {
            List<String> partitionKeys = tableInfo.getPartitionKeys();
            checkArgument(
                    !partitionKeys.isEmpty(),
                    "Historical KV recovery requires at least one partition key.");
            historicalPartitionGetter = new RowPartitionGetter(currentRowType, partitionKeys);
        } else {
            historicalPartitionGetter = null;
        }
        rowEncoder = RowEncoder.create(kvFormat, dataTypes);
        currentFieldGetters = new InternalRow.FieldGetter[currentRowType.getFieldCount()];
        for (int i = 0; i < currentRowType.getFieldCount(); i++) {
            currentFieldGetters[i] = InternalRow.createFieldGetter(currentRowType.getTypeAt(i), i);
        }
    }

    private static final class KeyValueAndLogOffset {
        private final KvNamespace namespace;
        private final ChangeType changeType;
        private final byte[] key;
        private final @Nullable byte[] value;
        private final long logOffset;

        public KeyValueAndLogOffset(
                KvNamespace namespace,
                ChangeType changeType,
                byte[] key,
                byte[] value,
                long logOffset) {
            this.namespace = namespace;
            this.changeType = changeType;
            this.key = key;
            this.value = value;
            this.logOffset = logOffset;
        }
    }

    // ------------------------------------------------------------------------------------------
    // Below are some helpers for recovering tablet state from log
    // ------------------------------------------------------------------------------------------

    /** A helper to update the latest row count during recovering from log. */
    private interface RowCountUpdater {

        /** Apply the change to the row count according to the change type. */
        void applyChange(ChangeType changeType);

        /** Get the latest row count. Returns -1 if this table doesn't support row count. */
        long getRowCount();
    }

    /**
     * A simple implementation of {@link RowCountUpdater} which maintains a row count by applying
     * the change type of each log record.
     */
    private static class RowCountUpdaterImpl implements RowCountUpdater {
        private long rowCount;

        public RowCountUpdaterImpl(long initialRowCount) {
            this.rowCount = initialRowCount;
        }

        @Override
        public void applyChange(ChangeType changeType) {
            if (changeType == ChangeType.INSERT || changeType == ChangeType.UPDATE_AFTER) {
                rowCount++;
            } else if (changeType == ChangeType.DELETE || changeType == ChangeType.UPDATE_BEFORE) {
                rowCount--;
            }
        }

        @Override
        public long getRowCount() {
            return rowCount;
        }
    }

    /**
     * A no-op implementation of {@link RowCountUpdater} for the table which doesn't support row
     * count.
     */
    private static class NoOpRowCountUpdater implements RowCountUpdater {

        @Override
        public void applyChange(ChangeType changeType) {
            // do nothing
        }

        @Override
        public long getRowCount() {
            return -1;
        }
    }

    /** A helper to update the auto inc id range during recovering from log. */
    private interface AutoIncIDRangeUpdater {
        /**
         * Apply the change to the auto inc id range according to the change type and log record.
         */
        void applyRecord(ChangeType changeType, InternalRow changelog);

        /**
         * Get a new auto inc id range for the next pre-write buffer. Returns null if this table
         * doesn't support auto inc id.
         */
        AutoIncIDRange getNewRange();
    }

    /**
     * A simple implementation of {@link AutoIncIDRangeUpdater} which maintains a auto inc id range
     * by applying the change type and log record of each log record. It assumes the auto inc column
     * is always increasing when new record inserted, and the auto inc column's value won't be
     * updated once it's inserted.
     */
    private static class AutoIncIDRangeUpdaterImpl implements AutoIncIDRangeUpdater {
        private final long autoIncrementCacheSize;
        private final boolean isLongType;
        private final int columnIndex;
        private final int columnId;
        private final long end;

        private long current;

        private AutoIncIDRangeUpdaterImpl(
                Schema schema, AutoIncIDRange autoIncRange, long autoIncrementCacheSize) {
            this.autoIncrementCacheSize = autoIncrementCacheSize;
            this.end = autoIncRange.getEnd();
            this.columnId = autoIncRange.getColumnId();
            this.columnIndex = autoIncColumnIndex(schema, autoIncRange.getColumnId());
            this.isLongType =
                    schema.getColumns().get(columnIndex).getDataType().is(DataTypeRoot.BIGINT);
            // initialize current to be one less than the start of the range
            this.current = autoIncRange.getStart() - 1;
        }

        private int autoIncColumnIndex(Schema schema, int columnId) {
            List<Schema.Column> columns = schema.getColumns();
            for (int i = 0; i < columns.size(); i++) {
                if (columns.get(i).getColumnId() == columnId) {
                    return i;
                }
            }
            throw new IllegalArgumentException(
                    "Auto inc column with column id " + columnId + " not found in schema");
        }

        @Override
        public void applyRecord(ChangeType changeType, InternalRow changelog) {
            // only INSERT records will have new sequence id, and it must be not null
            if (changeType == ChangeType.INSERT) {
                if (isLongType) {
                    current = changelog.getLong(columnIndex);
                } else {
                    // currently, we only support long and int type for auto inc column, and they
                    // must be not null
                    current = changelog.getInt(columnIndex);
                }
            }
        }

        @Override
        public AutoIncIDRange getNewRange() {
            long newStart = current + 1;
            // id range is starting from [1, end], so if newStart is greater than end, it means we
            // have exhausted the id range, and the kv tablet has allocate a new range after the
            // snapshot, so we calculate the new range based on the current new start
            long newEnd = end;
            while (newStart > newEnd) {
                newEnd = newEnd + autoIncrementCacheSize;
            }
            return new AutoIncIDRange(columnId, newStart, newEnd);
        }
    }

    /**
     * A no-op implementation of {@link AutoIncIDRangeUpdater} for the table which doesn't support
     * auto inc column.
     */
    private static class NoOpAutoIncIDRangeUpdater implements AutoIncIDRangeUpdater {

        @Override
        public void applyRecord(ChangeType changeType, InternalRow changelog) {
            // do nothing
        }

        @Override
        public AutoIncIDRange getNewRange() {
            return null;
        }
    }
}
