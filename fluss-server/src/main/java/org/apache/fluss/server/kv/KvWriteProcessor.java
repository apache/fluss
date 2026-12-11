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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.exception.DeletionDisabledException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.memory.MemorySegmentPool;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.ChangeTypeVector;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordReadContext;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.PaddingRow;
import org.apache.fluss.row.RowPartitionGetter;
import org.apache.fluss.row.arrow.ArrowWriterProvider;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.AutoIncrementUpdater;
import org.apache.fluss.server.kv.historical.HistoricalValueLookup;
import org.apache.fluss.server.kv.historical.LocalValueLookupResult;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.TruncateReason;
import org.apache.fluss.server.kv.rowmerger.DefaultRowMerger;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.wal.ArrowWalBuilder;
import org.apache.fluss.server.kv.wal.CompactedWalBuilder;
import org.apache.fluss.server.kv.wal.IndexWalBuilder;
import org.apache.fluss.server.kv.wal.WalBuilder;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArrayWrapper;
import org.apache.fluss.utils.BytesUtils;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Processes a KV record batch into local state mutations and the corresponding WAL records.
 *
 * <p>For each input record, this processor reads the current value through {@link KvStateAccessor},
 * applies the configured row-merge semantics, stages the resulting mutation in the state pre-write
 * buffer, and appends the generated changelog to the {@link LogTablet}. Staged mutations are
 * truncated when the append fails or is detected as a duplicate.
 *
 * <p>The supplied {@link KvStateAccessor} defines how keys and state are accessed. Normal writes
 * use the original primary key and local state, while historical writes use partition-scoped keys.
 * Historical writes supply previous values saved for the current request as the accessor's
 * fallback. The saved values include local probe results, which remain available after compaction,
 * and lake results resolved by the caller outside the tablet lock. The merge and WAL generation
 * path is shared by both write kinds.
 */
@Internal
@NotThreadSafe
public final class KvWriteProcessor implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(KvWriteProcessor.class);

    private final TableBucket tableBucket;
    private final LogTablet logTablet;
    private final ArrowWriterProvider arrowWriterProvider;
    private final MemorySegmentPool memorySegmentPool;
    private final LogFormat logFormat;
    private final KvFormat kvFormat;
    // defines how to merge rows on the same primary key
    private final RowMerger rowMerger;
    private final boolean deduplicating;
    // Pre-created DefaultRowMerger for OVERWRITE mode (undo recovery scenarios)
    // This avoids creating a new instance on every putAsLeader call
    private final RowMerger overwriteRowMerger;
    private final ArrowCompressionInfo arrowCompressionInfo;
    private final SchemaGetter schemaGetter;
    // the changelog image mode for this tablet
    private final ChangelogImage changelogImage;
    private final AutoIncrementManager autoIncrementManager;
    private final KvStateValueEncoder stateValueEncoder;
    private final KvValueLayout kvValueLayout;
    private final ValueDecoder valueDecoder;
    private final ValueDecoder lakeValueDecoder;
    @Nullable private final RowTtlTimestampProvider rowTtlTimestampProvider;
    private final Clock clock;
    private final boolean skipUnchangedUpsert;
    @Nullable private final SystemKvCodec systemCodec;
    @Nullable private ArrowDeduplicationContext arrowDeduplicationContext;

    /** Creates a KV write processor. */
    public KvWriteProcessor(
            TableBucket tableBucket,
            LogTablet logTablet,
            ArrowWriterProvider arrowWriterProvider,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            AutoIncrementManager autoIncrementManager,
            KvStateValueEncoder stateValueEncoder,
            KvValueLayout kvValueLayout,
            ValueDecoder valueDecoder,
            @Nullable RowTtlTimestampProvider rowTtlTimestampProvider,
            Clock clock,
            boolean skipUnchangedUpsert,
            KvKeyLayout keyLayout) {
        this.systemCodec = keyLayout == KvKeyLayout.NAMESPACED ? new SystemKvCodec() : null;
        this.tableBucket = tableBucket;
        this.logTablet = logTablet;
        this.arrowWriterProvider = arrowWriterProvider;
        this.memorySegmentPool = memorySegmentPool;
        this.logFormat = logTablet.getLogFormat();
        this.kvFormat = kvFormat;
        this.deduplicating =
                schemaGetter.getLatestSchemaInfo().getSchema().getDeduplicationKey().isPresent();
        this.rowMerger = rowMerger;
        // Pre-create DefaultRowMerger for OVERWRITE mode to avoid creating new instances
        // on every putAsLeader call. Used for undo recovery scenarios.
        this.overwriteRowMerger = new DefaultRowMerger(kvFormat, DeleteBehavior.ALLOW);
        this.arrowCompressionInfo = arrowCompressionInfo;
        this.schemaGetter = schemaGetter;
        this.changelogImage = changelogImage;
        this.autoIncrementManager = autoIncrementManager;
        this.stateValueEncoder = stateValueEncoder;
        this.kvValueLayout = kvValueLayout;
        this.valueDecoder = valueDecoder;
        this.lakeValueDecoder = new ValueDecoder(schemaGetter, kvFormat, KvValueLayout.PLAIN);
        this.rowTtlTimestampProvider = rowTtlTimestampProvider;
        this.clock = clock;
        this.skipUnchangedUpsert = skipUnchangedUpsert;
    }

    /** Processes a KV batch against the supplied state and appends its WAL. */
    LogAppendInfo putAsLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            KvStateAccessor stateAccessor,
            @Nullable String originalPartitionName,
            @Nullable HistoricalValueLookup historicalValueLookup,
            List<SystemKvCodec.EncodedSystemRecord> systemRecords)
            throws Exception {
        if (!systemRecords.isEmpty()) {
            checkNotNull(systemCodec, "System records require NAMESPACED layout");
        }
        WriteContext writeContext = createWriteContext(kvRecords, targetColumns, mergeMode);
        RowType walRowType =
                systemCodec != null
                        ? SystemKvCodec.walSchema(writeContext.latestSchema).getRowType()
                        : writeContext.latestSchema.getRowType();
        // we only support ADD COLUMN LAST, so the BinaryRow after RowMerger is
        // only has fewer ending columns than latest schema, so we pad nulls to
        // the end of the BinaryRow to get the latest schema row.
        PaddingRow latestSchemaRow = new PaddingRow(walRowType.getFieldCount());
        return appendWal(
                writeContext.latestSchemaId,
                walRowType,
                kvRecords.writerId(),
                kvRecords.batchSequence(),
                stateAccessor,
                (walBuilder, startOffset, marker) -> {
                    long nextLogOffset =
                            processKvRecords(
                                    kvRecords,
                                    kvRecords.schemaId(),
                                    writeContext.rowMerger,
                                    writeContext.autoIncrementUpdater,
                                    walBuilder,
                                    latestSchemaRow,
                                    startOffset,
                                    stateAccessor,
                                    originalPartitionName,
                                    historicalValueLookup);
                    for (SystemKvCodec.EncodedSystemRecord record : systemRecords) {
                        walBuilder.append(
                                record.changeType,
                                SystemKvCodec.toSystemWalRow(walRowType.getFieldCount(), record));
                        stateAccessor.putSystemRecord(
                                KvPreWriteBuffer.Key.of(record.key),
                                record.kvValue(),
                                nextLogOffset++);
                    }
                });
    }

    /** Filters a ProduceLog batch and appends only its accepted rows. */
    public LogAppendInfo appendDeduplicatingLog(
            MemoryLogRecords records,
            TableInfo tableInfo,
            int bucketCount,
            String partitionName,
            KvStateAccessor stateAccessor)
            throws Exception {
        if (!deduplicating) {
            throw new InvalidTableException(
                    "Deduplicating ProduceLog requires a deduplication table.");
        }
        Iterator<LogRecordBatch> batches = records.batches().iterator();
        if (!batches.hasNext()) {
            throw new InvalidTableException("ProduceLog requires one complete log batch.");
        }
        LogRecordBatch batch = batches.next();
        if (batch.sizeInBytes() != records.sizeInBytes() || batch.getRecordCount() <= 0) {
            throw new InvalidTableException("ProduceLog requires one complete log batch.");
        }
        batch.ensureValid();

        SchemaInfo latest = schemaGetter.getLatestSchemaInfo();
        short latestSchemaId = (short) latest.getSchemaId();
        validateSchemaId(batch.schemaId(), latestSchemaId);
        if (logFormat == LogFormat.ARROW) {
            if (!(batch instanceof DefaultLogRecordBatch)
                    || !((DefaultLogRecordBatch) batch).isAppendOnly()) {
                throw new InvalidTableException(
                        "ProduceLog requires a complete append-only log batch.");
            }
            return appendDeduplicatingArrowLog(
                    records,
                    (DefaultLogRecordBatch) batch,
                    tableInfo,
                    bucketCount,
                    partitionName,
                    stateAccessor);
        }
        return appendDeduplicatingRowLog(
                batch, latest, tableInfo, bucketCount, partitionName, stateAccessor);
    }

    /** Appends Arrow IPC unchanged; no Arrow writer or WAL builder is needed. */
    private LogAppendInfo appendDeduplicatingArrowLog(
            MemoryLogRecords records,
            DefaultLogRecordBatch batch,
            TableInfo tableInfo,
            int bucketCount,
            String partitionName,
            KvStateAccessor stateAccessor)
            throws Exception {
        long startOffset = logTablet.localLogEndOffset();
        Long commitTimestamp =
                rowTtlTimestampProvider == null
                        ? null
                        : Math.max(logTablet.localMaxTimestamp(), clock.milliseconds());
        byte[] marker =
                KvStateValueEncoder.encodePresenceMarker(
                        kvValueLayout, commitTimestamp == null ? 0L : commitTimestamp);
        ArrowDeduplicationContext context = getArrowDeduplicationContext(tableInfo);
        byte[] changeTypes = new byte[batch.getRecordCount()];

        try {
            int retainedCount =
                    stageArrowRows(
                            batch,
                            context,
                            bucketCount,
                            partitionName,
                            stateAccessor,
                            startOffset,
                            marker,
                            changeTypes);
            MemoryLogRecords outRecords;
            if (retainedCount == changeTypes.length) {
                outRecords = records;
            } else if (retainedCount == 0) {
                outRecords =
                        DefaultLogRecordBatch.emptyControlBatch(
                                batch.magic(),
                                batch.schemaId(),
                                batch.writerId(),
                                batch.batchSequence());
            } else {
                outRecords = batch.withChangeTypeVector(changeTypes);
            }
            return appendStagedRecords(outRecords, commitTimestamp, stateAccessor, startOffset);
        } catch (Throwable t) {
            stateAccessor.truncateTo(startOffset, TruncateReason.ERROR);
            throw t;
        }
    }

    /** Stages each retained key at its physical WAL slot, {@code startOffset + rowIndex}. */
    private int stageArrowRows(
            DefaultLogRecordBatch batch,
            ArrowDeduplicationContext context,
            int bucketCount,
            String partitionName,
            KvStateAccessor stateAccessor,
            long startOffset,
            byte[] marker,
            byte[] changeTypes)
            throws Exception {
        int rowIndex = 0;
        int retainedCount = 0;
        try (CloseableIterator<LogRecord> rows = batch.records(context.readContext)) {
            while (rows.hasNext()) {
                LogRecord record = rows.next();
                validateAppendOnlyRecord(record, rowIndex, changeTypes.length);
                byte[] encodedKey =
                        context.validateAndEncodeKey(
                                record.getRow(),
                                partitionName,
                                bucketCount,
                                tableBucket.getBucket());
                KvPreWriteBuffer.Key key = stateAccessor.encodeKey(encodedKey, null);
                if (!stateAccessor.lookupLocal(key).isPresent()) {
                    stateAccessor.insert(key, marker, startOffset + rowIndex);
                    changeTypes[rowIndex] = ChangeType.INSERT.toByteValue();
                    retainedCount++;
                } else {
                    changeTypes[rowIndex] = ChangeTypeVector.SKIP_BYTE;
                }
                rowIndex++;
            }
        }
        validateDecodedRowCount(rowIndex, changeTypes.length);
        return retainedCount;
    }

    private ArrowDeduplicationContext getArrowDeduplicationContext(TableInfo tableInfo) {
        if (arrowDeduplicationContext == null
                || arrowDeduplicationContext.schemaId != tableInfo.getSchemaId()) {
            close();
            arrowDeduplicationContext = new ArrowDeduplicationContext(tableInfo, schemaGetter);
        }
        return arrowDeduplicationContext;
    }

    /** Releases the cached Arrow key reader. */
    @Override
    public void close() {
        if (arrowDeduplicationContext != null) {
            ArrowDeduplicationContext context = arrowDeduplicationContext;
            arrowDeduplicationContext = null;
            context.close();
        }
    }

    private LogAppendInfo appendDeduplicatingRowLog(
            LogRecordBatch batch,
            SchemaInfo latest,
            TableInfo tableInfo,
            int bucketCount,
            String partitionName,
            KvStateAccessor stateAccessor)
            throws Exception {
        Schema input = schemaGetter.getSchema(batch.schemaId());
        RowType inputRowType = input.getRowType();
        List<String> stateKeys = new ArrayList<>(tableInfo.getDeduplicationKeys());
        stateKeys.removeAll(tableInfo.getPartitionKeys());
        boolean defaultBucketKey = tableInfo.isDefaultBucketKey();
        KeyEncoder keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        inputRowType, stateKeys, tableInfo.getTableConfig(), defaultBucketKey);
        DataLakeFormat lakeFormat = tableInfo.getTableConfig().getDataLakeFormat().orElse(null);
        KeyEncoder bucketKeyEncoder =
                KeyEncoder.ofBucketKeyEncoder(
                        inputRowType,
                        tableInfo.getBucketKeys(),
                        tableInfo.getTableConfig(),
                        defaultBucketKey,
                        keyEncoder);
        boolean reuseBucketKey = bucketKeyEncoder == keyEncoder;
        BucketingFunction bucketing = BucketingFunction.of(lakeFormat);
        RowPartitionGetter partitionGetter =
                tableInfo.getPartitionKeys().isEmpty()
                        ? null
                        : new RowPartitionGetter(inputRowType, tableInfo.getPartitionKeys());
        PaddingRow latestRow = new PaddingRow(latest.getSchema().getRowType().getFieldCount());
        return appendWal(
                (short) latest.getSchemaId(),
                latest.getSchema().getRowType(),
                batch.writerId(),
                batch.batchSequence(),
                stateAccessor,
                (walBuilder, startOffset, marker) -> {
                    try (LogRecordReadContext readContext =
                            LogRecordReadContext.createReadContext(
                                    tableInfo,
                                    false,
                                    LogRecordReadContext.SchemaResolution.DYNAMIC,
                                    null,
                                    schemaGetter,
                                    null)) {
                        long offset = startOffset;
                        int rowCount = 0;
                        try (CloseableIterator<LogRecord> rows = batch.records(readContext)) {
                            while (rows.hasNext()) {
                                LogRecord record = rows.next();
                                validateAppendOnlyRecord(
                                        record, rowCount++, batch.getRecordCount());
                                InternalRow row = record.getRow();
                                validateDeduplicationRow(input, row);
                                if (partitionGetter != null
                                        && !Objects.equals(
                                                partitionName, partitionGetter.getPartition(row))) {
                                    throw new InvalidTableException(
                                            "ProduceLog row does not match its partition.");
                                }
                                byte[] bucketKey = bucketKeyEncoder.encodeKey(row);
                                if (bucketing.bucketing(bucketKey, bucketCount)
                                        != tableBucket.getBucket()) {
                                    throw new InvalidTableException(
                                            "ProduceLog row does not match its bucket.");
                                }
                                KvPreWriteBuffer.Key key =
                                        stateAccessor.encodeKey(
                                                reuseBucketKey
                                                        ? bucketKey
                                                        : keyEncoder.encodeKey(row),
                                                null);
                                offset =
                                        appendDeduplicatedRow(
                                                key,
                                                row,
                                                walBuilder,
                                                latestRow,
                                                offset,
                                                marker,
                                                stateAccessor);
                            }
                        }
                        validateDecodedRowCount(rowCount, batch.getRecordCount());
                    }
                });
    }

    private static void validateAppendOnlyRecord(LogRecord record, int rowIndex, int recordCount) {
        if (rowIndex >= recordCount || record.getChangeType() != ChangeType.APPEND_ONLY) {
            throw new InvalidTableException(
                    "ProduceLog requires a complete append-only log batch.");
        }
    }

    private static void validateDecodedRowCount(int rowCount, int recordCount) {
        if (rowCount != recordCount) {
            throw new InvalidTableException(
                    "Decoded row count does not match the batch record count.");
        }
    }

    private LogAppendInfo appendWal(
            short schemaId,
            RowType rowType,
            long writerId,
            int batchSequence,
            KvStateAccessor stateAccessor,
            WalBatchWriter writer)
            throws Exception {
        WalBuilder walBuilder = createWalBuilder(schemaId, rowType);
        walBuilder.setWriterState(writerId, batchSequence);
        long logEndOffsetOfPrevBatch = logTablet.localLogEndOffset();

        try {
            Long commitTimestamp =
                    deduplicating && rowTtlTimestampProvider != null
                            ? Math.max(logTablet.localMaxTimestamp(), clock.milliseconds())
                            : null;
            if (!deduplicating && rowTtlTimestampProvider != null) {
                rowTtlTimestampProvider.prepareForBatch(clock.milliseconds());
            }
            byte[] marker =
                    deduplicating
                            ? KvStateValueEncoder.encodePresenceMarker(
                                    kvValueLayout, commitTimestamp == null ? 0L : commitTimestamp)
                            : null;
            writer.write(walBuilder, logEndOffsetOfPrevBatch, marker);

            // There will be a situation that these batches of kvRecordBatch have not
            // generated any CDC logs, for example, when client attempts to delete
            // some non-existent keys or MergeEngineType set to FIRST_ROW. In this case,
            // we cannot simply return, as doing so would cause a
            // OutOfOrderSequenceException problem. Therefore, here we will build an
            // empty batch with lastLogOffset to 0L as the baseLogOffset is 0L. As doing
            // that, the logOffsetDelta in logRecordBatch will be set to 0L. So, we will
            // put a batch into file with recordCount 0 and offset plus 1L, it will
            // update the batchSequence corresponding to the writerId and also increment
            // the CDC log offset by 1.
            return appendStagedRecords(
                    walBuilder.build(), commitTimestamp, stateAccessor, logEndOffsetOfPrevBatch);
        } catch (Throwable t) {
            // While encounter error here, the CDC logs may fail writing to disk,
            // and the client probably will resend the batch. If we do not remove the
            // values generated by the erroneous batch from the state pre-write buffer,
            // the retry-send batch will produce incorrect CDC logs.
            // TODO for some errors, the cdc logs may already be written to disk, for
            //  those errors, we should not truncate the state pre-write buffer.
            stateAccessor.truncateTo(logEndOffsetOfPrevBatch, TruncateReason.ERROR);
            throw t;
        } finally {
            // deallocate the memory and arrow writer used by the wal builder
            walBuilder.deallocate();
        }
    }

    private LogAppendInfo appendStagedRecords(
            MemoryLogRecords records,
            @Nullable Long commitTimestamp,
            KvStateAccessor stateAccessor,
            long startOffset)
            throws Exception {
        LogAppendInfo appendInfo =
                commitTimestamp == null
                        ? logTablet.appendAsLeader(records)
                        : logTablet.appendAsLeader(records, commitTimestamp);
        if (appendInfo.duplicated()) {
            stateAccessor.truncateTo(startOffset, TruncateReason.DUPLICATED);
        }
        return appendInfo;
    }

    List<SystemKvCodec.EncodedSystemRecord> encodeSystemRecords(List<KvSystemRecord> records) {
        checkArgument(records != null, "System records must not be null");
        if (records.isEmpty()) {
            return Collections.emptyList();
        }
        checkArgument(systemCodec != null, "System records require NAMESPACED layout");
        return systemCodec.encodeSystemRecords(records);
    }

    /**
     * Probes the local previous values required by a historical write batch.
     *
     * <p>Every key whose previous value is required is probed at most once. Local values and
     * deletes are decoded into the returned collection, while true local misses are exposed for
     * lake lookup. Records that establish their result without a previous value are skipped.
     */
    LocalValueLookupResult probeLocalPreviousValues(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            KvStateAccessor stateAccessor,
            String originalPartitionName)
            throws Exception {
        WriteContext writeContext = createWriteContext(kvRecords, targetColumns, mergeMode);

        LocalValueLookupResult localLookupResult =
                new LocalValueLookupResult(valueDecoder, lakeValueDecoder);
        Set<ByteArrayWrapper> probedKeys = new HashSet<>();
        KvRecordBatch.ReadContext readContext =
                KvRecordReadContext.createReadContext(kvFormat, schemaGetter);
        for (KvRecord kvRecord : kvRecords.records(readContext)) {
            byte[] primaryKey = BytesUtils.toArray(kvRecord.getKey());
            ByteArrayWrapper wrappedKey = new ByteArrayWrapper(primaryKey);
            if (kvRecord.getRow() == null) {
                if (shouldIgnoreDeletion(writeContext.rowMerger)) {
                    continue;
                }
            } else if (canSkipOldValueLookup(
                    writeContext.rowMerger, writeContext.autoIncrementUpdater)) {
                // A full-row WAL upsert establishes the state without reading its previous value.
                probedKeys.add(wrappedKey);
                continue;
            }

            // Probe local state only for the first record that needs a previous value. A true local
            // miss schedules one lake lookup shared by all records for this key in the batch.
            if (probedKeys.add(wrappedKey)) {
                localLookupResult.add(
                        primaryKey,
                        stateAccessor.lookupLocal(
                                stateAccessor.encodeKey(primaryKey, originalPartitionName)));
            }
        }
        return localLookupResult;
    }

    private WriteContext createWriteContext(
            KvRecordBatch kvRecords, @Nullable int[] targetColumns, MergeMode mergeMode) {
        if (skipUnchangedUpsert && mergeMode == MergeMode.OVERWRITE) {
            throw new InvalidTableException(
                    "MergeMode.OVERWRITE cannot be used with table.upsert.skip-unchanged enabled.");
        }

        if (deduplicating) {
            throw new InvalidTableException("Deduplicating log tables require ProduceLog.");
        }
        SchemaInfo schemaInfo = schemaGetter.getLatestSchemaInfo();
        Schema latestSchema = schemaInfo.getSchema();
        short latestSchemaId = (short) schemaInfo.getSchemaId();
        validateSchemaId(kvRecords.schemaId(), latestSchemaId);

        AutoIncrementUpdater autoIncrementUpdater =
                autoIncrementManager.getUpdaterForSchema(kvFormat, latestSchemaId);
        autoIncrementUpdater.validateTargetColumns(targetColumns);

        // OVERWRITE bypasses the configured merge engine for undo recovery.
        RowMerger configuredRowMerger =
                (mergeMode == MergeMode.OVERWRITE)
                        ? overwriteRowMerger.configureTargetColumns(
                                targetColumns, latestSchemaId, latestSchema)
                        : rowMerger.configureTargetColumns(
                                targetColumns, latestSchemaId, latestSchema);
        return new WriteContext(
                latestSchema, latestSchemaId, autoIncrementUpdater, configuredRowMerger);
    }

    private static void validateDeduplicationRow(Schema schema, InternalRow row) {
        for (int field = 0; field < schema.getColumns().size(); field++) {
            Schema.Column column = schema.getColumns().get(field);
            if (!column.getDataType().isNullable() && row.isNullAt(field)) {
                throw new InvalidTableException("Column must not be null: " + column.getName());
            }
        }
    }

    @FunctionalInterface
    private interface WalBatchWriter {
        void write(WalBuilder builder, long startOffset, @Nullable byte[] marker) throws Exception;
    }

    private void validateSchemaId(short schemaIdOfNewData, short latestSchemaId) {
        if (schemaIdOfNewData > latestSchemaId || schemaIdOfNewData < 0) {
            throw new SchemaNotExistException(
                    "Invalid schema id: "
                            + schemaIdOfNewData
                            + ", latest schema id: "
                            + latestSchemaId);
        }
    }

    private long processKvRecords(
            KvRecordBatch kvRecords,
            short schemaIdOfNewData,
            RowMerger currentMerger,
            AutoIncrementUpdater autoIncrementUpdater,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long startLogOffset,
            KvStateAccessor stateAccessor,
            @Nullable String originalPartitionName,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        long logOffset = startLogOffset;

        // TODO: reuse the read context
        KvRecordBatch.ReadContext readContext =
                KvRecordReadContext.createReadContext(kvFormat, schemaGetter);

        for (KvRecord kvRecord : kvRecords.records(readContext)) {
            ByteBuffer primaryKey = kvRecord.getKey();
            KvPreWriteBuffer.Key key = stateAccessor.encodeKey(primaryKey, originalPartitionName);
            BinaryRow row = kvRecord.getRow();

            if (row == null) {
                logOffset =
                        processDeletion(
                                key,
                                currentMerger,
                                walBuilder,
                                latestSchemaRow,
                                logOffset,
                                stateAccessor,
                                primaryKey,
                                historicalValueLookup);
            } else {
                logOffset =
                        processUpsert(
                                key,
                                new BinaryValue(schemaIdOfNewData, row),
                                currentMerger,
                                autoIncrementUpdater,
                                walBuilder,
                                latestSchemaRow,
                                logOffset,
                                stateAccessor,
                                primaryKey,
                                historicalValueLookup);
            }
        }
        return logOffset;
    }

    private long processDeletion(
            KvPreWriteBuffer.Key key,
            RowMerger currentMerger,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            KvStateAccessor stateAccessor,
            ByteBuffer primaryKey,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        if (shouldIgnoreDeletion(currentMerger)) {
            return logOffset;
        }

        BinaryValue oldValue =
                getPreviousValue(key, primaryKey, stateAccessor, historicalValueLookup);
        if (oldValue == null) {
            LOG.debug(
                    "The specific key can't be found in kv tablet although the kv record is for deletion, "
                            + "ignore it directly as it doesn't exist in the kv tablet yet.");
            return logOffset;
        }

        BinaryValue newValue = currentMerger.delete(oldValue);

        boolean skipWrite =
                skipUnchangedUpsert
                        && newValue != null
                        && BytewiseRowEqualizer.equals(oldValue, newValue);
        if (skipWrite) {
            return logOffset;
        }

        // if newValue is null, it means the row should be deleted
        if (newValue == null) {
            return applyDelete(
                    key, oldValue, walBuilder, latestSchemaRow, logOffset, stateAccessor);
        } else {
            return applyUpdate(
                    key, oldValue, newValue, walBuilder, latestSchemaRow, logOffset, stateAccessor);
        }
    }

    private long processUpsert(
            KvPreWriteBuffer.Key key,
            BinaryValue currentValue,
            RowMerger currentMerger,
            AutoIncrementUpdater autoIncrementUpdater,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            KvStateAccessor stateAccessor,
            ByteBuffer primaryKey,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        if (canSkipOldValueLookup(currentMerger, autoIncrementUpdater)) {
            return applyUpdate(
                    key, null, currentValue, walBuilder, latestSchemaRow, logOffset, stateAccessor);
        }

        BinaryValue oldValue =
                getPreviousValue(key, primaryKey, stateAccessor, historicalValueLookup);
        if (oldValue == null) {
            BinaryValue valueToInsert = currentMerger.merge(null, currentValue);
            return applyInsert(
                    key,
                    valueToInsert,
                    walBuilder,
                    latestSchemaRow,
                    logOffset,
                    autoIncrementUpdater,
                    stateAccessor);
        }

        BinaryValue newValue = currentMerger.merge(oldValue, currentValue);

        boolean skipWrite =
                skipUnchangedUpsert
                        ? BytewiseRowEqualizer.equals(oldValue, newValue)
                        : newValue == oldValue;
        if (skipWrite) {
            // no actual change, skip this record
            return logOffset;
        }

        return applyUpdate(
                key, oldValue, newValue, walBuilder, latestSchemaRow, logOffset, stateAccessor);
    }

    private long applyDelete(
            KvPreWriteBuffer.Key key,
            BinaryValue oldValue,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            KvStateAccessor stateAccessor)
            throws Exception {
        walBuilder.append(ChangeType.DELETE, latestSchemaRow.replaceRow(oldValue.row));
        stateAccessor.delete(key, logOffset);
        return logOffset + 1;
    }

    private long appendDeduplicatedRow(
            KvPreWriteBuffer.Key key,
            InternalRow row,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            byte[] marker,
            KvStateAccessor stateAccessor)
            throws Exception {
        if (stateAccessor.lookupLocal(key).isPresent()) {
            return logOffset;
        }
        walBuilder.append(ChangeType.INSERT, latestSchemaRow.replaceRow(row));
        stateAccessor.insert(key, marker, logOffset);
        return logOffset + 1;
    }

    private long applyInsert(
            KvPreWriteBuffer.Key key,
            BinaryValue currentValue,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            AutoIncrementUpdater autoIncrementUpdater,
            KvStateAccessor stateAccessor)
            throws Exception {
        BinaryValue newValue = autoIncrementUpdater.updateAutoIncrementColumns(currentValue);
        walBuilder.append(ChangeType.INSERT, latestSchemaRow.replaceRow(newValue.row));
        stateAccessor.insert(key, stateValueEncoder.encodeValue(newValue, logOffset), logOffset);
        return logOffset + 1;
    }

    private long applyUpdate(
            KvPreWriteBuffer.Key key,
            @Nullable BinaryValue oldValue,
            BinaryValue newValue,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            KvStateAccessor stateAccessor)
            throws Exception {
        if (changelogImage == ChangelogImage.WAL) {
            walBuilder.append(ChangeType.UPDATE_AFTER, latestSchemaRow.replaceRow(newValue.row));
            stateAccessor.update(
                    key, stateValueEncoder.encodeValue(newValue, logOffset), logOffset);
            return logOffset + 1;
        } else {
            walBuilder.append(ChangeType.UPDATE_BEFORE, latestSchemaRow.replaceRow(oldValue.row));
            walBuilder.append(ChangeType.UPDATE_AFTER, latestSchemaRow.replaceRow(newValue.row));
            long updateAfterOffset = logOffset + 1;
            stateAccessor.update(
                    key,
                    stateValueEncoder.encodeValue(newValue, updateAfterOffset),
                    updateAfterOffset);
            return logOffset + 2;
        }
    }

    /**
     * Returns the previous value through the state accessor, using saved results as the fallback
     * for historical writes.
     *
     * @param localStateKey the physical key used by the local prewrite buffer and RocksDB
     * @param primaryKey the logical primary key buffer, copied only for historical fallback
     * @return the previous value, or null if the key is absent or locally marked as deleted
     */
    private BinaryValue getPreviousValue(
            KvPreWriteBuffer.Key localStateKey,
            ByteBuffer primaryKey,
            KvStateAccessor stateAccessor,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        return stateAccessor.lookup(
                localStateKey,
                valueDecoder,
                historicalValueLookup == null
                        ? null
                        : () -> historicalValueLookup.lookup(BytesUtils.toArray(primaryKey)));
    }

    private boolean canSkipOldValueLookup(
            RowMerger currentMerger, AutoIncrementUpdater autoIncrementUpdater) {
        // A full-row WAL upsert does not need the old value: its result is always the incoming row,
        // and WAL mode emits only UPDATE_AFTER. Partial updates and auto-increment writes still
        // need the old value to construct the final row or distinguish an insert from an update.
        return changelogImage == ChangelogImage.WAL
                && !autoIncrementUpdater.hasAutoIncrement()
                && currentMerger instanceof DefaultRowMerger;
    }

    private static boolean shouldIgnoreDeletion(RowMerger currentMerger) {
        DeleteBehavior deleteBehavior = currentMerger.deleteBehavior();
        if (deleteBehavior == DeleteBehavior.IGNORE) {
            return true;
        } else if (deleteBehavior == DeleteBehavior.DISABLE) {
            throw new DeletionDisabledException(
                    "Delete operations are disabled for this table. "
                            + "The table.delete.behavior is set to 'disable'.");
        }
        return false;
    }

    private WalBuilder createWalBuilder(int schemaId, RowType rowType) throws Exception {
        switch (logFormat) {
            case INDEXED:
                if (kvFormat == KvFormat.COMPACTED && !deduplicating) {
                    // convert from compacted row to indexed row is time cost, and gain
                    // less benefits, currently we won't support compacted as kv format and
                    // indexed as cdc log format.
                    // so in here we throw exception directly
                    throw new IllegalArgumentException(
                            "Primary Key Table with COMPACTED kv format doesn't support INDEXED cdc log format.");
                }
                return deduplicating
                        ? new IndexWalBuilder(schemaId, memorySegmentPool, rowType)
                        : new IndexWalBuilder(schemaId, memorySegmentPool);
            case COMPACTED:
                return new CompactedWalBuilder(schemaId, rowType, memorySegmentPool);
            case ARROW:
                return new ArrowWalBuilder(
                        schemaId,
                        arrowWriterProvider.getOrCreateWriter(
                                tableBucket.getTableId(),
                                schemaId,
                                // we don't limit size of the arrow batch, because all the
                                // changelogs should be in a single batch
                                Integer.MAX_VALUE,
                                rowType,
                                arrowCompressionInfo),
                        memorySegmentPool,
                        false);
            default:
                throw new IllegalArgumentException("Unsupported log format: " + logFormat);
        }
    }

    /** Reads only the key buffers, with row access at target-schema field indices. */
    private static final class ArrowDeduplicationContext implements AutoCloseable {
        private final int schemaId;
        private final LogRecordReadContext readContext;
        private final KeyEncoder keyEncoder;
        private final KeyEncoder bucketKeyEncoder;
        private final boolean reuseBucketKey;
        private final BucketingFunction bucketingFunction;
        @Nullable private final RowPartitionGetter partitionGetter;
        private final int[] dedupKeyIndexes;
        private final String[] dedupKeyNames;

        private ArrowDeduplicationContext(TableInfo tableInfo, SchemaGetter schemaGetter) {
            this.schemaId = tableInfo.getSchemaId();
            RowType rowType = tableInfo.getRowType();
            List<String> partitionKeys = tableInfo.getPartitionKeys();
            List<String> stateKeys = new ArrayList<>(tableInfo.getDeduplicationKeys());
            stateKeys.removeAll(partitionKeys);
            boolean defaultBucketKey = tableInfo.isDefaultBucketKey();
            this.keyEncoder =
                    KeyEncoder.ofPrimaryKeyEncoder(
                            rowType, stateKeys, tableInfo.getTableConfig(), defaultBucketKey);
            this.bucketKeyEncoder =
                    KeyEncoder.ofBucketKeyEncoder(
                            rowType,
                            tableInfo.getBucketKeys(),
                            tableInfo.getTableConfig(),
                            defaultBucketKey,
                            keyEncoder);
            this.reuseBucketKey = bucketKeyEncoder == keyEncoder;
            this.bucketingFunction =
                    BucketingFunction.of(
                            tableInfo.getTableConfig().getDataLakeFormat().orElse(null));
            this.partitionGetter =
                    partitionKeys.isEmpty() ? null : new RowPartitionGetter(rowType, partitionKeys);
            this.dedupKeyNames = tableInfo.getDeduplicationKeys().toArray(new String[0]);
            this.dedupKeyIndexes =
                    tableInfo.getDeduplicationKeys().stream()
                            .mapToInt(rowType::getFieldIndex)
                            .toArray();
            this.readContext =
                    LogRecordReadContext.createReadContext(
                            tableInfo,
                            true,
                            LogRecordReadContext.SchemaResolution.TARGET,
                            Projection.of(dedupKeyIndexes),
                            schemaGetter,
                            null);
        }

        private byte[] validateAndEncodeKey(
                InternalRow row, String partitionName, int bucketCount, int bucketId) {
            for (int index = 0; index < dedupKeyIndexes.length; index++) {
                if (row.isNullAt(dedupKeyIndexes[index])) {
                    throw new InvalidTableException(
                            "Column must not be null: " + dedupKeyNames[index]);
                }
            }
            if (partitionGetter != null
                    && !Objects.equals(partitionName, partitionGetter.getPartition(row))) {
                throw new InvalidTableException("ProduceLog row does not match its partition.");
            }
            byte[] bucketKey = bucketKeyEncoder.encodeKey(row);
            if (bucketingFunction.bucketing(bucketKey, bucketCount) != bucketId) {
                throw new InvalidTableException("ProduceLog row does not match its bucket.");
            }
            return reuseBucketKey ? bucketKey : keyEncoder.encodeKey(row);
        }

        @Override
        public void close() {
            readContext.close();
        }
    }

    private static final class WriteContext {
        private final Schema latestSchema;
        private final short latestSchemaId;
        private final AutoIncrementUpdater autoIncrementUpdater;
        private final RowMerger rowMerger;

        private WriteContext(
                Schema latestSchema,
                short latestSchemaId,
                AutoIncrementUpdater autoIncrementUpdater,
                RowMerger rowMerger) {
            this.latestSchema = latestSchema;
            this.latestSchemaId = latestSchemaId;
            this.autoIncrementUpdater = autoIncrementUpdater;
            this.rowMerger = rowMerger;
        }
    }
}
