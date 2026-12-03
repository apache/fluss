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
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.DeletionDisabledException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.memory.MemorySegmentPool;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordReadContext;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.PaddingRow;
import org.apache.fluss.row.arrow.ArrowWriterProvider;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.RowEncoder;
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
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArrayWrapper;
import org.apache.fluss.utils.BytesUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.function.ThrowingRunnable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongConsumer;

import static org.apache.fluss.utils.Preconditions.checkArgument;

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
public final class KvWriteProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(KvWriteProcessor.class);

    private final TableBucket tableBucket;
    private final LogTablet logTablet;
    private final ArrowWriterProvider arrowWriterProvider;
    private final MemorySegmentPool memorySegmentPool;
    private final LogFormat logFormat;
    private final KvFormat kvFormat;
    // defines how to merge rows on the same primary key
    private final RowMerger rowMerger;
    // Pre-created DefaultRowMerger for OVERWRITE mode (undo recovery scenarios)
    // This avoids creating a new instance on every putAsLeader call
    private final RowMerger overwriteRowMerger;
    private final ArrowCompressionInfo arrowCompressionInfo;
    private final SchemaGetter schemaGetter;
    // the changelog image mode for this tablet
    private final ChangelogImage changelogImage;
    private final AutoIncrementManager autoIncrementManager;
    private final KvStateValueEncoder stateValueEncoder;
    private final ValueDecoder valueDecoder;
    private final ValueDecoder lakeValueDecoder;
    @Nullable private final RowTtlTimestampProvider rowTtlTimestampProvider;
    private final Clock clock;
    private final boolean skipUnchangedUpsert;

    private final TableConfig tableConfig;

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
            ValueDecoder valueDecoder,
            @Nullable RowTtlTimestampProvider rowTtlTimestampProvider,
            Clock clock,
            boolean skipUnchangedUpsert,
            TableConfig tableConfig) {
        this.tableConfig = tableConfig;
        this.tableBucket = tableBucket;
        this.logTablet = logTablet;
        this.arrowWriterProvider = arrowWriterProvider;
        this.memorySegmentPool = memorySegmentPool;
        this.logFormat = logTablet.getLogFormat();
        this.kvFormat = kvFormat;
        this.rowMerger = rowMerger;
        // Pre-create DefaultRowMerger for OVERWRITE mode to avoid creating new instances
        // on every putAsLeader call. Used for undo recovery scenarios.
        this.overwriteRowMerger = new DefaultRowMerger(kvFormat, DeleteBehavior.ALLOW);
        this.arrowCompressionInfo = arrowCompressionInfo;
        this.schemaGetter = schemaGetter;
        this.changelogImage = changelogImage;
        this.autoIncrementManager = autoIncrementManager;
        this.stateValueEncoder = stateValueEncoder;
        this.valueDecoder = valueDecoder;
        this.lakeValueDecoder = new ValueDecoder(schemaGetter, kvFormat, KvValueLayout.PLAIN);
        this.rowTtlTimestampProvider = rowTtlTimestampProvider;
        this.clock = clock;
        this.skipUnchangedUpsert = skipUnchangedUpsert;
    }

    byte[] encodeInternalKey(KvNamespace namespace, InternalRow logicalKey) {
        checkArgument(
                tableConfig.getKvKeyLayout() == KvKeyLayout.NAMESPACED,
                "Internal namespace lookup requires NAMESPACED layout");
        Schema schema =
                namespace == KvNamespace.DATA
                        ? schemaGetter.getLatestSchemaInfo().getSchema()
                        : namespace.schema();
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        schema.getRowType(),
                        schema.getPrimaryKey().get().getColumnNames(),
                        tableConfig,
                        true);
        return tableConfig.getKvKeyLayout().encode(namespace, encoder.encodeKey(logicalKey));
    }

    private static final class InternalEncoding {
        final KeyEncoder keys;
        final RowEncoder rows;
        final InternalRow.FieldGetter[] getters;

        InternalEncoding(Schema schema, TableConfig config, KvFormat format) {
            keys =
                    KeyEncoder.ofPrimaryKeyEncoder(
                            schema.getRowType(),
                            schema.getPrimaryKey().get().getColumnNames(),
                            config,
                            true);
            rows =
                    RowEncoder.create(
                            format, schema.getRowType().getChildren().toArray(new DataType[0]));
            getters = InternalRow.createFieldGetters(schema.getRowType());
        }

        BinaryRow encode(InternalRow row) {
            rows.startNewRow();
            for (int i = 0; i < getters.length; i++) {
                rows.encodeField(i, getters[i].getFieldOrNull(row));
            }
            return rows.finishRow();
        }
    }

    public LogAppendInfo putInternalAsLeader(
            List<KvMutation> mutations, KvStateAccessor stateAccessor, LongConsumer admission)
            throws Exception {
        checkArgument(
                tableConfig.getKvKeyLayout() == KvKeyLayout.NAMESPACED,
                "Internal namespace mutations require NAMESPACED layout");
        int schemaId = schemaGetter.getLatestSchemaInfo().getSchemaId();
        Schema dataSchema = schemaGetter.getSchema(schemaId);
        long startOffset = logTablet.localLogEndOffset();
        Map<KvNamespace, InternalEncoding> encodings = new EnumMap<>(KvNamespace.class);
        List<KvPreWriteBuffer.Key> keys = new ArrayList<>(mutations.size());
        List<byte[]> values = new ArrayList<>(mutations.size());
        long bytes = 0;
        for (int i = 0; i < mutations.size(); i++) {
            KvMutation mutation = mutations.get(i);
            InternalEncoding encoding =
                    encodings.computeIfAbsent(
                            mutation.namespace,
                            namespace ->
                                    new InternalEncoding(
                                            namespace == KvNamespace.DATA
                                                    ? dataSchema
                                                    : namespace.schema(),
                                            tableConfig,
                                            kvFormat));
            byte[] key =
                    tableConfig
                            .getKvKeyLayout()
                            .encode(mutation.namespace, encoding.keys.encodeKey(mutation.row));
            byte[] value =
                    mutation.changeType == ChangeType.DELETE
                            ? null
                            : stateValueEncoder.encodeValue(
                                    new BinaryValue(
                                            (short)
                                                    (mutation.namespace == KvNamespace.DATA
                                                            ? schemaId
                                                            : mutation.namespace.schemaId()),
                                            encoding.encode(mutation.row)),
                                    startOffset + i);
            keys.add(KvPreWriteBuffer.Key.of(key));
            values.add(value);
            bytes += key.length + (value == null ? 0L : value.length);
        }
        admission.accept(bytes);
        CompactedWalBuilder builder =
                new CompactedWalBuilder(schemaId, dataSchema.getRowType(), memorySegmentPool)
                        .withNamespacedLayout();
        return appendWal(
                builder,
                stateAccessor,
                startOffset,
                () -> {
                    long offset = startOffset;
                    for (KvMutation mutation : mutations) {
                        int index = (int) (offset - startOffset);
                        KvPreWriteBuffer.Key key = keys.get(index);
                        byte[] value = values.get(index);
                        builder.append(mutation.namespace, mutation.changeType, mutation.row);
                        if (mutation.namespace != KvNamespace.DATA) {
                            stateAccessor.putSystem(mutation.changeType, key, value, offset);
                        } else if (mutation.changeType == ChangeType.UPDATE_AFTER) {
                            stateAccessor.update(key, value, offset);
                        } else if (mutation.changeType == ChangeType.DELETE) {
                            stateAccessor.delete(key, offset);
                        } else {
                            stateAccessor.insert(key, value, offset);
                        }
                        offset++;
                    }
                });
    }

    /** Processes a KV batch against the supplied state and appends its WAL. */
    public LogAppendInfo putAsLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            KvStateAccessor stateAccessor,
            @Nullable String originalPartitionName,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        WriteContext writeContext = createWriteContext(kvRecords, targetColumns, mergeMode);
        RowType latestRowType = writeContext.latestSchema.getRowType();
        WalBuilder walBuilder = createWalBuilder(writeContext.latestSchemaId, latestRowType);
        walBuilder.setWriterState(kvRecords.writerId(), kvRecords.batchSequence());
        // we only support ADD COLUMN LAST, so the BinaryRow after RowMerger is
        // only has fewer ending columns than latest schema, so we pad nulls to
        // the end of the BinaryRow to get the latest schema row.
        PaddingRow latestSchemaRow = new PaddingRow(latestRowType.getFieldCount());
        // get offset to track the offset corresponded to the kv record
        long logEndOffsetOfPrevBatch = logTablet.localLogEndOffset();

        return appendWal(
                walBuilder,
                stateAccessor,
                logEndOffsetOfPrevBatch,
                () -> {
                    if (rowTtlTimestampProvider != null) {
                        rowTtlTimestampProvider.prepareForBatch(clock.milliseconds());
                    }
                    processKvRecords(
                            kvRecords,
                            kvRecords.schemaId(),
                            writeContext.rowMerger,
                            writeContext.autoIncrementUpdater,
                            walBuilder,
                            latestSchemaRow,
                            logEndOffsetOfPrevBatch,
                            stateAccessor,
                            originalPartitionName,
                            historicalValueLookup);
                });
    }

    private LogAppendInfo appendWal(
            WalBuilder walBuilder,
            KvStateAccessor stateAccessor,
            long startOffset,
            ThrowingRunnable<Exception> apply)
            throws Exception {
        try {
            apply.run();
            // Empty batches must also be appended to keep writer sequences continuous.
            LogAppendInfo info = logTablet.appendAsLeader(walBuilder.build());
            if (info.duplicated()) {
                stateAccessor.truncateTo(startOffset, TruncateReason.DUPLICATED);
            }
            return info;
        } catch (Throwable t) {
            // TODO: Do not truncate buffered state if the WAL append already succeeded.
            stateAccessor.truncateTo(startOffset, TruncateReason.ERROR);
            throw t;
        } finally {
            walBuilder.deallocate();
        }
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

    private void validateSchemaId(short schemaIdOfNewData, short latestSchemaId) {
        if (schemaIdOfNewData > latestSchemaId || schemaIdOfNewData < 0) {
            throw new SchemaNotExistException(
                    "Invalid schema id: "
                            + schemaIdOfNewData
                            + ", latest schema id: "
                            + latestSchemaId);
        }
    }

    private void processKvRecords(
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
            byte[] keyBytes = BytesUtils.toArray(kvRecord.getKey());
            KvPreWriteBuffer.Key key = stateAccessor.encodeKey(keyBytes, originalPartitionName);
            BinaryRow row = kvRecord.getRow();
            BinaryValue currentValue = row == null ? null : new BinaryValue(schemaIdOfNewData, row);

            if (currentValue == null) {
                logOffset =
                        processDeletion(
                                key,
                                currentMerger,
                                walBuilder,
                                latestSchemaRow,
                                logOffset,
                                stateAccessor,
                                keyBytes,
                                historicalValueLookup);
            } else {
                logOffset =
                        processUpsert(
                                key,
                                currentValue,
                                currentMerger,
                                autoIncrementUpdater,
                                walBuilder,
                                latestSchemaRow,
                                logOffset,
                                stateAccessor,
                                keyBytes,
                                historicalValueLookup);
            }
        }
    }

    private long processDeletion(
            KvPreWriteBuffer.Key key,
            RowMerger currentMerger,
            WalBuilder walBuilder,
            PaddingRow latestSchemaRow,
            long logOffset,
            KvStateAccessor stateAccessor,
            byte[] primaryKey,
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
            byte[] primaryKey,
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
     * @param localStateKey the key used by the local prewrite buffer and RocksDB; it wraps {@code
     *     primaryKey} for a normal partition and adds the original partition namespace for a
     *     historical partition
     * @param primaryKey the encoded bytes of the logical primary key, without the historical
     *     partition namespace
     * @return the previous value, or null if the key is absent or locally marked as deleted
     */
    private BinaryValue getPreviousValue(
            KvPreWriteBuffer.Key localStateKey,
            byte[] primaryKey,
            KvStateAccessor stateAccessor,
            @Nullable HistoricalValueLookup historicalValueLookup)
            throws Exception {
        return stateAccessor.lookup(
                localStateKey,
                valueDecoder,
                historicalValueLookup == null
                        ? null
                        : () -> historicalValueLookup.lookup(primaryKey));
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
                if (kvFormat == KvFormat.COMPACTED) {
                    // convert from compacted row to indexed row is time cost, and gain
                    // less benefits, currently we won't support compacted as kv format and
                    // indexed as cdc log format.
                    // so in here we throw exception directly
                    throw new IllegalArgumentException(
                            "Primary Key Table with COMPACTED kv format doesn't support INDEXED cdc log format.");
                }
                return new IndexWalBuilder(schemaId, memorySegmentPool);
            case COMPACTED:
                CompactedWalBuilder builder =
                        new CompactedWalBuilder(schemaId, rowType, memorySegmentPool);
                return tableConfig.getKvKeyLayout() == KvKeyLayout.NAMESPACED
                        ? builder.withNamespacedLayout()
                        : builder;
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
