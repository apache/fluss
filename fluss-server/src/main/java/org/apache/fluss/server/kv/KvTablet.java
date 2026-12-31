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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.memory.MemorySegmentPool;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.kv.autoinc.AutoIncIDRange;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager;
import org.apache.fluss.server.kv.historical.HistoricalKvTombstone;
import org.apache.fluss.server.kv.historical.HistoricalValueLookup;
import org.apache.fluss.server.kv.historical.LocalValueLookupResult;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.PreparedFlush;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.rocksdb.RocksDBKvBuilder;
import org.apache.fluss.server.kv.rocksdb.RocksDBMemoryManager;
import org.apache.fluss.server.kv.rocksdb.RocksDBPrefixBloomUtils;
import org.apache.fluss.server.kv.rocksdb.RocksDBResourceContainer;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatistics;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatisticsRegistry;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.kv.snapshot.KvFileHandleAndLocalPath;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataUploader;
import org.apache.fluss.server.kv.snapshot.RocksIncrementalSnapshot;
import org.apache.fluss.server.kv.snapshot.TabletState;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.server.utils.ResourceGuard;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.function.FunctionWithException;

import io.github.fluss_contrib.rocksdb.AbstractCompactionFilterFactory;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.PrefixLayout;
import io.github.fluss_contrib.rocksdb.RateLimiter;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.fluss.utils.concurrent.LockUtils.inReadLock;
import static org.apache.fluss.utils.concurrent.LockUtils.inWriteLock;

/** A kv tablet which presents a unified view of kv storage. */
@ThreadSafe
public final class KvTablet {
    private static final Logger LOG = LoggerFactory.getLogger(KvTablet.class);

    private static final long MIN_FLUSH_RETRY_DELAY_MS = 100L;

    private static final long MAX_FLUSH_RETRY_DELAY_MS = 1_000L;

    /**
     * Number of backoff doublings after which the retry delay saturates at {@link
     * #MAX_FLUSH_RETRY_DELAY_MS}. Derived from the delay bounds so that {@code
     * MIN_FLUSH_RETRY_DELAY_MS << shift} can never overflow: the shifted value is bounded by {@code
     * 2 * MAX_FLUSH_RETRY_DELAY_MS}.
     */
    private static final int MAX_FLUSH_RETRY_BACKOFF_SHIFT =
            64 - Long.numberOfLeadingZeros(MAX_FLUSH_RETRY_DELAY_MS / MIN_FLUSH_RETRY_DELAY_MS);

    private static final long ROW_COUNT_DISABLED = -1;

    // Retain recent historical KV state within this WAL offset distance of lake progress.
    // TODO: Consider time-based retention after lake coverage is confirmed.
    private static final long HISTORICAL_KV_RETENTION_OFFSET_DISTANCE = 60_000L;

    /**
     * KV entry budget per native write of the asynchronous flush; mirrors the batching capacity of
     * {@code RocksDBWriteBatchWrapper} (hundreds of keys per write batch is RocksDB best practice).
     * The budget is checked after each complete WAL batch to keep its KV mutations atomic.
     */
    private static final int TARGET_ENTRIES_PER_NATIVE_WRITE = 500;

    private final PhysicalTablePath physicalPath;
    private final KvKeyLayout keyLayout;
    private final TableBucket tableBucket;
    private final boolean historicalPartition;

    private final LogTablet logTablet;

    private final File kvTabletDir;
    private final long writeBatchSize;
    private final RocksDBKv rocksDBKv;
    private final KvPreWriteBuffer kvPreWriteBuffer;
    private final KvStateAccessor kvStateAccessor;
    private final KvWriteProcessor kvWriteProcessor;
    private final TabletServerMetricGroup serverMetricGroup;
    private final KvFlushScheduler kvFlushScheduler;
    private final boolean closeFlushScheduler;

    // A lock that guards all modifications to the kv.
    private final ReadWriteLock kvLock = new ReentrantReadWriteLock();
    private final KvValueLayout kvValueLayout;
    private final KvStateValueEncoder stateValueEncoder;
    private final Supplier<KvValueReader> valueReaderFactory;
    @Nullable private final KvVisibilityFilter visibilityFilter;
    private final AtomicLong historicalCleanupOffset;
    @Nullable private final RowTtlTimestampProvider rowTtlTimestampProvider;
    private final boolean rowTtlEnabled;
    private final AutoIncrementManager autoIncrementManager;

    // RocksDB statistics accessor for this tablet
    @Nullable private final RocksDBStatistics rocksDBStatistics;

    // the deletion vector state of the bucket, null without deletion vectors
    @Nullable private final DeletionVectorManager deletionVectorManager;

    // Serializes replacing the materialized view with publishing its offset. A retry can
    // finish the next native write while the previous flush callback is advancing the HW.
    private final Object viewLock = new Object();

    @Nullable private volatile KvReadableSnapshot materializedView;
    @Nullable private volatile KvReadableSnapshot committedView;

    private final long initialRowCount;

    @GuardedBy("kvLock")
    private FlushState flushState = FlushState.IDLE;

    @GuardedBy("kvLock")
    private long requestedFlushOffset = 0;

    @GuardedBy("kvLock")
    private int flushRetryAttempts = 0;

    /** Invoked after each flush that made progress; set at construction time by the owner. */
    private volatile @Nullable Runnable flushCompleteListener;

    private volatile @Nullable FatalErrorHandler asyncFatalErrorHandler;

    // A native write may succeed before opening its read point fails. Never checkpoint
    // the newer database with the old view's metadata while fatal shutdown is pending.
    @GuardedBy("kvLock")
    private boolean materializationFailed;

    @Nullable private Runnable beforeNativeWrite;

    // Writes require kvLock; readers and high watermark updates check this flag without it.
    private volatile boolean isClosed = false;

    // isClosed stops admission; this future also waits for the native resources to be released.
    private final CompletableFuture<Void> closeCompletion = new CompletableFuture<>();

    private KvTablet(
            PhysicalTablePath physicalPath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            TabletServerMetricGroup serverMetricGroup,
            RocksDBKv rocksDBKv,
            long writeBatchSize,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            KvKeyLayout keyLayout,
            KvValueLayout kvValueLayout,
            AtomicLong historicalCleanupOffset,
            @Nullable RocksDBStatistics rocksDBStatistics,
            KvFlushScheduler kvFlushScheduler,
            boolean closeFlushScheduler,
            @Nullable Runnable flushCompleteListener,
            AutoIncrementManager autoIncrementManager,
            @Nullable RowTtlTimestampProvider rowTtlTimestampProvider,
            @Nullable ToLongFunction<BinaryRow> valueTagProvider,
            Clock clock,
            boolean rowTtlEnabled,
            boolean skipUnchangedUpsert,
            @Nullable KeyExcludedValueCodec projectedValueCodec,
            @Nullable KvVisibilityFilter visibilityFilter,
            @Nullable DeletionVectorManager deletionVectorManager,
            BooleanSupplier batchOldValueLookupEnabled) {
        this.keyLayout = keyLayout;
        this.physicalPath = physicalPath;
        this.tableBucket = tableBucket;
        this.historicalPartition =
                HISTORICAL_PARTITION_VALUE.equals(physicalPath.getPartitionName());
        this.logTablet = logTablet;
        this.kvTabletDir = kvTabletDir;
        this.rocksDBKv = rocksDBKv;
        this.writeBatchSize = writeBatchSize;
        this.serverMetricGroup = serverMetricGroup;
        this.kvFlushScheduler = kvFlushScheduler;
        this.closeFlushScheduler = closeFlushScheduler;
        this.kvPreWriteBuffer = new KvPreWriteBuffer(serverMetricGroup);
        this.visibilityFilter = visibilityFilter;
        this.kvStateAccessor =
                new KvStateAccessor(
                        kvPreWriteBuffer,
                        rocksDBKv,
                        historicalPartition,
                        keyLayout,
                        visibilityFilter);
        this.kvValueLayout = kvValueLayout;
        @Nullable ValueDecoder historicalLocalValueDecoder = null;
        KvStateValueDecoder localValueDecoder;
        if (projectedValueCodec == null) {
            ValueEncoder valueEncoder =
                    valueTagProvider == null
                            ? ValueEncoder.forLayout(kvValueLayout)
                            : ValueEncoder.forLayout(kvValueLayout, valueTagProvider);
            KvValueReader fullRowReader = KvValueReader.fullRow(kvValueLayout);
            this.valueReaderFactory = () -> fullRowReader;
            ValueDecoder fullRowValueDecoder =
                    new ValueDecoder(schemaGetter, kvFormat, kvValueLayout);
            localValueDecoder = (key, value) -> fullRowValueDecoder.decodeValue(value);
            historicalLocalValueDecoder = historicalPartition ? fullRowValueDecoder : null;
            // historical state and deletion vectors tag each value with its log offset
            this.stateValueEncoder =
                    historicalPartition || deletionVectorManager != null
                            ? valueEncoder::encodeValue
                            : (value, logOffset) -> valueEncoder.encodeValue(value);
        } else {
            this.valueReaderFactory =
                    () -> KvValueReader.keyExcluded(projectedValueCodec.newDecoder());
            localValueDecoder = projectedValueCodec.newDecoder()::decode;
            KeyExcludedValueCodec.Encoder encoder =
                    projectedValueCodec.newEncoder(valueTagProvider);
            this.stateValueEncoder = (value, logOffset) -> encoder.encode(value);
        }
        this.historicalCleanupOffset = historicalCleanupOffset;
        this.rowTtlTimestampProvider = rowTtlTimestampProvider;
        this.rowTtlEnabled = rowTtlEnabled;
        this.kvWriteProcessor =
                new KvWriteProcessor(
                        tableBucket,
                        logTablet,
                        new ArrowWriterPool(arrowBufferAllocator),
                        memorySegmentPool,
                        kvFormat,
                        rowMerger,
                        arrowCompressionInfo,
                        schemaGetter,
                        changelogImage,
                        autoIncrementManager,
                        stateValueEncoder,
                        historicalLocalValueDecoder,
                        localValueDecoder,
                        rowTtlTimestampProvider,
                        clock,
                        skipUnchangedUpsert,
                        keyLayout,
                        kvValueLayout,
                        deletionVectorManager != null,
                        batchOldValueLookupEnabled);
        this.rocksDBStatistics = rocksDBStatistics;
        this.deletionVectorManager = deletionVectorManager;
        this.autoIncrementManager = autoIncrementManager;
        this.flushCompleteListener = flushCompleteListener;
        // TODO: Support row count for historical partitions.
        // Historical state only contains the WAL tail that has not been tiered to lake, so it
        // cannot maintain a table-level row count.
        this.initialRowCount =
                historicalPartition || changelogImage == ChangelogImage.WAL || rowTtlEnabled
                        ? ROW_COUNT_DISABLED
                        : 0L;
    }

    /**
     * Creates a test tablet with a dedicated flush scheduler. Production tablets are created by
     * {@link KvManager} with a shared scheduler and persisted table metadata.
     */
    @VisibleForTesting
    public static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            AutoIncrementManager autoIncrementManager)
            throws IOException {
        return create(
                tablePath,
                tableBucket,
                logTablet,
                kvTabletDir,
                serverConf,
                serverMetricGroup,
                arrowBufferAllocator,
                memorySegmentPool,
                kvFormat,
                rowMerger,
                arrowCompressionInfo,
                schemaGetter,
                changelogImage,
                sharedRateLimiter,
                null,
                null,
                null,
                null,
                new KvFlushScheduler(serverConf),
                true,
                null,
                null,
                null,
                autoIncrementManager,
                SystemClock.getInstance(),
                new TableConfig(new Configuration()),
                null,
                null,
                null);
    }

    @VisibleForTesting
    static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            RocksDBStatisticsRegistry statisticsRegistry,
            @Nullable RocksDBMemoryManager managedMemory,
            KvFlushScheduler kvFlushScheduler,
            Scheduler deletionVectorScheduler,
            @Nullable Runnable flushCompleteListener,
            AutoIncrementManager autoIncrementManager,
            Clock clock,
            TableInfo tableInfo,
            @Nullable KvValueTagSpec valueTagSpec)
            throws IOException {
        return create(
                tablePath,
                tableBucket,
                logTablet,
                kvTabletDir,
                serverConf,
                serverMetricGroup,
                arrowBufferAllocator,
                memorySegmentPool,
                kvFormat,
                rowMerger,
                arrowCompressionInfo,
                schemaGetter,
                changelogImage,
                sharedRateLimiter,
                sharedBlockCache,
                sharedWriteBufferManager,
                statisticsRegistry,
                managedMemory,
                kvFlushScheduler,
                deletionVectorScheduler,
                flushCompleteListener,
                autoIncrementManager,
                clock,
                tableInfo,
                valueTagSpec,
                null);
    }

    static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            RocksDBStatisticsRegistry statisticsRegistry,
            @Nullable RocksDBMemoryManager managedMemory,
            KvFlushScheduler kvFlushScheduler,
            @Nullable DeletionVectorManager.Factory deletionVectorManagerFactory,
            @Nullable Runnable flushCompleteListener,
            AutoIncrementManager autoIncrementManager,
            Clock clock,
            TableInfo tableInfo,
            @Nullable KvValueTagSpec valueTagSpec,
            @Nullable BooleanSupplier batchOldValueLookupEnabled)
            throws IOException {
        TableConfig tableConfig = tableInfo.getTableConfig();
        PrefixLayout prefixLayout = null;
        if (serverConf.get(ConfigOptions.KV_USE_PREFIX_BLOOM_FILTER)) {
            if (HISTORICAL_PARTITION_VALUE.equals(tablePath.getPartitionName())) {
                LOG.debug(
                        "Prefix Bloom filters disabled for historical KV tablet {} of {}: unsupported partition-name key envelope.",
                        tableBucket,
                        tablePath);
            } else {
                prefixLayout = RocksDBPrefixBloomUtils.createPrefixLayout(tableInfo);
            }
        }
        return create(
                tablePath,
                tableBucket,
                logTablet,
                kvTabletDir,
                serverConf,
                serverMetricGroup,
                arrowBufferAllocator,
                memorySegmentPool,
                kvFormat,
                rowMerger,
                arrowCompressionInfo,
                schemaGetter,
                changelogImage,
                sharedRateLimiter,
                sharedBlockCache,
                sharedWriteBufferManager,
                statisticsRegistry,
                tableConfig.getKvValueEncoding() == KvValueEncoding.KEY_EXCLUDED
                        ? KeyExcludedValueCodec.create(tableInfo, schemaGetter)
                        : null,
                kvFlushScheduler,
                false,
                deletionVectorManagerFactory,
                managedMemory,
                flushCompleteListener,
                autoIncrementManager,
                clock,
                tableConfig,
                prefixLayout,
                valueTagSpec,
                batchOldValueLookupEnabled);
    }

    @VisibleForTesting
    public static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            KvFlushScheduler kvFlushScheduler,
            @Nullable Runnable flushCompleteListener,
            AutoIncrementManager autoIncrementManager,
            Clock clock,
            TableConfig tableConfig)
            throws IOException {
        return create(
                tablePath,
                tableBucket,
                logTablet,
                kvTabletDir,
                serverConf,
                serverMetricGroup,
                arrowBufferAllocator,
                memorySegmentPool,
                kvFormat,
                rowMerger,
                arrowCompressionInfo,
                schemaGetter,
                changelogImage,
                sharedRateLimiter,
                sharedBlockCache,
                null,
                null,
                null,
                kvFlushScheduler,
                false,
                null,
                null,
                flushCompleteListener,
                autoIncrementManager,
                clock,
                tableConfig,
                null,
                null,
                null);
    }

    private static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            @Nullable RocksDBStatisticsRegistry statisticsRegistry,
            @Nullable KeyExcludedValueCodec projectedValueCodec,
            KvFlushScheduler kvFlushScheduler,
            boolean closeFlushScheduler,
            @Nullable DeletionVectorManager.Factory deletionVectorManagerFactory,
            @Nullable RocksDBMemoryManager managedMemory,
            @Nullable Runnable flushCompleteListener,
            AutoIncrementManager autoIncrementManager,
            Clock clock,
            TableConfig tableConfig,
            @Nullable PrefixLayout prefixLayout,
            @Nullable KvValueTagSpec valueTagSpec,
            @Nullable BooleanSupplier batchOldValueLookupEnabled)
            throws IOException {
        checkNotNull(tableConfig, "tableConfig must not be null.");
        boolean initialBatchOldValueLookupEnabled =
                serverConf.get(ConfigOptions.KV_WRITE_BATCH_OLD_VALUE_LOOKUP_ENABLED);
        boolean historicalPartition =
                HISTORICAL_PARTITION_VALUE.equals(tablePath.getPartitionName());
        checkArgument(
                tableConfig.getKvValueEncoding() != KvValueEncoding.KEY_EXCLUDED
                        || (projectedValueCodec != null && !historicalPartition),
                "KEY_EXCLUDED requires table metadata and a normal KV partition.");
        Optional<Duration> rowTtl = tableConfig.getKvTTL();
        if (tableConfig.getKvKeyLayout() == KvKeyLayout.NAMESPACED) {
            checkArgument(
                    kvFormat == KvFormat.COMPACTED, "Namespaced KV requires COMPACTED format");
            checkArgument(
                    tablePath.getPartitionName() == null,
                    "Namespaced KV storage requires a non-partitioned physical table");
            checkArgument(
                    !tableConfig.getDataLakeFormat().isPresent()
                            && !tableConfig.isDataLakeEnabled(),
                    "Namespaced KV does not support lake tables");
            checkArgument(
                    logTablet.getLogFormat() == LogFormat.COMPACTED
                            || logTablet.getLogFormat() == LogFormat.ARROW,
                    "Namespaced WAL requires ARROW or COMPACTED format");
            checkArgument(!rowTtl.isPresent(), "Namespaced KV does not support TTL");
        }
        KvValueLayout kvValueLayout =
                historicalPartition
                        ? KvValueLayout.TAGGED
                        : KvValueLayout.fromTableConfig(tableConfig);
        checkArgument(
                valueTagSpec == null || (!historicalPartition && !rowTtl.isPresent()),
                "A value tag specification cannot be combined with historical offsets or row TTL");
        if (deletionVectorManagerFactory != null) {
            checkState(
                    !historicalPartition,
                    "Table %s has deletion vectors, which its historical partition cannot keep.",
                    tablePath);
            checkState(
                    kvValueLayout.hasValueTag(),
                    "Table %s has deletion vectors, but its KV value layout %s has no value tag"
                            + " for the version offset of a value.",
                    tablePath,
                    kvValueLayout.version());
            checkArgument(
                    !rowTtl.isPresent() && valueTagSpec == null,
                    "Deletion vectors cannot be combined with row TTL or a value tag"
                            + " specification.");
            checkArgument(
                    projectedValueCodec == null,
                    "Key-excluded KV values cannot carry version offsets.");
        } else {
            boolean requiresValueTag =
                    historicalPartition || valueTagSpec != null || rowTtl.isPresent();
            checkArgument(
                    kvValueLayout.hasValueTag() == requiresValueTag,
                    "Tagged KV storage requires historical offsets, a value tag specification,"
                            + " row TTL, or deletion vectors");
        }
        @Nullable RowTtlTimestampProvider rowTtlTimestampProvider = null;
        @Nullable ToLongFunction<BinaryRow> valueTagProvider = null;
        AtomicLong historicalCleanupOffset = new AtomicLong(0L);
        @Nullable
        Supplier<AbstractCompactionFilterFactory<?>> compactionFilterFactorySupplier = null;
        if (historicalPartition) {
            compactionFilterFactorySupplier =
                    () ->
                            RowTtlCompactionFilterFactory.create(
                                    kvValueLayout,
                                    HISTORICAL_KV_RETENTION_OFFSET_DISTANCE,
                                    () -> historicalCleanupOffset.get() - 1L);
        } else if (valueTagSpec != null) {
            valueTagProvider = valueTagSpec.getTagProvider();
            compactionFilterFactorySupplier = valueTagSpec.getCompactionFilterFactorySupplier();
        } else if (rowTtl.isPresent()) {
            rowTtlTimestampProvider =
                    RowTtlTimestampProvider.create(
                            tableConfig, schemaGetter, ZoneId.systemDefault());
            valueTagProvider = rowTtlTimestampProvider;
            compactionFilterFactorySupplier =
                    () -> RowTtlCompactionFilterFactory.create(kvValueLayout, rowTtl.get(), clock);
        }
        RocksDBKv kv =
                buildRocksDBKv(
                        serverConf,
                        kvTabletDir,
                        sharedRateLimiter,
                        sharedBlockCache,
                        sharedWriteBufferManager,
                        statisticsRegistry,
                        tableBucket.getTableId(),
                        managedMemory,
                        managedMemory == null
                                ? 0L
                                : tableConfig
                                        .getRocksDBManagedMemoryMaxBudgetPerReplica()
                                        .map(MemorySize::getBytes)
                                        .orElse(0L),
                        compactionFilterFactorySupplier,
                        prefixLayout);

        DeletionVectorManager deletionVectorManager = null;
        if (deletionVectorManagerFactory != null) {
            try {
                deletionVectorManager =
                        deletionVectorManagerFactory.create(
                                kv.getBlockCache(), kv.getWriteBufferManager());
            } catch (Throwable t) {
                // the tablet wasn't created, so its RocksDB must not keep the directory locked
                IOUtils.closeQuietly(kv);
                throw t;
            }
        }

        // Create RocksDB statistics accessor (will be registered to TableMetricGroup by Replica)
        // Pass ResourceGuard to ensure thread-safe access during concurrent close operations
        // Pass ColumnFamilyHandle for column family specific properties like num-files-at-level0
        // Pass Cache for accurate block cache memory tracking
        try {
            RocksDBStatistics rocksDBStatistics =
                    new RocksDBStatistics(
                            kv.getDb(),
                            kv.getStatistics(),
                            kv.getResourceGuard(),
                            kv.getDefaultColumnFamilyHandle(),
                            sharedBlockCache == null && managedMemory == null
                                    ? kv.getBlockCache()
                                    : null);

            return new KvTablet(
                    tablePath,
                    tableBucket,
                    logTablet,
                    kvTabletDir,
                    serverMetricGroup,
                    kv,
                    serverConf.get(ConfigOptions.KV_WRITE_BATCH_SIZE).getBytes(),
                    arrowBufferAllocator,
                    memorySegmentPool,
                    kvFormat,
                    rowMerger,
                    arrowCompressionInfo,
                    schemaGetter,
                    changelogImage,
                    tableConfig.getKvKeyLayout(),
                    kvValueLayout,
                    historicalCleanupOffset,
                    rocksDBStatistics,
                    kvFlushScheduler,
                    closeFlushScheduler,
                    flushCompleteListener,
                    autoIncrementManager,
                    rowTtlTimestampProvider,
                    valueTagProvider,
                    clock,
                    rowTtl.isPresent(),
                    tableConfig.isUpsertSkipUnchanged(),
                    projectedValueCodec,
                    valueTagSpec == null ? null : valueTagSpec.getVisibilityFilter(),
                    deletionVectorManager,
                    batchOldValueLookupEnabled == null
                            ? () -> initialBatchOldValueLookupEnabled
                            : batchOldValueLookupEnabled);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(deletionVectorManager);
            IOUtils.closeQuietly(kv);
            throw e;
        }
    }

    @VisibleForTesting
    public static KvTablet create(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            File kvTabletDir,
            Configuration serverConf,
            TabletServerMetricGroup serverMetricGroup,
            BufferAllocator arrowBufferAllocator,
            MemorySegmentPool memorySegmentPool,
            KvFormat kvFormat,
            RowMerger rowMerger,
            ArrowCompressionInfo arrowCompressionInfo,
            SchemaGetter schemaGetter,
            ChangelogImage changelogImage,
            RateLimiter sharedRateLimiter,
            @Nullable DeletionVectorManager.Factory deletionVectorManagerFactory,
            AutoIncrementManager autoIncrementManager,
            Clock clock,
            TableConfig tableConfig)
            throws IOException {
        return create(
                tablePath,
                tableBucket,
                logTablet,
                kvTabletDir,
                serverConf,
                serverMetricGroup,
                arrowBufferAllocator,
                memorySegmentPool,
                kvFormat,
                rowMerger,
                arrowCompressionInfo,
                schemaGetter,
                changelogImage,
                sharedRateLimiter,
                null,
                null,
                null,
                null,
                new KvFlushScheduler(serverConf),
                true,
                deletionVectorManagerFactory,
                null,
                null,
                autoIncrementManager,
                clock,
                tableConfig,
                null,
                null,
                null);
    }

    private static RocksDBKv buildRocksDBKv(
            Configuration configuration,
            File kvDir,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            @Nullable RocksDBStatisticsRegistry statisticsRegistry,
            long tableId,
            @Nullable RocksDBMemoryManager managedMemory,
            long budgetOverride,
            @Nullable Supplier<AbstractCompactionFilterFactory<?>> compactionFilterFactorySupplier,
            @Nullable PrefixLayout prefixLayout)
            throws IOException {
        @Nullable RocksDBResourceContainer rocksDBResourceContainer = null;
        boolean resourcesOwnedByBuilder = false;
        RocksDBMemoryManager.Lease memoryLease = null;
        try {
            if (managedMemory == null) {
                rocksDBResourceContainer =
                        new RocksDBResourceContainer(
                                configuration,
                                kvDir,
                                true,
                                sharedRateLimiter,
                                sharedBlockCache,
                                sharedWriteBufferManager,
                                prefixLayout);
            } else {
                memoryLease = managedMemory.acquire(tableId, budgetOverride);
                rocksDBResourceContainer =
                        RocksDBResourceContainer.forManagedMemory(
                                configuration,
                                kvDir,
                                true,
                                sharedRateLimiter,
                                memoryLease,
                                prefixLayout);
                memoryLease = null;
            }
            if (statisticsRegistry != null) {
                rocksDBResourceContainer.useSharedStatistics(statisticsRegistry.acquire(tableId));
            }
            RocksDBKvBuilder rocksDBKvBuilder =
                    new RocksDBKvBuilder(
                                    kvDir,
                                    rocksDBResourceContainer,
                                    rocksDBResourceContainer.getColumnOptions())
                            .setFlussL0SlowdownTrigger(
                                    configuration.get(
                                            ConfigOptions.KV_BACKPRESSURE_L0_SLOWDOWN_TRIGGER));
            if (compactionFilterFactorySupplier != null) {
                rocksDBKvBuilder.setCompactionFilterFactorySupplier(
                        compactionFilterFactorySupplier);
            }
            resourcesOwnedByBuilder = true;
            return rocksDBKvBuilder.build();
        } finally {
            if (!resourcesOwnedByBuilder) {
                IOUtils.closeQuietly(rocksDBResourceContainer);
                IOUtils.closeQuietly(memoryLease);
            }
        }
    }

    KvStateValueEncoder getStateValueEncoder() {
        return stateValueEncoder;
    }

    @Nullable
    RowTtlTimestampProvider getRowTtlTimestampProvider() {
        return rowTtlTimestampProvider;
    }

    /** Returns the fixed persisted key layout. */
    public KvKeyLayout getKvKeyLayout() {
        return keyLayout;
    }

    /** Returns the physical value layout used by this tablet. */
    public KvValueLayout getKvValueLayout() {
        return kvValueLayout;
    }

    public TableBucket getTableBucket() {
        return tableBucket;
    }

    public TablePath getTablePath() {
        return physicalPath.getTablePath();
    }

    public long getAutoIncrementCacheSize() {
        return autoIncrementManager.getAutoIncrementCacheSize();
    }

    public void updateAutoIncrementIDRange(AutoIncIDRange newRange) {
        autoIncrementManager.updateIDRange(newRange);
    }

    @Nullable
    public String getPartitionName() {
        return physicalPath.getPartitionName();
    }

    public File getKvTabletDir() {
        return kvTabletDir;
    }

    /** Returns the total size in bytes of the live RocksDB SST files. */
    public long liveSstFilesSize() {
        return rocksDBKv.liveSstFilesSize();
    }

    /**
     * Get RocksDB statistics accessor for this tablet.
     *
     * @return the RocksDB statistics accessor, or null if not available
     */
    @Nullable
    public RocksDBStatistics getRocksDBStatistics() {
        return rocksDBStatistics;
    }

    void finishRecovery(long offset, @Nullable Long rowCount) throws IOException {
        inWriteLock(
                kvLock,
                () -> {
                    checkState(!isClosed, "Tablet is closing");
                    long count =
                            rowCount == null || initialRowCount == ROW_COUNT_DISABLED
                                    ? initialRowCount
                                    : rowCount;
                    // TODO: For now, keep the restored state readable even when the local HW
                    // checkpoint lags behind. Waiting for HW could block reads indefinitely below
                    // min ISR, but readers may see restored data before its changelog is visible.
                    // Revisit when recovery can restore a view at HW without waiting for replicas.
                    replaceBothViews(createMaterializedView(offset, count));
                });
    }

    private void replaceBothViews(@Nullable KvReadableSnapshot next) {
        if (next != null) {
            checkState(next.tryRetain());
        }
        KvReadableSnapshot previousMaterialized;
        KvReadableSnapshot previousCommitted;
        synchronized (viewLock) {
            previousMaterialized = materializedView;
            previousCommitted = committedView;
            materializedView = next;
            committedView = next;
        }
        if (previousMaterialized != null) {
            previousMaterialized.release();
        }
        if (previousCommitted != null) {
            previousCommitted.release();
        }
    }

    @GuardedBy("kvLock")
    private KvReadableSnapshot createMaterializedView(long offset, long count) throws IOException {
        try {
            return new KvReadableSnapshot(offset, count, rocksDBKv.openReadView());
        } catch (Throwable failure) {
            materializationFailed = true;
            throw failure;
        }
    }

    @GuardedBy("kvLock")
    private void installMaterializedView(long offset, long count) throws IOException {
        KvReadableSnapshot next = createMaterializedView(offset, count);
        KvReadableSnapshot previous;
        synchronized (viewLock) {
            previous = materializedView;
            materializedView = next;
        }
        if (previous != null) {
            previous.release();
        }
    }

    /**
     * Advances the log high watermark to a complete KV prefix within the replica's current
     * replication bound. If the bound falls inside a completed flush, acknowledgments wait until
     * the whole view is replicated. The caller protects the leader role and ISR during this check.
     */
    public boolean maybeAdvanceHighWatermark(LogOffsetMetadata bound) throws IOException {
        KvReadableSnapshot retired = null;
        try {
            synchronized (viewLock) {
                KvReadableSnapshot view = materializedView;
                if (isClosed || view == null || view.offset() > bound.getMessageOffset()) {
                    return false;
                }

                LogOffsetMetadata candidate = bound;
                if (view.offset() < bound.getMessageOffset()) {
                    if (view.offset() <= logTablet.getHighWatermark()) {
                        return false;
                    }
                    // The log resolves the earlier offset's segment position lazily.
                    candidate = new LogOffsetMetadata(view.offset());
                }

                try {
                    return logTablet.maybeIncrementHighWatermark(candidate).isPresent();
                } finally {
                    // The log publishes HW before returning. Keep the matching view pinned
                    // even if a notification fails after publication.
                    if (view != committedView && view.offset() == logTablet.getHighWatermark()) {
                        checkState(view.tryRetain());
                        retired = committedView;
                        committedView = view;
                    }
                }
            }
        } finally {
            if (retired != null) {
                retired.release();
            }
        }
    }

    private KvReadableSnapshot committedReadPoint() {
        // HW can become visible before committedView is updated. Under viewLock the writer
        // pins that version in committedView before materializedView can advance again.
        long hw = logTablet.getHighWatermark();
        KvReadableSnapshot materialized = materializedView;
        if (materialized != null && materialized.offset() == hw) {
            return materialized;
        }
        KvReadableSnapshot committed = committedView;
        if (committed == null) {
            throw new NotLeaderOrFollowerException("No committed KV view for " + tableBucket);
        }
        return committed;
    }

    /** Returns the count at the same publication point as primary-key lookups. */
    public long getCommittedRowCount() {
        return checkedRowCount(committedReadPoint().rowCount());
    }

    /** Row count of the physical read point, which may be ahead of the high watermark. */
    @VisibleForTesting
    long getMaterializedRowCount() {
        return checkedRowCount(materializedRowCount());
    }

    private long materializedRowCount() {
        KvReadableSnapshot view = materializedView;
        return view == null ? initialRowCount : view.rowCount();
    }

    private long checkedRowCount(long rowCount) {
        if (rowCount == ROW_COUNT_DISABLED) {
            if (rowTtlEnabled) {
                throw new InvalidTableException(
                        String.format(
                                "Row count is disabled for this table '%s' because row TTL cleanup does not maintain exact row count.",
                                getTablePath()));
            }
            throw new InvalidTableException(
                    String.format(
                            "Row count is disabled for this table '%s'. This usually happens when the table is"
                                    + " created before v0.9 or the changelog image is set to WAL, "
                                    + "as maintaining row count in WAL mode is costly and not necessary for most use cases. "
                                    + "If you want to enable row count, please set changelog image to FULL.",
                            getTablePath()));
        }
        return rowCount;
    }

    /**
     * Get the current state of the tablet, including the log offset, row count and auto-increment
     * ID range. This is used for snapshot and recovery to capture the state of the tablet at a
     * specific log offset.
     *
     * <p>Note: this method must be called under the kvLock to ensure the consistency between the
     * returned state and the log offset.
     */
    @GuardedBy("kvLock")
    public TabletState getTabletState() {
        checkState(
                !isClosed && !materializationFailed, "No read point for the current RocksDB state");
        KvReadableSnapshot view = materializedView;
        long rowCount = view == null ? initialRowCount : view.rowCount();
        return new TabletState(
                view == null ? 0L : view.offset(),
                rowCount == ROW_COUNT_DISABLED ? null : rowCount,
                autoIncrementManager.getCurrentIDRanges());
    }

    /**
     * Put the KvRecordBatch into the kv storage with default DEFAULT mode.
     *
     * <p>This is a convenience method that calls {@link #putAsLeader(KvRecordBatch, int[],
     * MergeMode)} with {@link MergeMode#DEFAULT}.
     *
     * @param kvRecords the kv records to put into
     * @param targetColumns the target columns to put, null if put all columns
     */
    public LogAppendInfo putAsLeader(KvRecordBatch kvRecords, @Nullable int[] targetColumns)
            throws Exception {
        return putAsLeader(kvRecords, targetColumns, MergeMode.DEFAULT);
    }

    /**
     * Put the KvRecordBatch into the kv storage, and return the appended wal log info.
     *
     * <p>Schema Evolution Handling:
     *
     * <p>We don't allow shema of input kv records to be larger than the latest schema id known by
     * the tablet. Besides, we currently only support ADD COLUMN LAST operation, so the input row or
     * old row must have same or fewer columns than latest schema. This helps to simplify the schema
     * change handling.
     *
     * <p>1. We write the kv records into KvStore without converting it into latest schema for
     * performance consideration. We have mechanisms that writer client dynamically use latest
     * schema for writing records.
     *
     * <p>2. We always use the latest schema for writing WAL logs, because it anyway happens
     * deserialization&serialization to convert the compacted format into Arrow format.
     *
     * @param kvRecords the kv records to put into
     * @param targetColumns the target columns to put, null if put all columns
     * @param mergeMode the merge mode (DEFAULT or OVERWRITE)
     */
    public LogAppendInfo putAsLeader(
            KvRecordBatch kvRecords, @Nullable int[] targetColumns, MergeMode mergeMode)
            throws Exception {
        return putAsLeader(kvRecords, targetColumns, mergeMode, Collections.emptyList());
    }

    /**
     * Commits DATA followed by server-owned system records in one WAL batch. Input buffers and
     * system rows are borrowed until this synchronous call returns.
     */
    public LogAppendInfo putAsLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            List<KvSystemRecord> systemRecords)
            throws Exception {
        checkState(
                !historicalPartition,
                "putAsLeader is not supported for historical KV tablet %s",
                tableBucket);
        return putAsLeader(kvRecords, targetColumns, mergeMode, null, null, systemRecords);
    }

    /**
     * Puts records for one original partition into this historical KV tablet.
     *
     * <p>The original partition name namespaces the physical primary keys because one historical
     * bucket can contain records from multiple original partitions. The supplied lookup must
     * contain every previous value required by this batch and must not perform I/O.
     */
    public LogAppendInfo putHistoricalAsLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            String originalPartitionName,
            HistoricalValueLookup historicalValueLookup)
            throws Exception {
        checkState(historicalPartition, "%s is not a historical KV tablet", tableBucket);
        return putAsLeader(
                kvRecords,
                targetColumns,
                mergeMode,
                checkNotNull(originalPartitionName, "originalPartitionName must not be null"),
                checkNotNull(historicalValueLookup, "Historical value lookup must not be null"),
                Collections.emptyList());
    }

    /**
     * Probes the local previous values required by a historical write.
     *
     * <p>This method only reads KV entries and uses the tablet read lock. Lake I/O must be
     * performed by the caller after this method releases the tablet lock.
     */
    public LocalValueLookupResult probeLocalPreviousValues(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            String originalPartitionName)
            throws Exception {
        checkState(historicalPartition, "%s is not a historical KV tablet", tableBucket);
        return inReadLock(
                kvLock,
                () -> {
                    rocksDBKv.checkIfRocksDBClosed();
                    return kvWriteProcessor.probeLocalPreviousValues(
                            kvRecords,
                            targetColumns,
                            mergeMode,
                            kvStateAccessor,
                            checkNotNull(
                                    originalPartitionName,
                                    "originalPartitionName must not be null"));
                });
    }

    private LogAppendInfo putAsLeader(
            KvRecordBatch kvRecords,
            @Nullable int[] targetColumns,
            MergeMode mergeMode,
            @Nullable String originalPartitionName,
            @Nullable HistoricalValueLookup historicalValueLookup,
            List<KvSystemRecord> systemRecords)
            throws Exception {
        return inWriteLock(
                kvLock,
                () -> {
                    rocksDBKv.checkIfRocksDBClosed();

                    List<SystemKvCodec.EncodedSystemRecord> encodedSystemRecords =
                            kvWriteProcessor.encodeSystemRecords(systemRecords);
                    long pendingFlushBytesAfterWrite =
                            kvPreWriteBuffer.pendingFlushBytes() + kvRecords.sizeInBytes();
                    for (SystemKvCodec.EncodedSystemRecord record : encodedSystemRecords) {
                        pendingFlushBytesAfterWrite += record.stateBytes();
                    }

                    // Write-path admission gate: reject the request if accepting this batch would
                    // push the buffered KV view beyond RocksDB's safe write budget.
                    if (rocksDBKv.wouldExceedFlushBudget(pendingFlushBytesAfterWrite)) {
                        requestFlushInternal(
                                Math.max(requestedFlushOffset, logTablet.getHighWatermark()));
                        throw new StorageBackpressureException(
                                String.format(
                                        "Write rejected for %s: flush budget exceeded "
                                                + "(storage pressure or buffer size limit reached). "
                                                + "Retry after backoff.",
                                        tableBucket));
                    }

                    LogAppendInfo appendInfo =
                            kvWriteProcessor.putAsLeader(
                                    kvRecords,
                                    targetColumns,
                                    mergeMode,
                                    kvStateAccessor,
                                    originalPartitionName,
                                    historicalValueLookup,
                                    encodedSystemRecords);
                    if (!appendInfo.duplicated()) {
                        // KvWriteProcessor appends one WAL batch for each accepted KV batch.
                        kvPreWriteBuffer.markWalBatchEnd(appendInfo.lastOffset() + 1);
                    }
                    return appendInfo;
                });
    }

    /** Reads a physical key from flushed RocksDB state, applying the visibility filter. */
    KvStateLookupResult lookupFlushedPhysicalKey(byte[] physicalKey) throws IOException {
        return inReadLock(
                kvLock,
                () -> {
                    rocksDBKv.checkIfRocksDBClosed();
                    return kvStateAccessor.lookupFlushed(KvPreWriteBuffer.Key.of(physicalKey));
                });
    }

    /** Reads a physical key from the own-write view, preserving pending deletes. */
    KvStateLookupResult lookupPhysicalKey(byte[] physicalKey) throws IOException {
        return inReadLock(
                kvLock,
                () -> {
                    rocksDBKv.checkIfRocksDBClosed();
                    return kvStateAccessor.lookupLocal(KvPreWriteBuffer.Key.of(physicalKey));
                });
    }

    @VisibleForTesting
    void setBeforeNativeWrite(@Nullable Runnable beforeNativeWrite) {
        this.beforeNativeWrite = beforeNativeWrite;
    }

    @VisibleForTesting
    long localLogEndOffset() {
        return logTablet.localLogEndOffset();
    }

    public void requestFlush(long exclusiveUpToLogOffset, FatalErrorHandler fatalErrorHandler) {
        asyncFatalErrorHandler = fatalErrorHandler;
        inWriteLock(kvLock, () -> requestFlushInternal(exclusiveUpToLogOffset));
    }

    /** Applies newly committed changes to the bucket's deletion vectors, if it has them. */
    public void onHighWatermarkAdvanced() {
        if (deletionVectorManager != null) {
            deletionVectorManager.requestApplyCommittedDeletes();
        }
    }

    /** Detaches or replaces the flush-complete listener set at construction time. */
    @VisibleForTesting
    public void setFlushCompleteListener(@Nullable Runnable flushCompleteListener) {
        this.flushCompleteListener = flushCompleteListener;
    }

    public long getFlushedLogOffset() {
        KvReadableSnapshot view = materializedView;
        return view == null ? 0L : view.offset();
    }

    /** Advances the exclusive historical cleanup offset without allowing it to move backwards. */
    public boolean advanceHistoricalCleanupOffset(long cleanupOffset) {
        checkState(historicalPartition, "%s is not a historical KV tablet", tableBucket);
        checkArgument(cleanupOffset >= 0L, "Historical cleanup offset must be non-negative.");
        long previousCleanupOffset =
                historicalCleanupOffset.getAndAccumulate(cleanupOffset, Math::max);
        return cleanupOffset > previousCleanupOffset;
    }

    /** Returns the current exclusive cleanup offset for a historical overlay. */
    public long getHistoricalCleanupOffset() {
        checkState(historicalPartition, "%s is not a historical KV tablet", tableBucket);
        return historicalCleanupOffset.get();
    }

    @VisibleForTesting
    FlushState getFlushState() {
        return inReadLock(kvLock, () -> flushState);
    }

    @VisibleForTesting
    void setFlushState(FlushState state) {
        inWriteLock(kvLock, () -> flushState = state);
    }

    @GuardedBy("kvLock")
    private void requestFlushInternal(long exclusiveUpToLogOffset) {
        if (isClosed || materializationFailed || exclusiveUpToLogOffset <= getFlushedLogOffset()) {
            return;
        }
        if (exclusiveUpToLogOffset > requestedFlushOffset) {
            requestedFlushOffset = exclusiveUpToLogOffset;
        }
        if (flushState == FlushState.IDLE) {
            transitionFlushState(FlushState.IDLE, FlushState.QUEUED);
            kvFlushScheduler.enqueue(this);
        }
    }

    void requestFlushRetry() {
        inWriteLock(
                kvLock,
                () -> {
                    if (!isClosed && flushState == FlushState.STORAGE_BLOCKED) {
                        transitionFlushState(FlushState.STORAGE_BLOCKED, FlushState.QUEUED);
                        kvFlushScheduler.enqueue(this);
                    }
                });
    }

    void runScheduledFlush() {
        if (!tryAcquireScheduledFlush()) {
            return;
        }
        // Each run is bounded to the flush target captured at prepare time: work requested after
        // that point is handed to a freshly scheduled run (see finishScheduledFlush) so that
        // flush completion, and thus high watermark advancement, is published per bounded
        // target instead of chasing an ever-increasing requestedFlushOffset within one run.
        long flushedOffsetBefore = getFlushedLogOffset();
        try {
            // The whole prepare -> write -> complete sequence runs under the kvLock write lock,
            // so checkpoints and puts can only observe states where the RocksDB content
            // matches the materialized view. The RocksDB lease is acquired strictly inside
            // kvLock, keeping the lock order kvLock -> lease on every path.
            inWriteLock(kvLock, this::doScheduledFlush);
        } catch (StorageBackpressureException e) {
            delayScheduledFlush(e);
        } catch (Throwable t) {
            failScheduledFlush(t);
        } finally {
            // Publish progress (including the completed prefix of a partially rejected run) so
            // the high watermark can advance. Runs outside kvLock because the listener acquires
            // the replica's leaderIsrUpdateLock while the write path acquires
            // leaderIsrUpdateLock -> kvLock; invoking it under kvLock would invert that order.
            if (getFlushedLogOffset() > flushedOffsetBefore) {
                notifyFlushComplete();
            }
        }
    }

    @GuardedBy("kvLock")
    private void doScheduledFlush() throws Exception {
        PreparedFlush preparedFlush = prepareScheduledFlush();
        if (preparedFlush == null) {
            return;
        }
        if (preparedFlush.isEmpty()) {
            completeEmptyFlush(preparedFlush);
        } else {
            writePreparedFlush(preparedFlush);
        }
        finishScheduledFlush();
    }

    private boolean tryAcquireScheduledFlush() {
        return inWriteLock(
                kvLock,
                () -> {
                    if (isClosed || flushState != FlushState.QUEUED) {
                        return false;
                    }
                    transitionFlushState(FlushState.QUEUED, FlushState.RUNNING);
                    return true;
                });
    }

    @GuardedBy("kvLock")
    private @Nullable PreparedFlush prepareScheduledFlush() {
        if (isClosed) {
            // close() already forced the state machine to its terminal IDLE state.
            return null;
        }
        long targetOffset = requestedFlushOffset;
        if (targetOffset <= getFlushedLogOffset()) {
            transitionFlushState(FlushState.RUNNING, FlushState.IDLE);
            return null;
        }
        PreparedFlush preparedFlush;
        try {
            preparedFlush = kvPreWriteBuffer.prepareFlush(targetOffset);
        } catch (IllegalStateException e) {
            // Orphaned PREPARED entries from a previous incomplete flush cycle. Structurally
            // unreachable now that every flush run completes or aborts all its prepared entries
            // before releasing kvLock; kept as defense in depth.
            LOG.warn("Found orphaned PREPARED entries in {}, aborting.", tableBucket, e);
            kvPreWriteBuffer.abortAllPrepared();
            transitionFlushState(FlushState.RUNNING, FlushState.STORAGE_BLOCKED);
            kvFlushScheduler.retryLater(this);
            return null;
        }
        return preparedFlush;
    }

    /**
     * Writes the prepared entries to RocksDB in complete WAL batch groups targeting {@code
     * TARGET_ENTRIES_PER_NATIVE_WRITE} entries / {@code writeBatchSize} bytes. Budgets are checked
     * after each complete WAL batch. Each segment forms exactly one atomic native write (the writer
     * has implicit flushes disabled) and is completed immediately after it lands, so a rejected
     * suffix can be retried without replaying completed segments.
     */
    @GuardedBy("kvLock")
    private void writePreparedFlush(PreparedFlush preparedFlush) throws Exception {
        List<PreparedFlush> segments =
                preparedFlush.split(writeBatchSize, TARGET_ENTRIES_PER_NATIVE_WRITE);
        Throwable flushFailure = null;
        int nextSegment = 0;
        long rowCount = materializedRowCount();
        try (ResourceGuard.Lease lease = rocksDBKv.getResourceGuard().acquireResource();
                KvBatchWriter kvBatchWriter = createNoSlowdownKvBatchWriter()) {
            while (nextSegment < segments.size()) {
                PreparedFlush segment = segments.get(nextSegment);
                if (deletionVectorManager != null) {
                    // before the KV write, so they are in place before the high watermark moves
                    // past them
                    try {
                        deletionVectorManager.writePendingDeletes(segment.entries());
                    } catch (StorageBackpressureException e) {
                        rocksDBKv.recordWriteRejected();
                        throw e;
                    }
                }
                for (KvPreWriteBuffer.KvEntry entry : segment.entries()) {
                    KvPreWriteBuffer.Value value = entry.getValue();
                    if (value.get() == null) {
                        if (historicalPartition) {
                            // A physical delete would turn a local miss into a lake lookup and
                            // could expose the stale value that this mutation deleted.
                            kvBatchWriter.put(
                                    entry.getKey().get(),
                                    HistoricalKvTombstone.encode(entry.getLogSequenceNumber()));
                        } else {
                            kvBatchWriter.delete(entry.getKey().get());
                        }
                    } else {
                        kvBatchWriter.put(entry.getKey().get(), value.get());
                    }
                }
                if (beforeNativeWrite != null) {
                    beforeNativeWrite.run();
                }
                kvBatchWriter.flush();
                int delta = kvPreWriteBuffer.completeFlush(segment);
                if (rowCount != ROW_COUNT_DISABLED) {
                    rowCount += delta;
                }
                rocksDBKv.recordWriteSucceeded();
                resetFlushRetryBackoff();
                nextSegment++;
            }
        } catch (Throwable t) {
            flushFailure = t;
            // Segments before nextSegment are already in RocksDB and stay completed; roll only
            // the not-yet-written rest back to ACTIVE so the retry re-prepares exactly the
            // remaining range.
            for (int i = nextSegment; i < segments.size(); i++) {
                kvPreWriteBuffer.abortFlush(segments.get(i));
            }
            throw t;
        } finally {
            // Even a rejected run may have completed a prefix. Open only one native read point.
            if (nextSegment > 0) {
                try {
                    installMaterializedView(
                            segments.get(nextSegment - 1).exclusiveUpToLogSequenceNumber(),
                            rowCount);
                } catch (Throwable viewFailure) {
                    if (flushFailure != null) {
                        viewFailure.addSuppressed(flushFailure);
                    }
                    throw viewFailure;
                }
            }
        }
    }

    @GuardedBy("kvLock")
    private void completeEmptyFlush(PreparedFlush preparedFlush) throws IOException {
        kvPreWriteBuffer.completeFlush(preparedFlush);
        installMaterializedView(
                preparedFlush.exclusiveUpToLogSequenceNumber(), materializedRowCount());
        resetFlushRetryBackoff();
    }

    @GuardedBy("kvLock")
    private void finishScheduledFlush() {
        if (isClosed) {
            // close() already forced the state machine to its terminal IDLE state.
            return;
        }
        if (requestedFlushOffset > getFlushedLogOffset()) {
            // More flush work arrived while this run was flushing: requeue a fresh run instead
            // of extending this one, so the completed target is published first via
            // notifyFlushComplete.
            transitionFlushState(FlushState.RUNNING, FlushState.QUEUED);
            kvFlushScheduler.enqueue(this);
        } else {
            transitionFlushState(FlushState.RUNNING, FlushState.IDLE);
        }
    }

    @VisibleForTesting
    void abortScheduledFlush(PreparedFlush preparedFlush) {
        inWriteLock(kvLock, () -> kvPreWriteBuffer.abortFlush(preparedFlush));
    }

    @VisibleForTesting
    void delayScheduledFlush(StorageBackpressureException e) {
        LOG.debug("KV flush for {} delayed by RocksDB backpressure.", tableBucket, e);
        inWriteLock(
                kvLock,
                () -> {
                    if (!isClosed) {
                        transitionFlushState(FlushState.RUNNING, FlushState.STORAGE_BLOCKED);
                        kvFlushScheduler.retryLater(this, nextFlushRetryDelayMs());
                    }
                });
    }

    /**
     * Returns the delay before the next flush retry and advances the exponential backoff.
     *
     * <p>Retries are unbounded: a storage-blocked flush keeps retrying (at most every {@link
     * #MAX_FLUSH_RETRY_DELAY_MS}) until it makes progress or the tablet is closed, since giving up
     * would permanently stall the materialized offset and thus the high watermark. Only the delay
     * saturates; the shift is capped at {@link #MAX_FLUSH_RETRY_BACKOFF_SHIFT} so the shifted value
     * stays bounded and cannot overflow.
     */
    @GuardedBy("kvLock")
    private long nextFlushRetryDelayMs() {
        int shift = Math.min(flushRetryAttempts, MAX_FLUSH_RETRY_BACKOFF_SHIFT);
        if (flushRetryAttempts < MAX_FLUSH_RETRY_BACKOFF_SHIFT) {
            flushRetryAttempts++;
        }
        return Math.min(MIN_FLUSH_RETRY_DELAY_MS << shift, MAX_FLUSH_RETRY_DELAY_MS);
    }

    @GuardedBy("kvLock")
    private void resetFlushRetryBackoff() {
        flushRetryAttempts = 0;
    }

    private void failScheduledFlush(Throwable t) {
        inWriteLock(
                kvLock,
                () -> {
                    // Fatal path: force the state machine back to IDLE regardless of the current
                    // state (a concurrent close() may have forced IDLE already).
                    flushState = FlushState.IDLE;
                    FatalErrorHandler fatalErrorHandler = asyncFatalErrorHandler;
                    if (fatalErrorHandler != null) {
                        fatalErrorHandler.onFatalError(
                                new KvStorageException("Failed to flush kv pre-write buffer.", t));
                    } else {
                        LOG.error("Failed to flush kv pre-write buffer for {}.", tableBucket, t);
                    }
                });
    }

    private void notifyFlushComplete() {
        Runnable listener = flushCompleteListener;
        if (listener != null) {
            listener.run();
        }
    }

    /** put key,value,logOffset into pre-write buffer directly. */
    void putToPreWriteBuffer(
            KvNamespace namespace,
            ChangeType changeType,
            byte[] key,
            @Nullable byte[] value,
            long logOffset)
            throws IOException {
        KvPreWriteBuffer.Key stateKey = KvPreWriteBuffer.Key.of(key);
        if (namespace != KvNamespace.DATA) {
            kvStateAccessor.putSystemRecord(stateKey, value, logOffset);
        } else if (changeType == ChangeType.DELETE && value == null) {
            kvStateAccessor.delete(stateKey, logOffset, supersededVersionOffset(stateKey));
        } else if (changeType == ChangeType.INSERT && value != null) {
            kvStateAccessor.insert(stateKey, value, logOffset);
        } else if (changeType == ChangeType.UPDATE_AFTER && value != null) {
            kvStateAccessor.update(stateKey, value, logOffset, supersededVersionOffset(stateKey));
        } else {
            throw new IllegalArgumentException(
                    "Unsupported change type for putToPreWriteBuffer: " + changeType);
        }
    }

    private long supersededVersionOffset(KvPreWriteBuffer.Key key) throws IOException {
        return deletionVectorManager == null
                ? KvPreWriteBuffer.NO_SUPERSEDED_VERSION
                : kvStateAccessor.lookupVersionOffset(key, kvValueLayout);
    }

    /**
     * Get a executor that executes submitted runnable tasks with preventing any concurrent
     * modification to this tablet.
     *
     * @return An executor that wraps task execution within the lock for all modification to this
     *     tablet.
     */
    public Executor getGuardedExecutor() {
        return runnable -> inWriteLock(kvLock, runnable::run);
    }

    /** The caller must release the returned snapshot after its last native read. */
    KvReadableSnapshot retainCommittedSnapshot() {
        KvReadableSnapshot view;
        do {
            view = committedReadPoint();
        } while (!view.tryRetain());

        if (isClosed) {
            view.release();
            throw new NotLeaderOrFollowerException("No active KV leader for " + tableBucket);
        }
        return view;
    }

    private <T> T withCommittedView(
            FunctionWithException<RocksDBKv.ReadView, T, IOException> action) throws IOException {
        KvReadableSnapshot snapshot = retainCommittedSnapshot();
        try {
            return action.apply(snapshot.view());
        } finally {
            snapshot.release();
        }
    }

    /** Reads all keys at one committed offset. */
    public List<ByteArraySlice> multiGet(List<byte[]> keys) throws IOException {
        if (keyLayout == KvKeyLayout.NAMESPACED) {
            for (byte[] key : keys) {
                keyLayout.validateDataKey(key);
            }
        }
        List<byte[]> values = withCommittedView(view -> view.multiGet(keys));
        return toValueBodySlices(keys, values, visibilityFilter);
    }

    /**
     * Multi-get of final physical keys that also sees entries still sitting in the kv pre-write
     * buffer (already appended to the CDC log but not yet flushed to RocksDB by the asynchronous
     * flush).
     *
     * <p>Only for internal server-side reads that must observe their own just-written data, e.g.
     * the re-lookup of lookup-with-insert-if-not-exists. External point lookups read the committed
     * snapshot.
     */
    public List<ByteArraySlice> multiGetFromBufferOrKv(List<byte[]> keys) throws IOException {
        checkState(
                !historicalPartition,
                "multiGetFromBufferOrKv is not supported for historical KV tablet %s",
                tableBucket);
        List<byte[]> rawValues =
                inReadLock(
                        kvLock,
                        () -> {
                            rocksDBKv.checkIfRocksDBClosed();
                            List<byte[]> values = new ArrayList<>(keys.size());
                            for (byte[] key : keys) {
                                KvPreWriteBuffer.Key lookupKey = KvPreWriteBuffer.Key.of(key);
                                values.add(kvStateAccessor.lookupLocal(lookupKey).value());
                            }
                            return values;
                        });
        return toValueBodySlices(keys, rawValues, null);
    }

    /** Looks up one key from the flushed local state for an original historical partition. */
    public KvStateLookupResult lookupHistoricalLocal(String originalPartitionName, byte[] key)
            throws IOException {
        checkState(historicalPartition, "%s is not a historical KV tablet", tableBucket);
        return inReadLock(
                kvLock,
                () -> {
                    rocksDBKv.checkIfRocksDBClosed();
                    byte[] value =
                            rocksDBKv.get(
                                    kvStateAccessor.encodeKey(key, originalPartitionName).get());
                    if (value == null) {
                        return KvStateLookupResult.notFound();
                    }
                    return HistoricalKvTombstone.isTombstone(value)
                            ? KvStateLookupResult.deleted()
                            : KvStateLookupResult.present(value);
                });
    }

    /** Returns all committed matches for the prefix. */
    public List<ByteArraySlice> prefixLookup(byte[] prefixKey) throws IOException {
        return prefixLookup(prefixKey, 0);
    }

    /** Returns committed prefix matches, failing if the candidate limit is exceeded. */
    public List<ByteArraySlice> prefixLookup(byte[] prefixKey, int maxCandidates)
            throws IOException {
        if (keyLayout == KvKeyLayout.NAMESPACED) {
            keyLayout.validateDataKey(prefixKey);
        }
        return withCommittedView(
                view -> {
                    KvValueReader reader = valueReaderFactory.get();
                    List<ByteArraySlice> results = new ArrayList<>();
                    view.forEachPrefix(
                            prefixKey,
                            maxCandidates,
                            visibilityFilter,
                            (key, value) -> results.add(reader.readValueBody(key, value)));
                    return results;
                });
    }

    /** Returns up to the requested number of visible rows from one committed snapshot. */
    public List<ByteArraySlice> limitScan(int limit) throws IOException {
        return withCommittedView(
                view -> {
                    KvValueReader reader = valueReaderFactory.get();
                    List<ByteArraySlice> results = new ArrayList<>();
                    view.forEachPrefixUpTo(
                            keyLayout.dataPrefix(),
                            limit,
                            visibilityFilter,
                            (key, value) -> results.add(reader.readValueBody(key, value)));
                    return results;
                });
    }

    private List<ByteArraySlice> toValueBodySlices(
            List<byte[]> keys, List<byte[]> values, @Nullable KvVisibilityFilter visibilityFilter) {
        KvValueReader reader = valueReaderFactory.get();
        List<ByteArraySlice> valueBodySlices = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++) {
            byte[] value = values.get(i);
            valueBodySlices.add(
                    value == null
                                    || (visibilityFilter != null
                                            && !visibilityFilter.isVisible(value))
                            ? null
                            : reader.readValueBody(keys.get(i), value));
        }
        return valueBodySlices;
    }

    /**
     * Opens a cursor on the committed snapshot. The caller holds the replica leadership read lock
     * through registration. An empty scan returns the same offset without retaining a session.
     *
     * @param limit row-count cap across all batches ({@code ≤ 0} means unlimited)
     */
    public OpenScanResult openScan(String scannerId, long limit, long initialAccessTimeMs)
            throws IOException {
        KvReadableSnapshot snapshot = retainCommittedSnapshot();
        RocksDBKv.ScanCursor cursor = null;
        boolean success = false;
        try {
            cursor = snapshot.view().openScanCursor(keyLayout.dataUpperBound());
            ScannerContext context =
                    new ScannerContext(
                            scannerId,
                            tableBucket,
                            cursor,
                            snapshot::release,
                            limit,
                            snapshot.offset(),
                            initialAccessTimeMs,
                            valueReaderFactory.get(),
                            visibilityFilter);
            if (!context.isValid()) {
                context.checkIteratorStatus();
                return new OpenScanResult(null, snapshot.offset());
            }
            OpenScanResult result = new OpenScanResult(context, snapshot.offset());
            success = true;
            return result;
        } finally {
            if (!success) {
                IOUtils.closeQuietly(cursor);
                snapshot.release();
            }
        }
    }

    public KvBatchWriter createKvBatchWriter() {
        return rocksDBKv.newWriteBatch(
                writeBatchSize,
                serverMetricGroup.kvFlushCount(),
                serverMetricGroup.kvFlushLatencyHistogram());
    }

    private KvBatchWriter createNoSlowdownKvBatchWriter() {
        return rocksDBKv.newNoSlowdownWriteBatch(
                writeBatchSize,
                serverMetricGroup.kvFlushCount(),
                serverMetricGroup.kvFlushLatencyHistogram());
    }

    public void close() throws Exception {
        close(KvCloseMode.PRESERVE_LOCAL_STATE);
    }

    public void close(KvCloseMode closeMode) throws Exception {
        LOG.info(
                "Close kv tablet {} for table {} with mode {}.",
                tableBucket,
                physicalPath,
                closeMode);
        boolean shouldClose =
                inWriteLock(
                        kvLock,
                        () -> {
                            if (isClosed) {
                                return false;
                            }
                            isClosed = true;
                            // Terminal transition: closing forces IDLE regardless of the current
                            // state, see the FlushState state graph.
                            flushState = FlushState.IDLE;
                            return true;
                        });
        if (shouldClose) {
            try {
                if (closeFlushScheduler) {
                    kvFlushScheduler.close();
                }
                try {
                    if (rocksDBKv != null) {
                        // Close outside kvLock so active reads and async flushes can release
                        // leases.
                        replaceBothViews(null);
                        rocksDBKv.close(closeMode);
                    }
                } finally {
                    if (deletionVectorManager != null) {
                        deletionVectorManager.close();
                    }
                }
                closeCompletion.complete(null);
            } catch (Throwable t) {
                closeCompletion.completeExceptionally(t);
            }
        }
        try {
            closeCompletion.get();
        } catch (ExecutionException e) {
            ExceptionUtils.rethrowException(
                    e.getCause(), "Failed to close KV tablet " + tableBucket);
        }
    }

    /** Completely delete the kv directory and all contents form the file system with no delay. */
    public void drop() throws Exception {
        // Do not hold kvLock while waiting for a concurrent close to finish its flush scheduler.
        close(KvCloseMode.DISCARD_UNPERSISTED_STATE);
        inWriteLock(kvLock, () -> FileUtils.deleteDirectory(kvTabletDir));
    }

    /** Creates an incremental snapshot with the table's thread-safe upload byte counter. */
    public RocksIncrementalSnapshot createIncrementalSnapshot(
            Map<Long, Collection<KvFileHandleAndLocalPath>> uploadedSstFiles,
            KvSnapshotDataUploader kvSnapshotDataUploader,
            long lastCompletedSnapshotId,
            Counter remoteKvCopyBytes) {
        return new RocksIncrementalSnapshot(
                uploadedSstFiles,
                rocksDBKv.getDb(),
                rocksDBKv.getResourceGuard(),
                kvSnapshotDataUploader,
                kvTabletDir,
                lastCompletedSnapshotId,
                remoteKvCopyBytes);
    }

    // only for testing.
    @VisibleForTesting
    KvPreWriteBuffer getKvPreWriteBuffer() {
        return kvPreWriteBuffer;
    }

    // only for testing.
    @VisibleForTesting
    public RocksDBKv getRocksDBKv() {
        return rocksDBKv;
    }

    /** Returns the deletion vector state of the bucket, or null without deletion vectors. */
    @Nullable
    public DeletionVectorManager getDeletionVectorManager() {
        return deletionVectorManager;
    }

    /** Returns the recent normalized backpressure pressure in {@code [0, 1)}. */
    public float currentPressure() {
        return rocksDBKv.currentPressure();
    }

    /**
     * Applies a flush state transition, enforcing that the current state matches the source state
     * of the transition shown in the {@link FlushState} state graph. Terminal transitions forced by
     * {@link #close()} and {@link #failScheduledFlush(Throwable)} assign the state directly.
     */
    @GuardedBy("kvLock")
    private void transitionFlushState(FlushState expected, FlushState target) {
        checkState(
                flushState == expected,
                "Invalid flush state transition for %s: expected %s but was %s (target %s).",
                tableBucket,
                expected,
                flushState,
                target);
        flushState = target;
    }

    /**
     * Flush scheduling state for one KV tablet.
     *
     * <p>This state tracks scheduler ownership and retry backoff. Whether more data needs to be
     * flushed is determined separately by {@code requestedFlushOffset} and the materialized offset.
     *
     * <pre>
     * Normal scheduling:
     *
     *   +------+    a new target requires flushing    +--------+
     *   | IDLE | -----------------------------------> | QUEUED |
     *   +------+                                      +--------+
     *                                                     |
     *                                              a worker claims
     *                                               the queued task
     *                                                     |
     *                                                     v
     *                                               +---------+
     *                                               | RUNNING |
     *                                               +---------+
     *                                                     |
     *                                            the target is reached
     *                                            or a fatal error occurs
     *                                                     |
     *                                                     v
     *                                                 +------+
     *                                                 | IDLE |
     *                                                 +------+
     *
     * Backpressure retry:
     *
     *                    storage rejection or
     *                    prepared-entry conflict
     *   +---------+ -------------------------------> +-----------------+
     *   | RUNNING |                                  | STORAGE_BLOCKED |
     *   +---------+                                  +-----------------+
     *                                                        |
     *                                                 the retry timer
     *                                                      fires
     *                                                        |
     *                                                        v
     *                                                   +--------+
     *                                                   | QUEUED |
     *                                                   +--------+
     * </pre>
     *
     * <p>A higher flush target received in {@code QUEUED}, {@code RUNNING}, or {@code
     * STORAGE_BLOCKED} only advances {@code requestedFlushOffset}; it does not change the state or
     * enqueue another task. Closing the tablet sets {@code isClosed} and terminates the state
     * machine. All transitions must happen while holding {@code kvLock} and are applied through
     * {@code transitionFlushState}, which enforces the source state of each transition.
     */
    enum FlushState {
        IDLE,
        QUEUED,
        RUNNING,
        STORAGE_BLOCKED
    }
}
