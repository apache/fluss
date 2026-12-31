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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.config.cluster.ServerReconfigurable;
import org.apache.fluss.exception.ConfigException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.ZkSequenceGeneratorFactory;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorScheduler;
import org.apache.fluss.server.kv.deletionvectors.PendingDeletesRebuilder;
import org.apache.fluss.server.kv.deletionvectors.PositionIndexLoader;
import org.apache.fluss.server.kv.rocksdb.RocksDBMemoryManager;
import org.apache.fluss.server.kv.rocksdb.RocksDBResourceContainer;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatisticsRegistry;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.function.SupplierWithException;
import org.apache.fluss.utils.types.Tuple2;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.HyperClockCache;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.RateLimiter;
import io.github.fluss_contrib.rocksdb.RateLimiterMode;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The entry point to the fluss kv management subsystem. The kv manager is responsible for kv tablet
 * creation, retrieval, and cleaning. All read and write operations to kv tablet are delegated to
 * the individual instances.
 */
@ThreadSafe
public final class KvManager extends TabletManagerBase implements ServerReconfigurable {

    private static final Logger LOG = LoggerFactory.getLogger(KvManager.class);

    /**
     * Default global rate limiter with unlimited rate (Long.MAX_VALUE bytes per second).
     *
     * <p>This is used by RocksDBResourceContainer when no rate limiter is explicitly provided,
     * ensuring the API is safer and more robust by avoiding null checks throughout the code.
     */
    private static final RateLimiter DEFAULT_RATE_LIMITER = createDefaultRateLimiter();

    /**
     * Creates a default rate limiter with unlimited rate (Long.MAX_VALUE bytes per second).
     *
     * @return a default rate limiter instance
     */
    private static RateLimiter createDefaultRateLimiter() {
        RocksDB.loadLibrary();
        // Create a rate limiter with unlimited rate (effectively no limit)
        // Using default refill period and fairness values
        return new RateLimiter(Long.MAX_VALUE);
    }

    /**
     * Returns the default global rate limiter with unlimited rate.
     *
     * <p>This method provides access to the default rate limiter for use in
     * RocksDBResourceContainer when no rate limiter is explicitly provided.
     *
     * @return the default rate limiter instance
     */
    public static RateLimiter getDefaultRateLimiter() {
        return DEFAULT_RATE_LIMITER;
    }

    private final LogManager logManager;
    private final LocalDiskManager localDiskManager;

    private final TabletServerMetricGroup serverMetricGroup;

    private final ZooKeeperClient zkClient;

    private final Clock clock;

    private final Map<TableBucket, KvTablet> currentKvs = new ConcurrentHashMap<>();

    private final Map<TableBucket, Object> kvLocks = new ConcurrentHashMap<>();

    private final RocksDBStatisticsRegistry statisticsRegistry = new RocksDBStatisticsRegistry();

    @Nullable private final RocksDBMemoryManager managedMemory;

    /**
     * For arrow log format. The buffer allocator to allocate memory for arrow write batch of
     * changelog records.
     */
    private final BufferAllocator arrowBufferAllocator;

    /** The memory segment pool to allocate memorySegment. */
    private final LazyMemorySegmentPool memorySegmentPool;

    /**
     * The shared rate limiter for all RocksDB instances to control flush and compaction write rate.
     */
    private final RateLimiter sharedRocksDBRateLimiter;

    /** The shared block cache for all RocksDB instances, null if disabled. */
    @Nullable private final Cache sharedBlockCache;

    /** Current shared rate limiter configuration in bytes per second. */
    private volatile long currentSharedRateLimitBytesPerSec;

    private final AtomicBoolean batchOldValueLookupEnabled;

    /** The optional write buffer manager shared by all RocksDB instances. */
    @Nullable private final WriteBufferManager sharedWriteBufferManager;

    /** The cache used only for shared write buffer accounting. */
    @Nullable private final Cache sharedWriteBufferAccountingCache;

    private final KvFlushScheduler kvFlushScheduler;

    private final DeletionVectorScheduler deletionVectorScheduler;

    private volatile boolean isShutdown = false;

    private KvManager(
            LocalDiskManager localDiskManager,
            Configuration conf,
            ZooKeeperClient zkClient,
            int recoveryThreadsPerDataDir,
            LogManager logManager,
            TabletServerMetricGroup tabletServerMetricGroup,
            @Nullable KvFlushScheduler kvFlushScheduler,
            Clock clock)
            throws IOException {
        super(TabletType.KV, localDiskManager.dataDirs(), conf, recoveryThreadsPerDataDir);
        RocksDBResourceContainer.validateConfiguration(conf);
        if (RocksDBResourceContainer.isL0MetadataPinningEnabled(conf)
                && conf.get(ConfigOptions.KV_COMPACTION_STYLE)
                        != ConfigOptions.CompactionStyle.LEVEL) {
            LOG.warn("RocksDB L0 metadata pinning is recommended only for LEVEL compaction.");
        }
        this.localDiskManager = localDiskManager;
        this.logManager = logManager;
        this.arrowBufferAllocator = BufferAllocatorUtil.createBufferAllocator(null);
        this.memorySegmentPool = LazyMemorySegmentPool.createServerBufferPool(conf);
        this.zkClient = zkClient;
        this.clock = clock;
        this.serverMetricGroup = tabletServerMetricGroup;
        this.managedMemory =
                conf.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE).getBytes() > 0
                        ? new RocksDBMemoryManager(
                                conf.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE)
                                        .getBytes(),
                                conf.get(
                                                ConfigOptions
                                                        .KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA)
                                        .getBytes(),
                                conf.get(
                                        ConfigOptions
                                                .KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO))
                        : null;
        this.sharedRocksDBRateLimiter = createSharedRateLimiter(conf);
        this.sharedBlockCache = managedMemory == null ? createSharedBlockCache(conf) : null;
        this.currentSharedRateLimitBytesPerSec =
                conf.get(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC).getBytes();
        this.batchOldValueLookupEnabled =
                new AtomicBoolean(conf.get(ConfigOptions.KV_WRITE_BATCH_OLD_VALUE_LOOKUP_ENABLED));
        KvFlushScheduler createdFlushScheduler =
                kvFlushScheduler != null ? kvFlushScheduler : new KvFlushScheduler(conf);
        @Nullable Cache createdWriteBufferAccountingCache = null;
        @Nullable WriteBufferManager createdWriteBufferManager = null;
        try {
            long sharedWriteBufferCapacity =
                    managedMemory == null
                            ? conf.get(ConfigOptions.KV_SHARED_WRITE_BUFFER_SIZE).getBytes()
                            : 0;
            if (sharedWriteBufferCapacity > 0) {
                RocksDB.loadLibrary();
                createdWriteBufferAccountingCache = new LRUCache(sharedWriteBufferCapacity);
                createdWriteBufferManager =
                        new WriteBufferManager(
                                sharedWriteBufferCapacity, createdWriteBufferAccountingCache);
            }
            this.sharedWriteBufferAccountingCache = createdWriteBufferAccountingCache;
            this.sharedWriteBufferManager = createdWriteBufferManager;
            tabletServerMetricGroup.setSharedWriteBufferMetrics(
                    this::getSharedWriteBufferUsage, sharedWriteBufferCapacity);
            // bind the pool as the data source locally so the supplier does not capture the
            // whole KvManager, and convert pages to bytes here rather than in the metric group
            LazyMemorySegmentPool walPool = memorySegmentPool;
            tabletServerMetricGroup.registerKvWalMemoryPoolMetrics(
                    () -> (long) walPool.usedPages() * walPool.pageSize(), walPool.totalSize());
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(createdWriteBufferManager);
            IOUtils.closeQuietly(createdWriteBufferAccountingCache);
            IOUtils.closeQuietly(createdFlushScheduler);
            IOUtils.closeQuietly(arrowBufferAllocator);
            try {
                memorySegmentPool.close();
            } catch (RuntimeException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            }
            IOUtils.closeQuietly(sharedRocksDBRateLimiter);
            IOUtils.closeQuietly(sharedBlockCache);
            throw e;
        }
        this.kvFlushScheduler = createdFlushScheduler;
        this.deletionVectorScheduler =
                new DeletionVectorScheduler(
                        conf.get(ConfigOptions.KV_DELETION_VECTORS_REBUILD_THREAD_NUM));
        if (sharedBlockCache != null) {
            tabletServerMetricGroup.setSharedBlockCacheMetrics(
                    this::getSharedBlockCacheUsage,
                    this::getSharedBlockCachePinnedUsage,
                    conf.get(ConfigOptions.KV_SHARED_BLOCK_CACHE_SIZE).getBytes());
        }
        if (managedMemory != null) {
            tabletServerMetricGroup.setManagedRocksDBMemoryMetrics(
                    managedMemory::getCacheUsage,
                    managedMemory::getPinnedUsage,
                    managedMemory::getCapacity,
                    managedMemory::getWriteBufferUsage,
                    managedMemory::getWriteBufferCapacity,
                    managedMemory::getCacheUsageWithoutWriteBuffer);
        }
    }

    private static RateLimiter createSharedRateLimiter(Configuration conf) {
        long sharedRateLimitBytesPerSecond =
                conf.get(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC).getBytes();

        RocksDB.loadLibrary();
        // Always create a shared rate limiter with the configured rate limit.
        // The rate limiter is always enabled with a default value of Long.MAX_VALUE (effectively
        // unlimited).
        // This avoids the overhead of dynamically enabling/disabling the rate limiter.
        // refill_period_us is set to 100ms, fairness is set to 10
        return new RateLimiter(
                sharedRateLimitBytesPerSecond,
                RateLimiter.DEFAULT_REFILL_PERIOD_MICROS,
                RateLimiter.DEFAULT_FAIRNESS,
                RateLimiterMode.WRITES_ONLY,
                false);
    }

    private static @Nullable Cache createSharedBlockCache(Configuration conf) {
        long sharedBlockCacheSize = conf.get(ConfigOptions.KV_SHARED_BLOCK_CACHE_SIZE).getBytes();
        if (sharedBlockCacheSize == 0) {
            return null;
        }
        RocksDB.loadLibrary();
        // Let HyperClockCache size its table automatically and choose its default shard count.
        return new HyperClockCache(sharedBlockCacheSize, 0, -1, false);
    }

    public static KvManager create(
            Configuration conf,
            ZooKeeperClient zkClient,
            LogManager logManager,
            TabletServerMetricGroup tabletServerMetricGroup,
            LocalDiskManager localDiskManager)
            throws IOException {
        return create(
                conf,
                zkClient,
                logManager,
                tabletServerMetricGroup,
                localDiskManager,
                null,
                SystemClock.getInstance());
    }

    /**
     * Creates a KvManager with a caller-provided flush scheduler ({@code null} means the manager
     * creates its own). Only used by tests that need deterministic control over when the
     * asynchronous KV flush runs.
     */
    @VisibleForTesting
    public static KvManager create(
            Configuration conf,
            ZooKeeperClient zkClient,
            LogManager logManager,
            TabletServerMetricGroup tabletServerMetricGroup,
            LocalDiskManager localDiskManager,
            @Nullable KvFlushScheduler kvFlushScheduler)
            throws IOException {
        return create(
                conf,
                zkClient,
                logManager,
                tabletServerMetricGroup,
                localDiskManager,
                kvFlushScheduler,
                SystemClock.getInstance());
    }

    public static KvManager create(
            Configuration conf,
            ZooKeeperClient zkClient,
            LogManager logManager,
            TabletServerMetricGroup tabletServerMetricGroup,
            LocalDiskManager localDiskManager,
            Clock clock)
            throws IOException {
        return create(
                conf, zkClient, logManager, tabletServerMetricGroup, localDiskManager, null, clock);
    }

    @VisibleForTesting
    public static KvManager create(
            Configuration conf,
            ZooKeeperClient zkClient,
            LogManager logManager,
            TabletServerMetricGroup tabletServerMetricGroup,
            LocalDiskManager localDiskManager,
            @Nullable KvFlushScheduler kvFlushScheduler,
            Clock clock)
            throws IOException {
        return new KvManager(
                localDiskManager,
                conf,
                zkClient,
                conf.getInt(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS),
                logManager,
                tabletServerMetricGroup,
                kvFlushScheduler,
                clock);
    }

    /**
     * Returns the shared block cache usage in bytes, or 0 if shared cache is disabled.
     *
     * @return shared block cache usage in bytes
     */
    private long getSharedBlockCacheUsage() {
        return sharedBlockCache != null ? sharedBlockCache.getUsage() : 0L;
    }

    /**
     * Returns the shared block cache pinned usage in bytes, or 0 if shared cache is disabled.
     *
     * @return shared block cache pinned usage in bytes
     */
    private long getSharedBlockCachePinnedUsage() {
        return sharedBlockCache != null ? sharedBlockCache.getPinnedUsage() : 0L;
    }

    private long getSharedWriteBufferUsage() {
        return sharedWriteBufferAccountingCache != null
                ? sharedWriteBufferAccountingCache.getUsage()
                : 0L;
    }

    /**
     * Starts the manager by deleting local KV directories left by a previous TabletServer process.
     *
     * <p>This must run before the TabletServer accepts replica assignments. Leaders rebuild KV
     * state from snapshots and logs, while followers never open these directories. Scan the disk
     * rather than registered tablets so that KV directories without logs or table metadata are also
     * removed. Symbolic links below a data directory are skipped, and cleanup I/O failures are
     * logged without preventing startup or cleanup of other tablets and data directories.
     * Directories are atomically renamed before deletion so that partially deleted state cannot be
     * reopened as a live KV tablet.
     */
    public void startup() {
        cleanupStaleKvDirectories();
    }

    private void cleanupStaleKvDirectories() {
        checkState(!isShutdown, "Cannot clean KV directories after shutdown.");
        checkState(currentKvs.isEmpty(), "Cannot clean KV directories while KV tablets are open.");
        for (File dataDir : dataDirs) {
            try {
                Path realDataDir = dataDir.toPath().toRealPath();
                List<File> staleDirs =
                        listTabletsToLoad(realDataDir.toFile(), this::listCleanupDirectories);
                int deletedDirectories = 0;
                for (File tabletDir : staleDirs) {
                    try {
                        deleteStaleKvDirectory(tabletDir.toPath(), realDataDir);
                        deletedDirectories++;
                    } catch (IOException e) {
                        LOG.warn(
                                "Failed to clean stale KV tablet directory {}. "
                                        + "Continuing cleanup of other tablet directories.",
                                tabletDir,
                                e);
                    }
                }
                LOG.info(
                        "Cleaned up {} of {} stale KV tablet directories in {}.",
                        deletedDirectories,
                        staleDirs.size(),
                        dataDir);
            } catch (IOException e) {
                LOG.warn(
                        "Failed to clean stale KV directories in {}. Skipping remaining "
                                + "cleanup for this data directory; startup will continue.",
                        dataDir,
                        e);
            }
        }
    }

    private void deleteStaleKvDirectory(Path tabletDir, Path dataDir) throws IOException {
        Path deletedDir = tabletDir;
        if (!tabletDir.getFileName().toString().endsWith(FlussPaths.DELETED_FILE_SUFFIX)) {
            deletedDir =
                    tabletDir.resolveSibling(
                            tabletDir.getFileName()
                                    + "."
                                    + UUID.randomUUID()
                                    + FlussPaths.DELETED_FILE_SUFFIX);
            // Never delete from the live path if atomic isolation fails. A unique name also lets
            // a new tablet be cleaned up while an earlier deletion is still pending.
            Files.move(tabletDir, deletedDir, StandardCopyOption.ATOMIC_MOVE);
            LOG.info(
                    "Moved stale KV tablet directory {} to {} for deletion.",
                    tabletDir,
                    deletedDir);
        }
        FileUtils.deleteDirectory(deletedDir.toFile());
        LOG.info("Deleted stale KV tablet directory {}.", deletedDir);
        deleteEmptyParentDirectories(deletedDir.getParent(), dataDir);
    }

    private List<File> listCleanupDirectories(File parent, Predicate<String> nameFilter)
            throws IOException {
        List<File> directories = new ArrayList<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(parent.toPath())) {
            for (Path entry : entries) {
                if (!nameFilter.test(entry.getFileName().toString())) {
                    continue;
                }
                BasicFileAttributes attributes =
                        Files.readAttributes(
                                entry, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (attributes.isSymbolicLink()) {
                    LOG.warn(
                            "Skipping symbolic link {} during stale KV cleanup; its target will "
                                    + "not be cleaned.",
                            entry);
                    continue;
                }
                if (attributes.isDirectory()) {
                    directories.add(entry.toFile());
                }
            }
        } catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
        return directories;
    }

    private void deleteEmptyParentDirectories(Path directory, Path dataDir) throws IOException {
        for (Path parent = directory;
                parent != null && parent.startsWith(dataDir) && !parent.equals(dataDir);
                parent = parent.getParent()) {
            try {
                Files.deleteIfExists(parent);
            } catch (DirectoryNotEmptyException e) {
                return;
            }
        }
    }

    public void shutdown() {
        shutdown(KvCloseMode.PRESERVE_LOCAL_STATE);
    }

    public void shutdown(KvCloseMode closeMode) {
        Objects.requireNonNull(closeMode, "closeMode");
        LOG.info("Shutting down KvManager with close mode {}.", closeMode);
        isShutdown = true;
        kvFlushScheduler.close();
        List<KvTablet> kvs = new ArrayList<>(currentKvs.values());
        closeTabletsConcurrently(
                        kvs, "kv-tablet-closing", kvTablet -> closeKvTablet(kvTablet, closeMode))
                .join();
        // after the tablets, whose close stops their rebuilds
        IOUtils.closeQuietly(deletionVectorScheduler);
        IOUtils.closeQuietly(sharedWriteBufferManager);
        IOUtils.closeQuietly(sharedWriteBufferAccountingCache);
        arrowBufferAllocator.close();
        memorySegmentPool.close();
        if (sharedRocksDBRateLimiter != null) {
            sharedRocksDBRateLimiter.close();
        }
        if (sharedBlockCache != null) {
            sharedBlockCache.close();
        }
        LOG.info("Shut down KvManager complete.");
    }

    private void closeKvTablet(KvTablet kvTablet, KvCloseMode closeMode) {
        try {
            kvTablet.close(closeMode);
        } catch (Exception e) {
            LOG.warn(
                    "Exception while closing kv tablet {} with mode {}.",
                    kvTablet.getTableBucket(),
                    closeMode,
                    e);
        }
    }

    /**
     * If the kv already exists, just return a copy of the existing kv. Otherwise, create a kv for
     * the given table and the given bucket.
     *
     * <p>Note: if the parameter {@code partitionName} is null, the log dir path is:
     * /{database}/{table-name}-{table_id}/kv-{bucket-id}. Otherwise, the log dir path is:
     * /{database}/{table-name}-{partitionName}-{table_id}-p{partition_id}/kv-{bucket-id}
     *
     * @param tablePath the table path of the bucket belongs to
     * @param tableBucket the table bucket
     * @param logTablet the cdc log tablet of the kv tablet
     * @param tableInfo the table metadata used to configure and encode this tablet
     * @param kvLogReader reads the log of the kv tablet, only needed for deletion vectors
     * @param flushCompleteListener invoked after each kv flush that made progress, nullable
     * @param valueTagSpec optional specification for tagged KV values
     */
    public KvTablet getOrCreateKv(
            PhysicalTablePath tablePath,
            TableBucket tableBucket,
            LogTablet logTablet,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            @Nullable KvLogReader kvLogReader,
            @Nullable Runnable flushCompleteListener,
            @Nullable KvValueTagSpec valueTagSpec)
            throws Exception {
        TableConfig tableConfig = tableInfo.getTableConfig();
        return inKvLock(
                tableBucket,
                () -> {
                    if (currentKvs.containsKey(tableBucket)) {
                        return currentKvs.get(tableBucket);
                    }

                    File tabletDir =
                            getOrCreateTabletDir(logTablet.getDataDir(), tablePath, tableBucket);
                    RowMerger merger =
                            RowMerger.create(tableConfig, tableConfig.getKvFormat(), schemaGetter);
                    AutoIncrementManager autoIncrementManager =
                            new AutoIncrementManager(
                                    schemaGetter,
                                    tablePath.getTablePath(),
                                    tableConfig,
                                    new ZkSequenceGeneratorFactory(zkClient));

                    KvTablet tablet =
                            KvTablet.create(
                                    tablePath,
                                    tableBucket,
                                    logTablet,
                                    tabletDir,
                                    conf,
                                    serverMetricGroup,
                                    arrowBufferAllocator,
                                    memorySegmentPool,
                                    tableConfig.getKvFormat(),
                                    merger,
                                    tableConfig.getArrowCompressionInfo(),
                                    schemaGetter,
                                    tableConfig.getChangelogImage(),
                                    sharedRocksDBRateLimiter,
                                    sharedBlockCache,
                                    sharedWriteBufferManager,
                                    statisticsRegistry,
                                    managedMemory,
                                    kvFlushScheduler,
                                    createDeletionVectorManagerFactory(
                                            tableInfo, tabletDir, logTablet, kvLogReader),
                                    flushCompleteListener,
                                    autoIncrementManager,
                                    clock,
                                    tableInfo,
                                    valueTagSpec,
                                    batchOldValueLookupEnabled::get);
                    currentKvs.put(tableBucket, tablet);

                    LOG.info(
                            "Created kv tablet for bucket {} in dir {}.",
                            tableBucket,
                            tabletDir.getAbsolutePath());

                    return tablet;
                });
    }

    /**
     * Create the tablet directory for the given table path and table bucket.
     *
     * <p>When the tablet directory exists, it will first delete it and create a new directory.
     *
     * @param tablePath the table path of the bucket
     * @param tableBucket the table bucket
     * @return the tablet directory
     */
    public File createTabletDir(
            File dataDir, PhysicalTablePath tablePath, TableBucket tableBucket) {
        File tabletDir = getTabletDir(dataDir, tablePath, tableBucket);

        // delete the tablet dir if exists
        FileUtils.deleteDirectoryQuietly(tabletDir);
        createTabletDirectory(tabletDir);
        return tabletDir;
    }

    // TODO: Move ownership and cleanup of these shared resources to TabletServer.
    /** Returns the shared Arrow allocator; callers must not close it. */
    public BufferAllocator getArrowBufferAllocator() {
        return arrowBufferAllocator;
    }

    /** Returns the shared memory segment pool; callers must not close it. */
    public LazyMemorySegmentPool getMemorySegmentPool() {
        return memorySegmentPool;
    }

    public Optional<KvTablet> getKv(TableBucket tableBucket) {
        return Optional.ofNullable(currentKvs.get(tableBucket));
    }

    public void dropKv(TableBucket tableBucket) {
        inKvLock(
                tableBucket,
                () -> {
                    doDropKv(tableBucket);
                    return null;
                });
    }

    private void doDropKv(TableBucket tableBucket) {
        KvTablet dropKvTablet = currentKvs.remove(tableBucket);
        if (dropKvTablet != null) {
            TablePath tablePath = dropKvTablet.getTablePath();
            try {
                dropKvTablet.drop();
                if (dropKvTablet.getPartitionName() == null) {
                    LOG.info(
                            "Deleted kv bucket {} for table {} in file path {}.",
                            tableBucket.getBucket(),
                            tablePath,
                            dropKvTablet.getKvTabletDir().getAbsolutePath());
                } else {
                    LOG.info(
                            "Deleted kv bucket {} for the partition {} of table {} in file path {}.",
                            tableBucket.getBucket(),
                            dropKvTablet.getPartitionName(),
                            tablePath,
                            dropKvTablet.getKvTabletDir().getAbsolutePath());
                }
            } catch (Exception e) {
                throw new KvStorageException(
                        String.format(
                                "Exception while deleting kv for table %s, bucket %s in dir %s.",
                                tablePath,
                                tableBucket.getBucket(),
                                dropKvTablet.getKvTabletDir().getAbsolutePath()),
                        e);
            }
        }
    }

    /** Opens a restored KV tablet with an optional value tag specification. */
    public KvTablet loadKv(
            File tabletDir,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            @Nullable KvLogReader kvLogReader,
            @Nullable Runnable flushCompleteListener,
            @Nullable KvValueTagSpec valueTagSpec)
            throws Exception {
        Tuple2<PhysicalTablePath, TableBucket> pathAndBucket = FlussPaths.parseTabletDir(tabletDir);
        PhysicalTablePath physicalTablePath = pathAndBucket.f0;
        TableBucket tableBucket = pathAndBucket.f1;
        return inKvLock(
                tableBucket,
                () ->
                        doLoadKv(
                                tabletDir,
                                physicalTablePath,
                                tableBucket,
                                tableInfo,
                                schemaGetter,
                                kvLogReader,
                                flushCompleteListener,
                                valueTagSpec));
    }

    private KvTablet doLoadKv(
            File tabletDir,
            PhysicalTablePath physicalTablePath,
            TableBucket tableBucket,
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            @Nullable KvLogReader kvLogReader,
            @Nullable Runnable flushCompleteListener,
            @Nullable KvValueTagSpec valueTagSpec)
            throws Exception {
        KvTablet currentKv = currentKvs.get(tableBucket);
        if (currentKv != null) {
            throw new IllegalStateException(
                    String.format(
                            "Duplicate kv tablet directories for bucket %s are found in both %s and %s. "
                                    + "Recover server from this "
                                    + "failure by manually deleting one of the two kv directories for this bucket. "
                                    + "It is recommended to delete the bucket in the kv tablet directory that is "
                                    + "known to have failed recently.",
                            tableBucket,
                            tabletDir.getAbsolutePath(),
                            currentKv.getKvTabletDir().getAbsolutePath()));
        }

        // get the log tablet for the kv tablet
        LogTablet logTablet =
                logManager
                        .getLog(tableBucket)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                String.format(
                                                        "Find a kv tablet for %s in dir %s to load, but can't find the log tablet for the bucket."
                                                                + " It is recommended to delete the dir %s to make the loading other kv tablets can success.",
                                                        tableBucket,
                                                        tabletDir.getAbsolutePath(),
                                                        tabletDir.getAbsolutePath())));

        TablePath tablePath = physicalTablePath.getTablePath();
        checkState(
                tableInfo.getTableId() == tableBucket.getTableId()
                        && tableInfo.getTablePath().equals(tablePath),
                "Mismatched table for %s",
                tableBucket);
        TableConfig tableConfig = tableInfo.getTableConfig();
        RowMerger rowMerger =
                RowMerger.create(tableConfig, tableConfig.getKvFormat(), schemaGetter);
        AutoIncrementManager autoIncrementManager =
                new AutoIncrementManager(
                        schemaGetter,
                        tablePath,
                        tableConfig,
                        new ZkSequenceGeneratorFactory(zkClient));
        KvTablet kvTablet =
                KvTablet.create(
                        physicalTablePath,
                        tableBucket,
                        logTablet,
                        tabletDir,
                        conf,
                        serverMetricGroup,
                        arrowBufferAllocator,
                        memorySegmentPool,
                        tableConfig.getKvFormat(),
                        rowMerger,
                        tableConfig.getArrowCompressionInfo(),
                        schemaGetter,
                        tableConfig.getChangelogImage(),
                        sharedRocksDBRateLimiter,
                        sharedBlockCache,
                        sharedWriteBufferManager,
                        statisticsRegistry,
                        managedMemory,
                        kvFlushScheduler,
                        createDeletionVectorManagerFactory(
                                tableInfo, tabletDir, logTablet, kvLogReader),
                        flushCompleteListener,
                        autoIncrementManager,
                        clock,
                        tableInfo,
                        valueTagSpec,
                        batchOldValueLookupEnabled::get);
        currentKvs.put(tableBucket, kvTablet);

        return kvTablet;
    }

    /** Returns null for tables without deletion vectors. */
    @Nullable
    private DeletionVectorManager.Factory createDeletionVectorManagerFactory(
            TableInfo tableInfo,
            File tabletDir,
            LogTablet logTablet,
            @Nullable KvLogReader kvLogReader) {
        if (!tableInfo.getTableConfig().isDeletionVectorsEnabled()) {
            return null;
        }
        TableBucket tableBucket = logTablet.getTableBucket();
        return (blockCache, writeBufferManager) ->
                DeletionVectorManager.open(
                        tableBucket,
                        tabletDir,
                        blockCache,
                        writeBufferManager,
                        logTablet::getHighWatermark,
                        deletionVectorScheduler,
                        new PositionIndexLoader(
                                tableBucket,
                                new FlussPositionIndexStore(
                                        FlussPaths.remoteLakeTableSnapshotDir(tableInfo, conf)),
                                () -> zkClient.getLakeTable(tableBucket.getTableId())),
                        new PendingDeletesRebuilder(kvLogReader, tableInfo));
    }

    /** Applies the latest table contribution once per metadata update. */
    public void updateTableMemory(long tableId, TableConfig tableConfig) {
        if (managedMemory != null) {
            managedMemory.updateTable(
                    tableId,
                    tableConfig
                            .getRocksDBManagedMemoryMaxBudgetPerReplica()
                            .map(MemorySize::getBytes)
                            .orElse(0L));
        }
    }

    public void deleteRemoteKvSnapshot(
            String remoteDataDir,
            TableInfo tableInfo,
            PhysicalTablePath physicalTablePath,
            TableBucket tableBucket) {
        FsPath remoteKvTabletDir =
                remoteTabletDir(
                        TabletType.KV, remoteDataDir, tableInfo, physicalTablePath, tableBucket);
        try {
            if (remoteKvTabletDir.getFileSystem().exists(remoteKvTabletDir)) {
                remoteKvTabletDir.getFileSystem().delete(remoteKvTabletDir, true);
                LOG.info("Delete table's remote bucket snapshot dir of {} success.", tableBucket);
            }
        } catch (Exception e) {
            LOG.error(
                    "Delete table's remote bucket snapshot dir of {} failed.",
                    remoteKvTabletDir,
                    e);
        }
    }

    // ============ ServerReconfigurable Implementation ============

    @Override
    public void validate(Configuration newConfig) throws ConfigException {
        if (isShutdown) {
            throw new ConfigException("Cannot reconfigure KvManager during shutdown");
        }
    }

    @Override
    public void reconfigure(Configuration newConfig) throws ConfigException {
        if (managedMemory != null) {
            long maxSize =
                    newConfig.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE).getBytes();
            long defaultBudget =
                    newConfig
                            .get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA)
                            .getBytes();
            double writeBufferRatio =
                    newConfig.get(
                            ConfigOptions
                                    .KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO);
            managedMemory.reconfigure(maxSize, defaultBudget, writeBufferRatio);
        }

        long newSharedRateLimitBytes =
                newConfig.get(ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC).getBytes();
        boolean newBatchOldValueLookupEnabled =
                newConfig.get(ConfigOptions.KV_WRITE_BATCH_OLD_VALUE_LOOKUP_ENABLED);

        // If value hasn't changed, skip
        if (newSharedRateLimitBytes == currentSharedRateLimitBytesPerSec) {
            batchOldValueLookupEnabled.set(newBatchOldValueLookupEnabled);
            LOG.debug(
                    "Shared RocksDB rate limiter config unchanged: {} bytes/sec",
                    newSharedRateLimitBytes);
            return;
        }

        long oldValue = currentSharedRateLimitBytesPerSec;

        try {
            // Apply new configuration using RocksDB API (thread-safe)
            // The rate limiter is always enabled, so we can safely reconfigure it
            sharedRocksDBRateLimiter.setBytesPerSecond(newSharedRateLimitBytes);
            currentSharedRateLimitBytesPerSec = newSharedRateLimitBytes;
            batchOldValueLookupEnabled.set(newBatchOldValueLookupEnabled);

            LOG.info(
                    "Shared RocksDB rate limiter reconfigured: {} bytes/sec ({}) -> {} bytes/sec ({})",
                    oldValue,
                    new MemorySize(oldValue).toHumanReadableString(),
                    newSharedRateLimitBytes,
                    new MemorySize(newSharedRateLimitBytes).toHumanReadableString());

        } catch (Exception e) {
            // If setting fails, throw ConfigException to trigger rollback
            throw new ConfigException(
                    "Failed to reconfigure shared RocksDB rate limiter: " + e.getMessage(), e);
        }
    }

    @VisibleForTesting
    boolean hasKvLock(TableBucket tableBucket) {
        return kvLocks.containsKey(tableBucket);
    }

    private <T, E extends Exception> T inKvLock(
            TableBucket tableBucket, SupplierWithException<T, E> action) throws E {
        return inTabletLock(tableBucket, kvLocks, currentKvs, action);
    }
}
