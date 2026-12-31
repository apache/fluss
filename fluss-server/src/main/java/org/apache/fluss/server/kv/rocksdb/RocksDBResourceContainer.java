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

package org.apache.fluss.server.kv.rocksdb;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.ReadableConfig;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.BloomFilter;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.CacheEntryRole;
import io.github.fluss_contrib.rocksdb.CacheUsageDecision;
import io.github.fluss_contrib.rocksdb.ChecksumType;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.CompactionStyle;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.HyperClockCache;
import io.github.fluss_contrib.rocksdb.IndexType;
import io.github.fluss_contrib.rocksdb.InfoLogLevel;
import io.github.fluss_contrib.rocksdb.PlainTableConfig;
import io.github.fluss_contrib.rocksdb.PrefixLayout;
import io.github.fluss_contrib.rocksdb.RateLimiter;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.TableFormatConfig;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/* This file is based on source code of Apache Flink Project (https://flink.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/**
 * The container for RocksDB resources, including predefined options, option factory and shared
 * resource among instances.
 *
 * <p>This should be the only entrance for {@link RocksDBKv} to get RocksDB options, and should be
 * properly (and necessarily) closed to prevent resource leak.
 */
public class RocksDBResourceContainer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RocksDBResourceContainer.class);

    // the filename length limit is 255 on most operating systems
    private static final int INSTANCE_PATH_LENGTH_LIMIT = 255 - "_LOG".length();

    private static final int FROCKSDB_COMPATIBLE_FORMAT_VERSION = 5;

    private static final int MIN_AUTO_BACKGROUND_JOBS = 2;
    private static final int MAX_AUTO_BACKGROUND_JOBS = 16;

    // Releasing rolling KV read snapshots advances oldest_snapshot_seqnum. With the default
    // zero delay, RocksDB can schedule a single-file BottommostFiles compaction for each
    // bottommost SST with largest_seqno > 0, even on insert-only tables. These rewrites can
    // double write amplification and prevent incremental KV snapshots from reusing SSTs.
    // Thirty days leaves time for normal compaction of hot data, outlasts Fluss's default
    // retention of seven daily partitions and matches RocksDB's 30-day maintenance timescale.
    // A finite delay still allows obsolete versions to be reclaimed on cold tables without
    // a CompactionFilter.
    private static final long BOTTOMMOST_FILE_COMPACTION_DELAY_SECONDS =
            Duration.ofDays(30).getSeconds();

    @Nullable private final File instanceRocksDBPath;

    /** The configurations from file. */
    private final ReadableConfig configuration;

    @Nullable private final PrefixLayout prefixLayout;

    private final boolean enableStatistics;

    /** The shared rate limiter for all RocksDB instances. */
    private final RateLimiter sharedRateLimiter;

    /** The shared block cache from KvManager, null if not using shared cache. */
    @Nullable private final Cache sharedBlockCache;

    /** The TabletServer-scoped shared write buffer manager, null for standalone containers. */
    @Nullable private final WriteBufferManager sharedWriteBufferManager;

    /** The statistics object for RocksDB, null if statistics is disabled. */
    @Nullable private Statistics statistics;

    /** The block cache for RocksDB, shared across column families. */
    @Nullable private Cache blockCache;

    @Nullable private RocksDBMemoryManager.Lease managedMemoryLease;

    /** The handles to be closed when the container is closed. */
    private final ArrayList<AutoCloseable> handlesToClose;

    @VisibleForTesting
    RocksDBResourceContainer() {
        this(new Configuration(), null, false, KvManager.getDefaultRateLimiter(), null, null);
    }

    public RocksDBResourceContainer(ReadableConfig configuration, @Nullable File instanceBasePath) {
        this(configuration, instanceBasePath, false, KvManager.getDefaultRateLimiter(), null, null);
    }

    public RocksDBResourceContainer(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics) {
        this(
                configuration,
                instanceBasePath,
                enableStatistics,
                KvManager.getDefaultRateLimiter(),
                null,
                null);
    }

    public RocksDBResourceContainer(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics,
            RateLimiter sharedRateLimiter) {
        this(configuration, instanceBasePath, enableStatistics, sharedRateLimiter, null, null);
    }

    public RocksDBResourceContainer(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache) {
        this(
                configuration,
                instanceBasePath,
                enableStatistics,
                sharedRateLimiter,
                sharedBlockCache,
                null);
    }

    /**
     * Creates a resource container that borrows TabletServer-scoped RocksDB resources.
     *
     * <p>The caller owns the shared rate limiter, block cache, and write buffer manager and must
     * keep them alive until this container is closed.
     */
    public RocksDBResourceContainer(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager) {
        this(
                configuration,
                instanceBasePath,
                enableStatistics,
                sharedRateLimiter,
                sharedBlockCache,
                sharedWriteBufferManager,
                null);
    }

    /** Creates RocksDB options with a matching prefix extractor and Bloom filter policy. */
    public RocksDBResourceContainer(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics,
            RateLimiter sharedRateLimiter,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager sharedWriteBufferManager,
            @Nullable PrefixLayout prefixLayout) {
        validateConfiguration(configuration);
        this.prefixLayout = prefixLayout;
        this.configuration = configuration;

        this.instanceRocksDBPath =
                instanceBasePath != null
                        ? RocksDBKvBuilder.getInstanceRocksDBPath(instanceBasePath)
                        : null;
        this.enableStatistics = enableStatistics;
        this.sharedRateLimiter =
                checkNotNull(sharedRateLimiter, "sharedRateLimiter must not be null");
        this.sharedBlockCache = sharedBlockCache;
        this.sharedWriteBufferManager = sharedWriteBufferManager;

        this.handlesToClose = new ArrayList<>();
    }

    /**
     * Creates a container using the shared cache and write buffer manager from the lease. The
     * container takes ownership of the lease on success and releases it after all native options.
     * If creation fails, the caller retains the lease.
     */
    public static RocksDBResourceContainer forManagedMemory(
            ReadableConfig configuration,
            @Nullable File instanceBasePath,
            boolean enableStatistics,
            RateLimiter sharedRateLimiter,
            RocksDBMemoryManager.Lease lease,
            @Nullable PrefixLayout prefixLayout) {
        RocksDBResourceContainer container =
                new RocksDBResourceContainer(
                        configuration,
                        instanceBasePath,
                        enableStatistics,
                        sharedRateLimiter,
                        lease.getCache(),
                        lease.getWriteBufferManager(),
                        prefixLayout);
        container.managedMemoryLease = lease;
        return container;
    }

    /**
     * Merges table-level RocksDB BlobDB overrides on top of the server configuration. Returns
     * {@code serverConf} directly when the table specifies no BlobDB overrides.
     */
    public static Configuration mergeTableBlobConfig(
            Configuration serverConf, TableConfig tableConfig) {
        if (!tableConfig.getRocksDBBlobEnabled().isPresent()
                && !tableConfig.getRocksDBBlobMinSize().isPresent()
                && !tableConfig.getRocksDBBlobFileSize().isPresent()
                && !tableConfig.getRocksDBBlobCompressionType().isPresent()
                && !tableConfig.getRocksDBBlobGcEnabled().isPresent()
                && !tableConfig.getRocksDBBlobGcAgeCutoff().isPresent()
                && !tableConfig.getRocksDBBlobGcForceThreshold().isPresent()
                && !tableConfig.getRocksDBBlobCompactionReadaheadSize().isPresent()
                && !tableConfig.getRocksDBBlobFileStartingLevel().isPresent()) {
            return serverConf;
        }
        Configuration merged = new Configuration(serverConf);
        tableConfig
                .getRocksDBBlobEnabled()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, v));
        tableConfig
                .getRocksDBBlobMinSize()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE, v));
        tableConfig
                .getRocksDBBlobFileSize()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE, v));
        tableConfig
                .getRocksDBBlobCompressionType()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE, v));
        tableConfig
                .getRocksDBBlobGcEnabled()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_ENABLED, v));
        tableConfig
                .getRocksDBBlobGcAgeCutoff()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF, v));
        tableConfig
                .getRocksDBBlobGcForceThreshold()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD, v));
        tableConfig
                .getRocksDBBlobCompactionReadaheadSize()
                .ifPresent(
                        v ->
                                merged.set(
                                        ConfigOptions.KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE,
                                        v));
        tableConfig
                .getRocksDBBlobFileStartingLevel()
                .ifPresent(v -> merged.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL, v));
        return merged;
    }

    /** Validates RocksDB options before allocating RocksDB resources. */
    public static void validateConfiguration(ReadableConfig configuration) {
        validateMaxBackgroundJobs(configuration.get(ConfigOptions.KV_MAX_BACKGROUND_THREADS));
        boolean managedMemoryEnabled =
                configuration.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE).getBytes() > 0;
        if (managedMemoryEnabled) {
            checkArgument(
                    configuration
                                    .get(
                                            ConfigOptions
                                                    .KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA)
                                    .getBytes()
                            > 0,
                    "%s must be positive.",
                    ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key());
            double ratio =
                    configuration.get(
                            ConfigOptions
                                    .KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO);
            checkArgument(
                    Double.isFinite(ratio) && ratio > 0 && ratio <= 1,
                    "%s must be finite and in (0, 1].",
                    ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO
                            .key());
        }
        if (usePartitionedIndexFilters(configuration, managedMemoryEnabled)) {
            checkArgument(
                    configuration.get(ConfigOptions.KV_METADATA_BLOCK_SIZE).getBytes() > 0,
                    "%s must be positive when partitioning is enabled.",
                    ConfigOptions.KV_METADATA_BLOCK_SIZE.key());
        }
        checkArgument(
                configuration.get(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE).getBytes() >= 0,
                "%s must be non-negative.",
                ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE.key());
        checkArgument(
                configuration.get(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE).getBytes() > 0,
                "%s must be positive.",
                ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE.key());
        double blobGcAgeCutoff = configuration.get(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF);
        checkArgument(
                Double.isFinite(blobGcAgeCutoff)
                        && blobGcAgeCutoff >= 0.0
                        && blobGcAgeCutoff <= 1.0,
                "%s must be finite and in [0.0, 1.0].",
                ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF.key());
        double blobGcForceThreshold =
                configuration.get(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD);
        checkArgument(
                Double.isFinite(blobGcForceThreshold)
                        && blobGcForceThreshold >= 0.0
                        && blobGcForceThreshold <= 1.0,
                "%s must be finite and in [0.0, 1.0].",
                ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD.key());
        checkArgument(
                configuration
                                .get(ConfigOptions.KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE)
                                .getBytes()
                        >= 0,
                "%s must be non-negative.",
                ConfigOptions.KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE.key());
        checkArgument(
                configuration.get(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL) >= 0,
                "%s must be non-negative.",
                ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL.key());
    }

    /** Returns whether RocksDB pins metadata for eligible L0 SST files. */
    public static boolean isL0MetadataPinningEnabled(ReadableConfig configuration) {
        return configuration.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE).getBytes() > 0
                || configuration.get(ConfigOptions.KV_PIN_L0_FILTER_AND_INDEX_BLOCKS_IN_CACHE);
    }

    /** Gets the RocksDB {@link DBOptions} to be used for RocksDB instances. */
    public DBOptions getDbOptions() throws IOException {
        // initial options from common profile
        DBOptions opt = createBaseCommonDBOptions();
        handlesToClose.add(opt);

        // load configurable options on top of pre-defined profile
        setDBOptionsFromConfigurableOptions(opt);

        // todo: maybe we can allow user define options factory and some predefined options
        //  just like Flink

        // add necessary default options
        opt = opt.setCreateIfMissing(true);

        // set shared rate limiter
        opt.setRateLimiter(sharedRateLimiter);
        if (sharedWriteBufferManager != null) {
            opt.setWriteBufferManager(sharedWriteBufferManager);
        }

        if (enableStatistics) {
            if (statistics == null) {
                statistics = new Statistics();
                handlesToClose.add(statistics);
            }
            opt.setStatistics(statistics);
        }

        return opt;
    }

    /** Gets the Statistics object if statistics is enabled, null otherwise. */
    @Nullable
    public Statistics getStatistics() {
        return statistics;
    }

    /**
     * Borrows table statistics before opening the RocksDB instance and releases them with this
     * container.
     */
    public void useSharedStatistics(RocksDBStatisticsRegistry.Lease lease) {
        checkState(enableStatistics && statistics == null, "Statistics are already configured.");
        statistics = lease.getStatistics();
        handlesToClose.add(lease);
    }

    /** Gets the block cache used by RocksDB, null if not yet initialized. */
    @Nullable
    public Cache getBlockCache() {
        return blockCache;
    }

    /** Gets the write buffer manager the memtables count against, null if none. */
    @Nullable
    public WriteBufferManager getWriteBufferManager() {
        return sharedWriteBufferManager;
    }

    /** Gets the RocksDB {@link ColumnFamilyOptions} to be used for all RocksDB instances. */
    public ColumnFamilyOptions getColumnOptions() {
        // initial options from common profile
        ColumnFamilyOptions opt = createBaseCommonColumnOptions();
        handlesToClose.add(opt);

        // load configurable options on top of pre-defined profile
        setColumnFamilyOptionsFromConfigurableOptions(opt, handlesToClose);
        if (prefixLayout != null) {
            opt.useLayoutPrefixExtractor(prefixLayout);
        }
        return opt;
    }

    /** Gets the RocksDB {@link WriteOptions} to be used for write operations. */
    public WriteOptions getWriteOptions() {
        // Disable WAL by default
        WriteOptions opt = new WriteOptions().setDisableWAL(true);
        handlesToClose.add(opt);

        return opt;
    }

    /** Gets the RocksDB {@link ReadOptions} to be used for read operations. */
    public ReadOptions getReadOptions() {
        ReadOptions opt = new ReadOptions();
        handlesToClose.add(opt);

        return opt;
    }

    void registerCloseableResource(AutoCloseable resource) {
        handlesToClose.add(checkNotNull(resource, "resource must not be null"));
    }

    @Override
    public void close() throws Exception {
        handlesToClose.forEach(IOUtils::closeQuietly);
        handlesToClose.clear();
        IOUtils.closeQuietly(managedMemoryLease);
        managedMemoryLease = null;
    }

    /** Create a {@link DBOptions} for RocksDB, including some common settings. */
    DBOptions createBaseCommonDBOptions() {
        // Metrics read live Statistics counters. RocksDB would also keep an in-memory history of
        // them in every instance, which nothing reads, so do not collect it.
        return new DBOptions()
                .setUseFsync(false)
                .setStatsDumpPeriodSec(0)
                .setStatsPersistPeriodSec(0);
    }

    /** Create a {@link ColumnFamilyOptions} for RocksDB, including some common settings. */
    ColumnFamilyOptions createBaseCommonColumnOptions() {
        // RocksDB's Java API has no setter for bottommost_file_compaction_delay.
        Properties props = new Properties();
        props.setProperty(
                "bottommost_file_compaction_delay",
                Long.toString(BOTTOMMOST_FILE_COMPACTION_DELAY_SECONDS));
        return checkNotNull(
                ColumnFamilyOptions.getColumnFamilyOptionsFromProps(props),
                "Failed to configure RocksDB bottommost_file_compaction_delay");
    }

    @Nullable
    private <T> T internalGetOption(ConfigOption<T> option) {
        return configuration.get(option);
    }

    @VisibleForTesting
    static int resolveMaxBackgroundJobs(int configuredThreads, int availableProcessors) {
        validateMaxBackgroundJobs(configuredThreads);
        if (configuredThreads == -1) {
            return Math.max(
                    MIN_AUTO_BACKGROUND_JOBS,
                    Math.min(MAX_AUTO_BACKGROUND_JOBS, (availableProcessors * 3) / 4));
        }
        return configuredThreads;
    }

    private static void validateMaxBackgroundJobs(int configuredThreads) {
        checkArgument(
                configuredThreads == -1 || configuredThreads > 0,
                "Invalid value %s for %s: must be a positive integer or -1 for auto-sizing.",
                configuredThreads,
                ConfigOptions.KV_MAX_BACKGROUND_THREADS.key());
    }

    @SuppressWarnings("ConstantConditions")
    private DBOptions setDBOptionsFromConfigurableOptions(DBOptions currentOptions)
            throws IOException {
        currentOptions.setMaxBackgroundJobs(
                resolveMaxBackgroundJobs(
                        internalGetOption(ConfigOptions.KV_MAX_BACKGROUND_THREADS),
                        Runtime.getRuntime().availableProcessors()));

        currentOptions.setMaxOpenFiles(internalGetOption(ConfigOptions.KV_MAX_OPEN_FILES));

        currentOptions.setUseDirectReads(internalGetOption(ConfigOptions.KV_USE_DIRECT_READS));

        currentOptions.setUseDirectIoForFlushAndCompaction(
                internalGetOption(ConfigOptions.KV_USE_DIRECT_IO_FOR_FLUSH_AND_COMPACTION));

        currentOptions.setCompactionReadaheadSize(
                internalGetOption(ConfigOptions.KV_COMPACTION_READAHEAD_SIZE).getBytes());

        currentOptions.setInfoLogLevel(
                toRocksDbInfoLogLevel(internalGetOption(ConfigOptions.KV_LOG_LEVEL)));

        String logDir = internalGetOption(ConfigOptions.KV_LOG_DIR);
        if (logDir == null || logDir.isEmpty()) {
            if (instanceRocksDBPath == null
                    || instanceRocksDBPath.getAbsolutePath().length()
                            <= INSTANCE_PATH_LENGTH_LIMIT) {
                relocateDefaultDbLogDir(currentOptions);
            } else {
                // disable log relocate when instance path length exceeds limit to prevent rocksdb
                // log file creation failure, details in FLINK-31743
                LOG.warn(
                        "RocksDB instance path length exceeds limit : {}, disable log relocate.",
                        instanceRocksDBPath);
            }
        } else {
            currentOptions.setDbLogDir(logDir);
        }

        currentOptions.setMaxLogFileSize(
                internalGetOption(ConfigOptions.KV_LOG_MAX_FILE_SIZE).getBytes());

        currentOptions.setKeepLogFileNum(internalGetOption(ConfigOptions.KV_LOG_FILE_NUM));

        return currentOptions;
    }

    @SuppressWarnings("ConstantConditions")
    private ColumnFamilyOptions setColumnFamilyOptionsFromConfigurableOptions(
            ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {

        currentOptions.setCompactionStyle(
                toRocksDbCompactionStyle(internalGetOption(ConfigOptions.KV_COMPACTION_STYLE)));

        currentOptions.setCompressionPerLevel(
                toRocksDbCompressionTypes(
                        internalGetOption(ConfigOptions.KV_COMPRESSION_PER_LEVEL)));

        currentOptions.setLevelCompactionDynamicLevelBytes(
                internalGetOption(ConfigOptions.KV_USE_DYNAMIC_LEVEL_SIZE));

        currentOptions.setTargetFileSizeBase(
                internalGetOption(ConfigOptions.KV_TARGET_FILE_SIZE_BASE).getBytes());

        currentOptions.setMaxBytesForLevelBase(
                internalGetOption(ConfigOptions.KV_MAX_SIZE_LEVEL_BASE).getBytes());

        currentOptions.setWriteBufferSize(
                internalGetOption(ConfigOptions.KV_WRITE_BUFFER_SIZE).getBytes());

        currentOptions.setMaxWriteBufferNumber(
                internalGetOption(ConfigOptions.KV_MAX_WRITE_BUFFER_NUMBER));

        currentOptions.setMinWriteBufferNumberToMerge(
                internalGetOption(ConfigOptions.KV_MIN_WRITE_BUFFER_NUMBER_TO_MERGE));

        boolean enableBlobFiles = internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED);
        currentOptions.setEnableBlobFiles(enableBlobFiles);
        if (enableBlobFiles) {
            currentOptions.setMinBlobSize(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE).getBytes());
            currentOptions.setBlobFileSize(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE).getBytes());
            currentOptions.setBlobCompressionType(
                    toRocksDbCompressionType(
                            internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE)));
            currentOptions.setEnableBlobGarbageCollection(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_GC_ENABLED));
            currentOptions.setBlobGarbageCollectionAgeCutoff(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF));
            currentOptions.setBlobGarbageCollectionForceThreshold(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD));
            currentOptions.setBlobCompactionReadaheadSize(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE)
                            .getBytes());
            currentOptions.setBlobFileStartingLevel(
                    internalGetOption(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL));
        }

        TableFormatConfig tableFormatConfig = currentOptions.tableFormatConfig();

        BlockBasedTableConfig blockBasedTableConfig;
        if (tableFormatConfig == null) {
            blockBasedTableConfig = new BlockBasedTableConfig();
        } else {
            if (tableFormatConfig instanceof PlainTableConfig) {
                // if the table format config is PlainTableConfig, we just return current
                // column-family options
                return currentOptions;
            } else {
                blockBasedTableConfig = (BlockBasedTableConfig) tableFormatConfig;
            }
        }

        // Keep snapshots readable by FRocksDB 6.20.3.
        blockBasedTableConfig
                .setFormatVersion(FROCKSDB_COMPATIBLE_FORMAT_VERSION)
                .setChecksumType(ChecksumType.kCRC32c)
                .setUniformCvThreshold(-1);

        blockBasedTableConfig.setBlockSize(
                internalGetOption(ConfigOptions.KV_BLOCK_SIZE).getBytes());

        blockBasedTableConfig.setMetadataBlockSize(
                internalGetOption(ConfigOptions.KV_METADATA_BLOCK_SIZE).getBytes());

        // Create an explicit block cache for accurate memory tracking
        if (sharedBlockCache != null) {
            // Use shared block cache, do NOT add to handlesToClose (managed by KvManager)
            blockCache = sharedBlockCache;
            blockBasedTableConfig.setBlockCache(sharedBlockCache);
        } else {
            long blockCacheSize = internalGetOption(ConfigOptions.KV_BLOCK_CACHE_SIZE).getBytes();
            blockCache = new HyperClockCache(blockCacheSize, 0, -1, false);
            handlesToClose.add(blockCache);
            blockBasedTableConfig.setBlockCache(blockCache);
        }

        if (managedMemoryLease != null) {
            blockBasedTableConfig
                    .setCacheUsageCharged(
                            CacheEntryRole.BLOCK_BASED_TABLE_READER, CacheUsageDecision.ENABLED)
                    .setCacheUsageCharged(CacheEntryRole.FILE_METADATA, CacheUsageDecision.ENABLED)
                    .setCacheUsageCharged(
                            CacheEntryRole.FILTER_CONSTRUCTION, CacheUsageDecision.ENABLED);
        }

        boolean managedMemoryEnabled =
                configuration.get(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE).getBytes() > 0;
        boolean partitioning = usePartitionedIndexFilters(configuration, managedMemoryEnabled);
        boolean wholeKeyFiltering = internalGetOption(ConfigOptions.KV_USE_BLOOM_FILTER);
        boolean hasBloomFilter = wholeKeyFiltering || prefixLayout != null;
        blockBasedTableConfig.setIndexType(
                partitioning ? IndexType.kTwoLevelIndexSearch : IndexType.kBinarySearch);
        blockBasedTableConfig.setPartitionFilters(partitioning && hasBloomFilter);

        // Configure index and filter blocks caching
        blockBasedTableConfig.setCacheIndexAndFilterBlocks(
                managedMemoryEnabled
                        || internalGetOption(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS));
        blockBasedTableConfig.setCacheIndexAndFilterBlocksWithHighPriority(
                internalGetOption(
                        ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS_WITH_HIGH_PRIORITY));
        blockBasedTableConfig.setPinL0FilterAndIndexBlocksInCache(
                isL0MetadataPinningEnabled(configuration));
        blockBasedTableConfig.setPinTopLevelIndexAndFilter(
                managedMemoryEnabled
                        || internalGetOption(ConfigOptions.KV_PIN_TOP_LEVEL_INDEX_AND_FILTER));

        if (hasBloomFilter) {
            final double bitsPerKey = internalGetOption(ConfigOptions.KV_BLOOM_FILTER_BITS_PER_KEY);
            BloomFilter bloomFilter = new BloomFilter(bitsPerKey);
            handlesToClose.add(bloomFilter);
            blockBasedTableConfig.setWholeKeyFiltering(wholeKeyFiltering);
            blockBasedTableConfig.setFilterPolicy(bloomFilter);
        }

        return currentOptions.setTableFormatConfig(blockBasedTableConfig);
    }

    private static boolean usePartitionedIndexFilters(
            ReadableConfig configuration, boolean managedMemoryEnabled) {
        return managedMemoryEnabled
                || configuration.get(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS);
    }

    /**
     * Relocates the default log directory of RocksDB with the Fluss log directory. Finds the Fluss
     * log directory using log.file Java property that is set during startup.
     *
     * @param dbOptions The RocksDB {@link DBOptions}.
     */
    private void relocateDefaultDbLogDir(DBOptions dbOptions) throws IOException {
        String logFilePath = System.getProperty("log.file");
        if (logFilePath != null) {
            File logFile = resolveFileLocation(logFilePath);
            if (logFile != null && resolveFileLocation(logFile.getParent()) != null) {
                File logFileDirectory = logFile.getParentFile();
                File rocksDbLogDirectory = FileUtils.createDirectory(logFileDirectory, "rocksdb");
                if (resolveFileLocation(rocksDbLogDirectory.getAbsolutePath()) != null) {
                    dbOptions.setDbLogDir(rocksDbLogDirectory.getAbsolutePath());
                }
            }
        }
    }

    File getInstanceRocksDBPath() {
        return instanceRocksDBPath;
    }

    private List<CompressionType> toRocksDbCompressionTypes(
            List<ConfigOptions.KvCompressionType> compressionTypes) {
        List<CompressionType> rocksdbCompressionTypes = new ArrayList<>();
        for (ConfigOptions.KvCompressionType compressionType : compressionTypes) {
            rocksdbCompressionTypes.add(toRocksDbCompressionType(compressionType));
        }
        return rocksdbCompressionTypes;
    }

    private CompressionType toRocksDbCompressionType(
            ConfigOptions.KvCompressionType compressionType) {
        switch (compressionType) {
            case NO:
                return CompressionType.NO_COMPRESSION;
            case LZ4:
                return CompressionType.LZ4_COMPRESSION;
            case SNAPPY:
                return CompressionType.SNAPPY_COMPRESSION;
            case ZSTD:
                return CompressionType.ZSTD_COMPRESSION;
            default:
                throw new IllegalArgumentException(
                        "Unsupported compression type: " + compressionType);
        }
    }

    private CompactionStyle toRocksDbCompactionStyle(
            ConfigOptions.CompactionStyle compactionStyle) {
        switch (compactionStyle) {
            case LEVEL:
                return CompactionStyle.LEVEL;
            case UNIVERSAL:
                return CompactionStyle.UNIVERSAL;
            case FIFO:
                return CompactionStyle.FIFO;
            case NONE:
                return CompactionStyle.NONE;
        }
        return CompactionStyle.NONE;
    }

    private InfoLogLevel toRocksDbInfoLogLevel(ConfigOptions.InfoLogLevel infoLogLevel) {
        switch (infoLogLevel) {
            case DEBUG_LEVEL:
                return InfoLogLevel.DEBUG_LEVEL;
            case INFO_LEVEL:
                return InfoLogLevel.INFO_LEVEL;
            case WARN_LEVEL:
                return InfoLogLevel.WARN_LEVEL;
            case ERROR_LEVEL:
                return InfoLogLevel.ERROR_LEVEL;
            case FATAL_LEVEL:
                return InfoLogLevel.FATAL_LEVEL;
            case HEADER_LEVEL:
                return InfoLogLevel.HEADER_LEVEL;
            case NUM_INFO_LOG_LEVELS:
                return InfoLogLevel.NUM_INFO_LOG_LEVELS;
        }
        return InfoLogLevel.INFO_LEVEL;
    }

    /**
     * Verify log file location.
     *
     * @param logFilePath Path to log file
     * @return File or null if not a valid log file
     */
    private File resolveFileLocation(String logFilePath) {
        File logFile = new File(logFilePath);
        return (logFile.exists() && logFile.canRead()) ? logFile : null;
    }
}
