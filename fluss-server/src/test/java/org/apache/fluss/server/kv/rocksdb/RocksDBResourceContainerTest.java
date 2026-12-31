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

import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.server.exception.KvBuildingException;
import org.apache.fluss.server.kv.KvManager;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.BloomFilter;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.CacheEntryRole;
import io.github.fluss_contrib.rocksdb.CacheUsageDecision;
import io.github.fluss_contrib.rocksdb.Checkpoint;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.CompactionStyle;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.Env;
import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.HyperClockCache;
import io.github.fluss_contrib.rocksdb.IndexType;
import io.github.fluss_contrib.rocksdb.InfoLogLevel;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.OptionsUtil;
import io.github.fluss_contrib.rocksdb.PrefixLayout;
import io.github.fluss_contrib.rocksdb.RateLimiter;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import io.github.fluss_contrib.rocksdb.WriteOptions;
import io.github.fluss_contrib.rocksdb.util.SizeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.apache.fluss.server.kv.rocksdb.RocksDBResourceContainer.resolveMaxBackgroundJobs;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests to guard {@link org.apache.fluss.server.kv.rocksdb.RocksDBResourceContainer}. */
class RocksDBResourceContainerTest {

    @Test
    void testBottommostFileCompactionDelay(@TempDir Path dbPath) throws Exception {
        try (RocksDBResourceContainer container = new RocksDBResourceContainer();
                Options options =
                        new Options(container.getDbOptions(), container.getColumnOptions())
                                .setCreateIfMissing(true);
                RocksDB db = RocksDB.open(options, dbPath.toString())) {
            String file = OptionsUtil.getLatestOptionsFileName(db.getName(), Env.getDefault());
            assertThat(Files.readAllLines(dbPath.resolve(file)))
                    .extracting(String::trim)
                    .contains("bottommost_file_compaction_delay=2592000");
        }
    }

    @Test
    void testManagedMemoryConfigurationMatrix() throws Exception {
        Configuration conf = new Configuration();
        ConfigOption<MemorySize> budgetPerReplica =
                ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA;
        ConfigOption<Double> flushThresholdRatio =
                ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO;
        conf.set(budgetPerReplica, MemorySize.ZERO);
        conf.set(flushThresholdRatio, Double.NaN);
        RocksDBResourceContainer.validateConfiguration(conf);
        conf.removeConfig(budgetPerReplica);

        conf.set(ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE, MemorySize.ofMebiBytes(64));
        for (double ratio : new double[] {Double.NaN, 0, 1.1}) {
            conf.set(flushThresholdRatio, ratio);
            assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                    .hasMessageContaining(flushThresholdRatio.key());
        }
        conf.removeConfig(flushThresholdRatio);
        conf.set(budgetPerReplica, MemorySize.ZERO);
        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .hasMessageContaining(budgetPerReplica.key());
        conf.removeConfig(budgetPerReplica);
        conf.set(ConfigOptions.KV_METADATA_BLOCK_SIZE, MemorySize.ZERO);
        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .hasMessageContaining(ConfigOptions.KV_METADATA_BLOCK_SIZE.key());
        conf.removeConfig(ConfigOptions.KV_METADATA_BLOCK_SIZE);

        conf.setString("kv.rocksdb.bloom-filter.block-based-mode", "true");
        conf.set(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS, false);
        conf.set(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS, false);
        conf.set(ConfigOptions.KV_PIN_TOP_LEVEL_INDEX_AND_FILTER, false);
        conf.set(ConfigOptions.KV_PIN_L0_FILTER_AND_INDEX_BLOCKS_IN_CACHE, false);
        RocksDB.loadLibrary();
        RocksDBMemoryManager manager =
                new RocksDBMemoryManager(64L * 1024 * 1024, 8L * 1024 * 1024, 0.5);
        try (RocksDBMemoryManager.Lease lease = manager.acquire(1, 8L * 1024 * 1024);
                RocksDBResourceContainer container =
                        RocksDBResourceContainer.forManagedMemory(
                                conf,
                                null,
                                false,
                                KvManager.getDefaultRateLimiter(),
                                lease,
                                null)) {
            BlockBasedTableConfig options =
                    (BlockBasedTableConfig) container.getColumnOptions().tableFormatConfig();
            assertThat(options.cacheIndexAndFilterBlocks()).isTrue();
            assertThat(options.cacheIndexAndFilterBlocksWithHighPriority()).isTrue();
            assertThat(options.indexType()).isEqualTo(IndexType.kTwoLevelIndexSearch);
            assertThat(options.partitionFilters()).isTrue();
            assertThat(options.pinTopLevelIndexAndFilter()).isTrue();
            assertThat(options.pinL0FilterAndIndexBlocksInCache()).isTrue();
            for (CacheEntryRole role :
                    Arrays.asList(
                            CacheEntryRole.BLOCK_BASED_TABLE_READER,
                            CacheEntryRole.FILE_METADATA,
                            CacheEntryRole.FILTER_CONSTRUCTION)) {
                assertThat(options.cacheUsageCharged(role))
                        .as("Managed charge for %s", role)
                        .isEqualTo(CacheUsageDecision.ENABLED);
            }
        }
    }

    @Test
    void testManagedContributionsSaturateWithoutLosingLiveCounts() {
        RocksDB.loadLibrary();
        long maximum = MemorySize.ofMebiBytes(64).getBytes();
        RocksDBMemoryManager manager = new RocksDBMemoryManager(maximum, maximum, 0.5);
        try (RocksDBMemoryManager.Lease first = manager.acquire(1, Long.MAX_VALUE);
                RocksDBMemoryManager.Lease second = manager.acquire(1, Long.MAX_VALUE)) {
            assertThat(manager.getCapacity()).isEqualTo(maximum);
            manager.updateTable(1, 3);
            assertThat(manager.getCapacity()).isEqualTo(6);
        }
    }

    @Test
    void testFailedOpenReleasesSharedStatistics(@TempDir Path directory) throws Exception {
        File blocker = Files.createFile(directory.resolve("file")).toFile();
        File dbDirectory = new File(blocker, "db");
        RocksDBStatisticsRegistry registry = new RocksDBStatisticsRegistry();
        RocksDBStatisticsRegistry.Lease lease = registry.acquire(1);
        Statistics statistics = lease.getStatistics();
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(new Configuration(), dbDirectory, true)) {
            container.useSharedStatistics(lease);
            RocksDBKvBuilder builder =
                    new RocksDBKvBuilder(dbDirectory, container, container.getColumnOptions());
            assertThatThrownBy(builder::build).isInstanceOf(KvBuildingException.class);
            assertThat(statistics.isOwningHandle()).isFalse();
        }
        try (RocksDBStatisticsRegistry.Lease reopened = registry.acquire(1)) {
            assertThat(reopened.getStatistics()).isNotSameAs(statistics);
        }
    }

    @Test
    void testStatisticsWithoutInMemoryStatsHistory() throws Exception {
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(new Configuration(), null, true)) {
            DBOptions dbOptions = container.getDbOptions();
            assertThat(dbOptions.statistics()).isNotNull();
            assertThat(dbOptions.statsPersistPeriodSec()).isZero();
        }

        RocksDBStatisticsRegistry registry = new RocksDBStatisticsRegistry();
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(new Configuration(), null, true)) {
            container.useSharedStatistics(registry.acquire(1));
            DBOptions dbOptions = container.getDbOptions();
            assertThat(dbOptions.statistics()).isNotNull();
            assertThat(dbOptions.statsPersistPeriodSec()).isZero();
        }
    }

    @Test
    void testPartitioningDefaultsAndOverrides() throws Exception {
        for (boolean caching : new boolean[] {false, true}) {
            for (Boolean partitioning : new Boolean[] {null, false, true}) {
                Configuration conf = new Configuration();
                conf.set(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS, caching);
                conf.setString("kv.rocksdb.bloom-filter.block-based-mode", "ignored");
                if (partitioning != null) {
                    conf.set(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS, partitioning);
                }
                try (RocksDBResourceContainer container =
                        new RocksDBResourceContainer(conf, null)) {
                    BlockBasedTableConfig table =
                            (BlockBasedTableConfig)
                                    container.getColumnOptions().tableFormatConfig();
                    boolean enabled = Boolean.TRUE.equals(partitioning);
                    assertThat(table.indexType())
                            .isEqualTo(
                                    enabled
                                            ? IndexType.kTwoLevelIndexSearch
                                            : IndexType.kBinarySearch);
                    assertThat(table.partitionFilters()).isEqualTo(enabled);
                }
            }
        }
    }

    @Test
    void testPartitioningRequiresPositiveMetadataBlockSize() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS, true);
        conf.set(ConfigOptions.KV_METADATA_BLOCK_SIZE, MemorySize.ZERO);
        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .hasMessageContaining(ConfigOptions.KV_METADATA_BLOCK_SIZE.key());
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testPartitionedIndexBloomFilters(boolean wholeKey, boolean prefix) throws Exception {
        boolean filterEnabled = wholeKey || prefix;
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS, true);
        conf.set(ConfigOptions.KV_USE_BLOOM_FILTER, wholeKey);
        conf.set(ConfigOptions.KV_BLOOM_FILTER_BLOCK_BASED_MODE, !filterEnabled);
        PrefixLayout layout = prefix ? PrefixLayout.of(PrefixLayout.fixed(1)) : null;
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(
                        conf, null, false, KvManager.getDefaultRateLimiter(), null, null, layout)) {
            BlockBasedTableConfig table =
                    (BlockBasedTableConfig) container.getColumnOptions().tableFormatConfig();
            assertThat(table.indexType()).isEqualTo(IndexType.kTwoLevelIndexSearch);
            assertThat(table.partitionFilters()).isEqualTo(filterEnabled);
            if (filterEnabled) {
                assertThat(table.filterPolicy()).isInstanceOf(BloomFilter.class);
                assertThat(table.wholeKeyFiltering()).isEqualTo(wholeKey);
            } else {
                assertThat(table.filterPolicy()).isNull();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, true"})
    void testMixedSstIteratorsAfterPartitioningToggleAndCheckpoint(
            boolean shared, boolean cacheMetadata, @TempDir Path directory) throws Exception {
        String dbPath = directory.resolve("db").toString();
        String checkpointPath = directory.resolve("checkpoint").toString();
        try (Cache sharedCache =
                shared ? new HyperClockCache(64 * SizeUnit.MB, 0, -1, false) : null) {
            for (int phase = 0; phase < 3; phase++) {
                Configuration conf = new Configuration();
                conf.set(ConfigOptions.KV_PARTITIONED_INDEX_FILTERS, phase == 1);
                conf.set(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS, cacheMetadata);
                conf.set(ConfigOptions.KV_USE_BLOOM_FILTER, true);
                conf.set(ConfigOptions.KV_BLOCK_SIZE, MemorySize.parse("256b"));
                conf.set(ConfigOptions.KV_METADATA_BLOCK_SIZE, MemorySize.parse("256b"));
                try (RocksDBResourceContainer container =
                                new RocksDBResourceContainer(
                                        conf,
                                        null,
                                        false,
                                        KvManager.getDefaultRateLimiter(),
                                        sharedCache);
                        Options options =
                                new Options(container.getDbOptions(), container.getColumnOptions())
                                        .setDisableAutoCompactions(true);
                        RocksDB db = RocksDB.open(options, phase == 2 ? checkpointPath : dbPath)) {
                    Set<String> existingSstFiles =
                            new HashSet<>(db.getPropertiesOfAllTables().keySet());
                    for (int i = phase * 1000; i < (phase + 1) * 1000; i++) {
                        byte[] key = intKey(i);
                        db.put(key, key);
                    }
                    try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                        db.flush(flush);
                    }
                    boolean partitioned = phase == 1;
                    assertThat(db.getPropertiesOfAllTables().entrySet())
                            .filteredOn(entry -> !existingSstFiles.contains(entry.getKey()))
                            .singleElement()
                            .satisfies(
                                    entry -> {
                                        if (partitioned) {
                                            assertThat(entry.getValue().getIndexPartitions())
                                                    .isGreaterThan(1);
                                        } else {
                                            assertThat(entry.getValue().getIndexPartitions())
                                                    .isZero();
                                        }
                                    });
                    assertThat(db.getPropertiesOfAllTables()).hasSize(phase + 1);
                    int count = (phase + 1) * 1000;
                    for (int i = 0; i < count; i++) {
                        assertThat(db.get(intKey(i))).isEqualTo(intKey(i));
                    }
                    try (RocksIterator iterator = db.newIterator()) {
                        iterator.seekToFirst();
                        for (int i = 0; i < count; i++) {
                            assertThat(iterator.isValid()).isTrue();
                            assertThat(iterator.key()).isEqualTo(intKey(i));
                            assertThat(iterator.value()).isEqualTo(intKey(i));
                            iterator.next();
                        }
                        assertThat(iterator.isValid()).isFalse();
                        iterator.status();
                        iterator.seek(intKey(750));
                        assertThat(iterator.key()).isEqualTo(intKey(750));
                        iterator.prev();
                        assertThat(iterator.key()).isEqualTo(intKey(749));
                        if (phase > 0) {
                            iterator.seek(intKey(1750));
                            assertThat(iterator.isValid()).isTrue();
                            assertThat(iterator.key()).isEqualTo(intKey(1750));
                            iterator.prev();
                            assertThat(iterator.isValid()).isTrue();
                            assertThat(iterator.key()).isEqualTo(intKey(1749));
                            iterator.seek(intKey(1000));
                            assertThat(iterator.isValid()).isTrue();
                            assertThat(iterator.key()).isEqualTo(intKey(1000));
                            iterator.prev();
                            assertThat(iterator.isValid()).isTrue();
                            assertThat(iterator.key()).isEqualTo(intKey(999));
                        }
                        iterator.status();
                    }
                    if (phase == 1) {
                        try (Checkpoint checkpoint = Checkpoint.create(db)) {
                            checkpoint.createCheckpoint(checkpointPath);
                        }
                    }
                }
            }
        }
    }

    private static byte[] intKey(int value) {
        return ByteBuffer.allocate(4).putInt(value).array();
    }

    @Test
    void testFreeDBOptionsAfterClose() throws Exception {
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        DBOptions dbOptions = container.getDbOptions();
        assertThat(dbOptions.isOwningHandle()).isTrue();
        container.close();
        assertThat(dbOptions.isOwningHandle()).isFalse();
    }

    @Test
    void testFreeMultipleDBOptionsAfterClose() throws Exception {
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        final int optionNumber = 20;
        ArrayList<DBOptions> dbOptions = new ArrayList<>(optionNumber);
        for (int i = 0; i < optionNumber; i++) {
            dbOptions.add(container.getDbOptions());
        }
        container.close();
        for (DBOptions dbOption : dbOptions) {
            assertThat(dbOption.isOwningHandle()).isFalse();
        }
    }

    @Test
    void testFreeColumnOptionsAfterClose() throws Exception {
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        ColumnFamilyOptions columnFamilyOptions = container.getColumnOptions();
        assertThat(columnFamilyOptions.isOwningHandle()).isTrue();
        container.close();
        assertThat(columnFamilyOptions.isOwningHandle()).isFalse();
    }

    @Test
    void testFreeMultipleColumnOptionsAfterClose() throws Exception {
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        final int optionNumber = 20;
        ArrayList<ColumnFamilyOptions> columnFamilyOptions = new ArrayList<>(optionNumber);
        for (int i = 0; i < optionNumber; i++) {
            columnFamilyOptions.add(container.getColumnOptions());
        }
        container.close();
        for (ColumnFamilyOptions columnFamilyOption : columnFamilyOptions) {
            assertThat(columnFamilyOption.isOwningHandle()).isFalse();
        }
    }

    @Test
    void testFreeWriteReadOptionsAfterClose() throws Exception {
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        WriteOptions writeOptions = container.getWriteOptions();
        ReadOptions readOptions = container.getReadOptions();
        assertThat(writeOptions.isOwningHandle()).isTrue();
        assertThat(readOptions.isOwningHandle()).isTrue();
        container.close();
        assertThat(writeOptions.isOwningHandle()).isFalse();
        assertThat(readOptions.isOwningHandle()).isFalse();
    }

    @Test
    void testDefaultDbLogDir(@TempDir Path tempFolder) throws Exception {
        final File logFile = File.createTempFile(getClass().getSimpleName() + "-", ".log");
        // set the environment variable 'log.file' with the Flink log file location
        System.setProperty("log.file", logFile.getPath());
        try (RocksDBResourceContainer container = new RocksDBResourceContainer()) {
            assertThat(container.getDbOptions().infoLogLevel()).isEqualTo(InfoLogLevel.INFO_LEVEL);
            File rocksDbLogDirectory = new File(logFile.getParent(), "rocksdb");
            assertThat(container.getDbOptions().dbLogDir())
                    .isEqualTo(rocksDbLogDirectory.getAbsolutePath());
        } finally {
            logFile.delete();
        }

        // test the case that when the instance path is too long, we'll disable the log
        StringBuilder longInstanceBasePath =
                new StringBuilder(tempFolder.toFile().getAbsolutePath());
        while (longInstanceBasePath.length() < 255) {
            longInstanceBasePath.append("/append-for-long-path");
        }
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(
                        new Configuration(), new File(longInstanceBasePath.toString()))) {
            // the db log dir should be empty since we disable the log for the instance path is
            // too long
            assertThat(container.getDbOptions().dbLogDir()).isEmpty();
        } finally {
            logFile.delete();
        }
    }

    @ParameterizedTest
    @CsvSource(
            value = {"default, 2097152", "0b, 0", "4mb, 4194304"},
            nullValues = "default")
    void testCompactionReadaheadSize(String configuredSize, long expectedBytes) throws Exception {
        Configuration configuration = new Configuration();
        if (configuredSize != null) {
            configuration.setString(
                    ConfigOptions.KV_COMPACTION_READAHEAD_SIZE.key(), configuredSize);
        }
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(configuration, null)) {
            assertThat(container.getDbOptions().compactionReadaheadSize()).isEqualTo(expectedBytes);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "0, 2", "1, 2", "2, 2", "3, 2", "4, 3", "8, 6", "12, 9", "16, 12", "20, 15", "22, 16",
        "24, 16", "32, 16", "64, 16"
    })
    void testAutoSizedMaxBackgroundJobs(int cpus, int expectedJobs) {
        assertThat(resolveMaxBackgroundJobs(-1, cpus)).isEqualTo(expectedJobs);
    }

    @Test
    void testDefaultMaxBackgroundJobs() throws Exception {
        try (RocksDBResourceContainer container = new RocksDBResourceContainer()) {
            assertThat(container.getDbOptions().maxBackgroundJobs())
                    .isBetween(2, 16)
                    .isEqualTo(
                            resolveMaxBackgroundJobs(
                                    -1, Runtime.getRuntime().availableProcessors()));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 20})
    void testExplicitMaxBackgroundJobs(int configuredThreads) {
        assertThat(resolveMaxBackgroundJobs(configuredThreads, 8)).isEqualTo(configuredThreads);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -2})
    void testInvalidMaxBackgroundJobs(int configuredThreads) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_MAX_BACKGROUND_THREADS, configuredThreads);

        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("kv.rocksdb.thread.num");
        assertThatThrownBy(() -> new RocksDBResourceContainer(conf, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("kv.rocksdb.thread.num");
        assertThatThrownBy(() -> resolveMaxBackgroundJobs(configuredThreads, 8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("kv.rocksdb.thread.num");
    }

    @Test
    void testConfigurationOptionsFromConfig() throws Exception {
        Configuration configuration = new Configuration();

        configuration.setString(ConfigOptions.KV_LOG_LEVEL.key(), "DEBUG_LEVEL");
        configuration.setString(ConfigOptions.KV_LOG_DIR.key(), "/tmp/rocksdb-logs/");
        configuration.setString(ConfigOptions.KV_LOG_FILE_NUM.key(), "10");
        configuration.setString(ConfigOptions.KV_LOG_MAX_FILE_SIZE.key(), "2MB");
        configuration.setString(ConfigOptions.KV_COMPACTION_STYLE.key(), "level");
        configuration.setString(ConfigOptions.KV_USE_DYNAMIC_LEVEL_SIZE.key(), "TRUE");
        configuration.setString(ConfigOptions.KV_TARGET_FILE_SIZE_BASE.key(), "8 mb");
        configuration.setString(ConfigOptions.KV_MAX_SIZE_LEVEL_BASE.key(), "128MB");
        configuration.setString(ConfigOptions.KV_MAX_BACKGROUND_THREADS.key(), "4");
        configuration.set(ConfigOptions.KV_USE_DIRECT_READS, true);
        configuration.set(ConfigOptions.KV_USE_DIRECT_IO_FOR_FLUSH_AND_COMPACTION, true);
        configuration.setString(ConfigOptions.KV_MAX_WRITE_BUFFER_NUMBER.key(), "4");
        configuration.setString(ConfigOptions.KV_MIN_WRITE_BUFFER_NUMBER_TO_MERGE.key(), "2");
        configuration.setString(ConfigOptions.KV_WRITE_BUFFER_SIZE.key(), "64 MB");
        configuration.setString(ConfigOptions.KV_BLOCK_SIZE.key(), "4 kb");
        configuration.setString(ConfigOptions.KV_METADATA_BLOCK_SIZE.key(), "8 kb");
        configuration.setString(ConfigOptions.KV_BLOCK_CACHE_SIZE.key(), "512 mb");
        configuration.setString(ConfigOptions.KV_USE_BLOOM_FILTER.key(), "TRUE");
        configuration.set(
                ConfigOptions.KV_COMPRESSION_PER_LEVEL,
                Arrays.asList(
                        ConfigOptions.KvCompressionType.NO,
                        ConfigOptions.KvCompressionType.LZ4,
                        ConfigOptions.KvCompressionType.ZSTD));

        try (RocksDBResourceContainer optionsContainer =
                new RocksDBResourceContainer(configuration, null, true)) {

            DBOptions dbOptions = optionsContainer.getDbOptions();
            assertThat(dbOptions.maxOpenFiles()).isEqualTo(-1);
            assertThat(dbOptions.maxBackgroundJobs()).isEqualTo(4);
            assertThat(dbOptions.useDirectReads()).isTrue();
            assertThat(dbOptions.useDirectIoForFlushAndCompaction()).isTrue();
            assertThat(dbOptions.infoLogLevel()).isEqualTo(InfoLogLevel.DEBUG_LEVEL);
            assertThat(dbOptions.dbLogDir()).isEqualTo("/tmp/rocksdb-logs/");
            assertThat(dbOptions.keepLogFileNum()).isEqualTo(10);
            assertThat(dbOptions.maxLogFileSize()).isEqualTo(2 * SizeUnit.MB);
            assertThat(dbOptions.statistics()).isNotNull();
            assertThat(dbOptions.avoidFlushDuringShutdown()).isFalse();

            ColumnFamilyOptions columnOptions = optionsContainer.getColumnOptions();
            assertThat(columnOptions.compactionStyle()).isEqualTo(CompactionStyle.LEVEL);
            assertThat(columnOptions.levelCompactionDynamicLevelBytes()).isTrue();
            assertThat(columnOptions.targetFileSizeBase()).isEqualTo(8 * SizeUnit.MB);
            assertThat(columnOptions.maxBytesForLevelBase()).isEqualTo(128 * SizeUnit.MB);
            assertThat(columnOptions.maxWriteBufferNumber()).isEqualTo(4);
            assertThat(columnOptions.minWriteBufferNumberToMerge()).isEqualTo(2);
            assertThat(columnOptions.writeBufferSize()).isEqualTo(64 * SizeUnit.MB);
            assertThat(columnOptions.compressionPerLevel())
                    .isEqualTo(
                            Arrays.asList(
                                    CompressionType.NO_COMPRESSION,
                                    CompressionType.LZ4_COMPRESSION,
                                    CompressionType.ZSTD_COMPRESSION));

            BlockBasedTableConfig tableConfig =
                    (BlockBasedTableConfig) columnOptions.tableFormatConfig();
            assertThat(tableConfig.blockSize()).isEqualTo(4 * SizeUnit.KB);
            assertThat(tableConfig.metadataBlockSize()).isEqualTo(8 * SizeUnit.KB);
            assertThat(optionsContainer.getBlockCache()).isInstanceOf(HyperClockCache.class);
            assertThat(tableConfig.filterPolicy() instanceof BloomFilter).isTrue();
        }
    }

    @Test
    void testTableOptionsDefaultsAndOverrides() throws Exception {
        Configuration defaultConfig = new Configuration();
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(defaultConfig, null)) {
            ColumnFamilyOptions columnOptions = container.getColumnOptions();
            BlockBasedTableConfig tableConfig =
                    (BlockBasedTableConfig) columnOptions.tableFormatConfig();

            assertThat(tableConfig.cacheIndexAndFilterBlocks()).isFalse();
            for (CacheEntryRole role : CacheEntryRole.values()) {
                assertThat(tableConfig.cacheUsageCharged(role))
                        .isEqualTo(CacheUsageDecision.FALLBACK);
            }
            assertThat(tableConfig.cacheIndexAndFilterBlocksWithHighPriority()).isTrue();
            assertThat(tableConfig.pinL0FilterAndIndexBlocksInCache()).isFalse();
            assertThat(tableConfig.pinTopLevelIndexAndFilter()).isTrue();
        }

        Configuration customConfig = new Configuration();
        customConfig.setString(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS.key(), "true");
        customConfig.setString(
                ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS_WITH_HIGH_PRIORITY.key(), "false");
        customConfig.setString(
                ConfigOptions.KV_PIN_L0_FILTER_AND_INDEX_BLOCKS_IN_CACHE.key(), "true");
        customConfig.setString(ConfigOptions.KV_PIN_TOP_LEVEL_INDEX_AND_FILTER.key(), "false");

        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(customConfig, null)) {
            ColumnFamilyOptions columnOptions = container.getColumnOptions();
            BlockBasedTableConfig tableConfig =
                    (BlockBasedTableConfig) columnOptions.tableFormatConfig();

            assertThat(tableConfig.cacheIndexAndFilterBlocks()).isTrue();
            assertThat(tableConfig.cacheIndexAndFilterBlocksWithHighPriority()).isFalse();
            assertThat(tableConfig.pinL0FilterAndIndexBlocksInCache()).isTrue();
            assertThat(tableConfig.pinTopLevelIndexAndFilter()).isFalse();
        }
    }

    @Test
    void testTwoRocksDBInstancesShareCacheUntilOwnerClosesIt(@TempDir Path tempDir)
            throws Exception {
        byte[] firstKey = new byte[] {1};
        byte[] firstValue = new byte[4096];
        byte[] secondKey = new byte[] {2};
        byte[] secondValue = new byte[4096];

        try (Cache sharedCache = new HyperClockCache(64 * SizeUnit.MB, 0, -1, false);
                RocksDBKv firstKv =
                        buildRocksDBKvWithSharedCache(
                                tempDir.resolve("first").toFile(), sharedCache);
                RocksDBKv secondKv =
                        buildRocksDBKvWithSharedCache(
                                tempDir.resolve("second").toFile(), sharedCache)) {
            assertThat(firstKv.getBlockCache()).isSameAs(sharedCache);
            assertThat(secondKv.getBlockCache()).isSameAs(sharedCache);

            firstKv.put(firstKey, firstValue);
            secondKv.put(secondKey, secondValue);
            try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
                firstKv.getDb().flush(flushOptions);
                secondKv.getDb().flush(flushOptions);
            }

            assertThat(firstKv.get(firstKey)).isEqualTo(firstValue);
            assertThat(secondKv.get(secondKey)).isEqualTo(secondValue);
            assertThat(sharedCache.getUsage()).isPositive();

            firstKv.close();
            assertThat(sharedCache.isOwningHandle()).isTrue();
            assertThat(secondKv.get(secondKey)).isEqualTo(secondValue);
        }
    }

    @Test
    void testTwoRocksDBInstancesShareWriteBufferManager(@TempDir Path tempDir) throws Exception {
        byte[] value = new byte[(int) (512 * SizeUnit.KB)];
        RateLimiter rateLimiter = KvManager.getDefaultRateLimiter();

        try (Cache accountingCache = new LRUCache(4 * SizeUnit.MB);
                WriteBufferManager writeBufferManager =
                        new WriteBufferManager(4 * SizeUnit.MB, accountingCache);
                RocksDBKv firstKv =
                        buildRocksDBKvWithSharedWriteBufferManager(
                                tempDir.resolve("first").toFile(),
                                rateLimiter,
                                writeBufferManager);
                RocksDBKv secondKv =
                        buildRocksDBKvWithSharedWriteBufferManager(
                                tempDir.resolve("second").toFile(),
                                rateLimiter,
                                writeBufferManager)) {
            firstKv.put(new byte[] {1}, value);
            secondKv.put(new byte[] {2}, value);
            assertThat(accountingCache.getUsage()).isPositive();

            firstKv.close();
            assertThat(writeBufferManager.isOwningHandle()).isTrue();
            secondKv.put(new byte[] {3}, value);
            assertThat(secondKv.get(new byte[] {2})).isEqualTo(value);
        }
    }

    @Test
    void testIndependentCacheClosedOnContainerClose() throws Exception {
        // When no shared cache, the independent cache should be closed with the container
        RocksDBResourceContainer container = new RocksDBResourceContainer();
        container.getColumnOptions();
        Cache blockCache = container.getBlockCache();
        assertThat(blockCache).isNotNull();
        assertThat(blockCache.isOwningHandle()).isTrue();
        container.close();
        assertThat(blockCache.isOwningHandle()).isFalse();
    }

    @Test
    void testBlobDBConfigurationDefaultsAndOverrides() throws Exception {
        // Disabled by default
        try (RocksDBResourceContainer defaultContainer = new RocksDBResourceContainer()) {
            ColumnFamilyOptions columnOptions = defaultContainer.getColumnOptions();
            assertThat(columnOptions.enableBlobFiles()).isFalse();
        }

        // Enabled with custom cluster options
        Configuration clusterConf = new Configuration();
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, true);
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("8kb"));
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE, MemorySize.parse("128mb"));
        clusterConf.set(
                ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE,
                ConfigOptions.KvCompressionType.ZSTD);
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_ENABLED, false);
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF, 0.5);
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD, 0.75);
        clusterConf.set(
                ConfigOptions.KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE, MemorySize.parse("4mb"));
        clusterConf.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL, 1);

        try (RocksDBResourceContainer container = new RocksDBResourceContainer(clusterConf, null)) {
            ColumnFamilyOptions columnOptions = container.getColumnOptions();
            assertThat(columnOptions.enableBlobFiles()).isTrue();
            assertThat(columnOptions.minBlobSize()).isEqualTo(8 * SizeUnit.KB);
            assertThat(columnOptions.blobFileSize()).isEqualTo(128 * SizeUnit.MB);
            assertThat(columnOptions.blobCompressionType())
                    .isEqualTo(CompressionType.ZSTD_COMPRESSION);
            assertThat(columnOptions.enableBlobGarbageCollection()).isFalse();
            assertThat(columnOptions.blobGarbageCollectionAgeCutoff()).isEqualTo(0.5);
            assertThat(columnOptions.blobGarbageCollectionForceThreshold()).isEqualTo(0.75);
            assertThat(columnOptions.blobCompactionReadaheadSize()).isEqualTo(4 * SizeUnit.MB);
            assertThat(columnOptions.blobFileStartingLevel()).isEqualTo(1);
        }
    }

    @Test
    void testBlobDBConfigurationValidation() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE, MemorySize.ZERO);
        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE.key());
        conf.removeConfig(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE);

        for (double invalid : new double[] {-0.01, 1.01, Double.NaN, Double.POSITIVE_INFINITY}) {
            conf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF, invalid);
            assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF.key());
            conf.removeConfig(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF);

            conf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD, invalid);
            assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD.key());
            conf.removeConfig(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD);
        }

        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL, -1);
        assertThatThrownBy(() -> RocksDBResourceContainer.validateConfiguration(conf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ConfigOptions.KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL.key());
    }

    @Test
    void testMergeTableBlobConfigOverridesClusterDefaults() throws Exception {
        Configuration serverConf = new Configuration();
        serverConf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, false);
        serverConf.set(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("4kb"));
        serverConf.set(
                ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE,
                ConfigOptions.KvCompressionType.LZ4);

        // No table overrides -> returns exact same serverConf instance
        TableConfig emptyTableConfig = new TableConfig(new Configuration());
        assertThat(RocksDBResourceContainer.mergeTableBlobConfig(serverConf, emptyTableConfig))
                .isSameAs(serverConf);

        // Table enables BlobDB and overrides min-size & force-threshold while inheriting others
        Configuration tableProps = new Configuration();
        tableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_ENABLED, true);
        tableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("16kb"));
        tableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD, 0.5);
        Configuration merged =
                RocksDBResourceContainer.mergeTableBlobConfig(
                        serverConf, new TableConfig(tableProps));

        // Server config must remain unmutated
        assertThat(serverConf.get(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED)).isFalse();
        assertThat(serverConf.get(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE))
                .isEqualTo(MemorySize.parse("4kb"));

        try (RocksDBResourceContainer container = new RocksDBResourceContainer(merged, null)) {
            ColumnFamilyOptions cf = container.getColumnOptions();
            assertThat(cf.enableBlobFiles()).isTrue();
            assertThat(cf.minBlobSize()).isEqualTo(16 * SizeUnit.KB);
            assertThat(cf.blobCompressionType()).isEqualTo(CompressionType.LZ4_COMPRESSION);
            assertThat(cf.enableBlobGarbageCollection()).isTrue();
            assertThat(cf.blobGarbageCollectionAgeCutoff()).isEqualTo(0.25);
            assertThat(cf.blobGarbageCollectionForceThreshold()).isEqualTo(0.5);
        }

        // Table can also disable BlobDB when cluster default is enabled
        serverConf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, true);
        Configuration disableProps = new Configuration();
        disableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_ENABLED, false);
        Configuration disabledMerged =
                RocksDBResourceContainer.mergeTableBlobConfig(
                        serverConf, new TableConfig(disableProps));
        try (RocksDBResourceContainer container =
                new RocksDBResourceContainer(disabledMerged, null)) {
            assertThat(container.getColumnOptions().enableBlobFiles()).isFalse();
        }
    }

    private RocksDBKv buildRocksDBKvWithSharedCache(File directory, Cache sharedCache)
            throws Exception {
        RocksDBResourceContainer container =
                new RocksDBResourceContainer(
                        new Configuration(),
                        directory,
                        false,
                        KvManager.getDefaultRateLimiter(),
                        sharedCache);
        return new RocksDBKvBuilder(directory, container, container.getColumnOptions()).build();
    }

    private RocksDBKv buildRocksDBKvWithSharedWriteBufferManager(
            File directory, RateLimiter rateLimiter, WriteBufferManager writeBufferManager)
            throws Exception {
        RocksDBResourceContainer container =
                new RocksDBResourceContainer(
                        new Configuration(),
                        directory,
                        false,
                        rateLimiter,
                        null,
                        writeBufferManager);
        return new RocksDBKvBuilder(directory, container, container.getColumnOptions()).build();
    }
}
