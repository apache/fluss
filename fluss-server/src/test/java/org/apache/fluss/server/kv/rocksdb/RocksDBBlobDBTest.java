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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.rocksdb.RocksDBHandle;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.KvTabletTestUtils;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end tests for RocksDB integrated BlobDB (KV separation) support. */
class RocksDBBlobDBTest {

    @Test
    void testValueSizeThresholdFlushCompactionReopenAndReadOnlyScan(@TempDir Path tempDir)
            throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, true);
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("4kb"));
        conf.set(
                ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE,
                ConfigOptions.KvCompressionType.LZ4);

        File baseDir = tempDir.resolve("tablet").toFile();
        Path dbDir = RocksDBKvBuilder.getInstanceRocksDBPath(baseDir).toPath();

        byte[] smallKey = "small-key".getBytes(StandardCharsets.UTF_8);
        byte[] smallVal = filledBytes(512, (byte) 's');
        byte[] largeKey1 = "large-key-1".getBytes(StandardCharsets.UTF_8);
        byte[] largeVal1 = filledBytes(32 * 1024, (byte) 'L');
        byte[] largeKey2 = "large-key-2".getBytes(StandardCharsets.UTF_8);
        byte[] largeVal2 = filledBytes(64 * 1024, (byte) 'M');

        try (RocksDBKv kv = buildKv(baseDir, conf, true)) {
            // Small value (< 4KB) should stay inlined in SST with no .blob files created
            kv.put(smallKey, smallVal);
            flush(kv.getDb());
            assertThat(listBlobFiles(dbDir)).isEmpty();
            assertThat(kv.liveBlobFilesSize()).isZero();
            assertThat(kv.get(smallKey)).isEqualTo(smallVal);

            // Large values (>= 4KB) should be written into .blob files
            kv.put(largeKey1, largeVal1);
            kv.put(largeKey2, largeVal2);
            flush(kv.getDb());
            assertThat(listBlobFiles(dbDir)).isNotEmpty();
            assertThat(kv.liveBlobFilesSize()).isPositive();
            assertThat(kv.get(smallKey)).isEqualTo(smallVal);
            assertThat(kv.get(largeKey1)).isEqualTo(largeVal1);
            assertThat(kv.get(largeKey2)).isEqualTo(largeVal2);

            // Compact and verify values remain intact
            kv.getDb().compactRange();
            assertThat(kv.get(smallKey)).isEqualTo(smallVal);
            assertThat(kv.get(largeKey1)).isEqualTo(largeVal1);
            assertThat(kv.get(largeKey2)).isEqualTo(largeVal2);
        }

        // Reopen with BlobDB still enabled
        try (RocksDBKv reopened = buildKv(baseDir, conf, false)) {
            assertThat(reopened.get(smallKey)).isEqualTo(smallVal);
            assertThat(reopened.get(largeKey1)).isEqualTo(largeVal1);
            assertThat(reopened.get(largeKey2)).isEqualTo(largeVal2);
        }

        // Reopen read-only with default ColumnFamilyOptions (same pattern as client
        // SnapshotFilesReader)
        try (DBOptions readOnlyDbOptions = new DBOptions();
                ColumnFamilyOptions readOnlyCfOptions = new ColumnFamilyOptions();
                RocksDBHandle readOnlyHandle =
                        new RocksDBHandle(
                                dbDir.toFile(), readOnlyDbOptions, readOnlyCfOptions, true)) {
            readOnlyHandle.openDB();
            RocksDB readOnlyDb = readOnlyHandle.getDb();
            assertThat(readOnlyDb.get(smallKey)).isEqualTo(smallVal);
            assertThat(readOnlyDb.get(largeKey1)).isEqualTo(largeVal1);
            assertThat(readOnlyDb.get(largeKey2)).isEqualTo(largeVal2);
        }

        // Reopen with BlobDB disabled: existing blob-backed values stay readable and newly written
        // large values are inlined
        Configuration disabledConf = new Configuration();
        disabledConf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, false);
        byte[] postDisableKey = "post-disable-large".getBytes(StandardCharsets.UTF_8);
        byte[] postDisableVal = filledBytes(16 * 1024, (byte) 'P');
        try (RocksDBKv reopenedDisabled = buildKv(baseDir, disabledConf, false)) {
            assertThat(reopenedDisabled.get(smallKey)).isEqualTo(smallVal);
            assertThat(reopenedDisabled.get(largeKey1)).isEqualTo(largeVal1);
            assertThat(reopenedDisabled.get(largeKey2)).isEqualTo(largeVal2);
            reopenedDisabled.put(postDisableKey, postDisableVal);
            flush(reopenedDisabled.getDb());
            assertThat(reopenedDisabled.get(postDisableKey)).isEqualTo(postDisableVal);
        }
    }

    @Test
    void testBlobGarbageCollectionAndMetrics(@TempDir Path tempDir) throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, true);
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("1kb"));
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_FILE_SIZE, MemorySize.parse("64kb"));
        conf.set(
                ConfigOptions.KV_ROCKSDB_BLOB_COMPRESSION_TYPE, ConfigOptions.KvCompressionType.NO);
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_ENABLED, true);
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_AGE_CUTOFF, 1.0);
        conf.set(ConfigOptions.KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD, 0.25);

        File baseDir = tempDir.resolve("gc-tablet").toFile();
        RocksDBStatisticsRegistry statisticsRegistry = new RocksDBStatisticsRegistry();
        TableMetricGroup tableMetricGroup =
                new TableMetricGroup(
                        NOPMetricRegistry.INSTANCE,
                        TablePath.of("db", "blob_table"),
                        true,
                        TestingMetricGroups.TABLET_SERVER_METRICS);

        RocksDBResourceContainer container = new RocksDBResourceContainer(conf, baseDir, true);
        container.useSharedStatistics(statisticsRegistry.acquire(1L));
        try (RocksDBKv kv =
                new RocksDBKvBuilder(baseDir, container, container.getColumnOptions()).build()) {
            RocksDBStatistics stats =
                    new RocksDBStatistics(
                            kv.getDb(),
                            kv.getStatistics(),
                            kv.getResourceGuard(),
                            kv.getDefaultColumnFamilyHandle(),
                            kv.getBlockCache());
            tableMetricGroup
                    .addBucketMetricGroup(null, new TableBucket(1L, 0))
                    .registerRocksDBStatistics(stats);

            // Populate 10 keys across multiple flushes to produce multiple .blob files
            for (int i = 0; i < 10; i++) {
                kv.put(
                        ("k-" + i).getBytes(StandardCharsets.UTF_8),
                        filledBytes(24 * 1024, (byte) ('A' + i)));
                if (i == 4 || i == 9) {
                    flush(kv.getDb());
                }
            }

            // Read back a value to trigger blob file read counters
            byte[] readBack = kv.get("k-0".getBytes(StandardCharsets.UTF_8));
            assertThat(readBack).isEqualTo(filledBytes(24 * 1024, (byte) 'A'));

            long blobSizeBeforeGc = stats.getLiveBlobFileSize();
            assertThat(blobSizeBeforeGc).isPositive();
            assertThat(stats.getTotalBlobFileSize()).isGreaterThanOrEqualTo(blobSizeBeforeGc);
            assertThat(stats.getBlobFileBytesWritten()).isPositive();
            assertThat(stats.getBlobFileBytesRead()).isPositive();

            assertThat(
                            gaugeValue(
                                    tableMetricGroup,
                                    MetricNames.ROCKSDB_BLOB_FILE_BYTES_WRITTEN_TOTAL))
                    .isEqualTo(stats.getBlobFileBytesWritten());
            assertThat(gaugeValue(tableMetricGroup, MetricNames.ROCKSDB_BLOB_FILE_BYTES_READ_TOTAL))
                    .isEqualTo(stats.getBlobFileBytesRead());
            assertThat(gaugeValue(tableMetricGroup, MetricNames.ROCKSDB_TOTAL_BLOB_FILE_SIZE_TOTAL))
                    .isEqualTo(stats.getTotalBlobFileSize());
            assertThat(gaugeValue(tableMetricGroup, MetricNames.ROCKSDB_LIVE_BLOB_FILE_SIZE_TOTAL))
                    .isEqualTo(stats.getLiveBlobFileSize());

            // Delete 8 of the 10 keys, keep k-0 (updated) and k-9 intact, then compact to trigger
            // Blob GC
            byte[] updatedK0 = filledBytes(24 * 1024, (byte) 'Z');
            kv.put("k-0".getBytes(StandardCharsets.UTF_8), updatedK0);
            for (int i = 1; i <= 8; i++) {
                kv.delete(("k-" + i).getBytes(StandardCharsets.UTF_8));
            }
            flush(kv.getDb());
            kv.getDb().compactRange();

            assertThat(kv.get("k-0".getBytes(StandardCharsets.UTF_8))).isEqualTo(updatedK0);
            assertThat(kv.get("k-9".getBytes(StandardCharsets.UTF_8)))
                    .isEqualTo(filledBytes(24 * 1024, (byte) ('A' + 9)));
            for (int i = 1; i <= 8; i++) {
                assertThat(kv.get(("k-" + i).getBytes(StandardCharsets.UTF_8))).isNull();
            }

            // Blob GC should have reclaimed space and relocated surviving live blob(s)
            assertThat(stats.getLiveBlobFileSize()).isLessThan(blobSizeBeforeGc);
            assertThat(stats.getBlobGcNumKeysRelocated()).isPositive();
            assertThat(stats.getBlobGcBytesRelocated()).isPositive();
            assertThat(
                            gaugeValue(
                                    tableMetricGroup,
                                    MetricNames.ROCKSDB_BLOB_GC_NUM_KEYS_RELOCATED_TOTAL))
                    .isEqualTo(stats.getBlobGcNumKeysRelocated());
            assertThat(
                            gaugeValue(
                                    tableMetricGroup,
                                    MetricNames.ROCKSDB_BLOB_GC_BYTES_RELOCATED_TOTAL))
                    .isEqualTo(stats.getBlobGcBytesRelocated());
            assertThat(gaugeValue(tableMetricGroup, MetricNames.ROCKSDB_BLOB_GC_NUM_FILES_TOTAL))
                    .isEqualTo(stats.getBlobGcNumFiles());
        } finally {
            tableMetricGroup.close();
        }
    }

    @Test
    void testKvTabletAppliesTableLevelBlobOverrideOverClusterDefault(@TempDir Path tempDir)
            throws Exception {
        // Cluster disables BlobDB by default, while table explicitly enables it
        Configuration serverConf = new Configuration();
        serverConf.set(ConfigOptions.KV_ROCKSDB_BLOB_ENABLED, false);

        Configuration tableProps = new Configuration();
        tableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_ENABLED, true);
        tableProps.set(ConfigOptions.TABLE_KV_ROCKSDB_BLOB_MIN_SIZE, MemorySize.parse("1kb"));
        tableProps.set(
                ConfigOptions.TABLE_KV_ROCKSDB_BLOB_COMPRESSION_TYPE,
                ConfigOptions.KvCompressionType.LZ4);
        TableConfig tableConfig = new TableConfig(tableProps);

        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        RowType rowType = schema.getRowType();
        TestingSchemaGetter schemaGetter = new TestingSchemaGetter(1, schema);
        PhysicalTablePath tablePath = PhysicalTablePath.of(TablePath.of("db", "blob_override_pk"));
        TableBucket tableBucket = new TableBucket(100L, 0);

        File logRootDir = tempDir.resolve("log").toFile();
        File logTabletDir =
                LogTestUtils.makeRandomLogTabletDir(
                        logRootDir,
                        tablePath.getDatabaseName(),
                        tableBucket.getTableId(),
                        tablePath.getTableName());
        File kvDir = tempDir.resolve("kv").toFile();
        FlussScheduler scheduler = new FlussScheduler(1);
        scheduler.startup();
        BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        LogTablet logTablet =
                LogTablet.create(
                        logRootDir,
                        tablePath,
                        logTabletDir,
                        serverConf,
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);
        KvTablet kvTablet = null;
        try {
            kvTablet =
                    KvTablet.create(
                            tablePath,
                            logTablet.getTableBucket(),
                            logTablet,
                            kvDir,
                            serverConf,
                            TestingMetricGroups.TABLET_SERVER_METRICS,
                            allocator,
                            new TestingMemorySegmentPool(1024 * 1024),
                            KvFormat.COMPACTED,
                            RowMerger.create(tableConfig, KvFormat.COMPACTED, schemaGetter),
                            DEFAULT_COMPRESSION,
                            schemaGetter,
                            ChangelogImage.FULL,
                            KvManager.getDefaultRateLimiter(),
                            new AutoIncrementManager(
                                    schemaGetter,
                                    tablePath.getTablePath(),
                                    tableConfig,
                                    new TestingSequenceGeneratorFactory()),
                            SystemClock.getInstance(),
                            tableConfig);
            KvRecordTestUtils.KvRecordBatchFactory batchFactory =
                    KvRecordTestUtils.KvRecordBatchFactory.of((short) 1);
            KvRecordTestUtils.KvRecordFactory recordFactory =
                    KvRecordTestUtils.KvRecordFactory.of(rowType);

            String largePayload = repeatChar('x', 16 * 1024);
            byte[] encodedKey = new byte[] {0, 0, 0, 1};
            KvRecordBatch batch =
                    batchFactory.ofRecords(
                            Collections.singletonList(
                                    recordFactory.ofRecord(
                                            encodedKey,
                                            new Object[] {
                                                1, BinaryString.fromString(largePayload)
                                            })));
            kvTablet.putAsLeader(batch, null);
            KvTabletTestUtils.flushAndWait(kvTablet, logTablet.localLogEndOffset());
            flush(kvTablet.getRocksDBKv().getDb());

            Path dbDir = RocksDBKvBuilder.getInstanceRocksDBPath(kvDir).toPath();
            assertThat(listBlobFiles(dbDir)).isNotEmpty();
            assertThat(kvTablet.liveBlobFilesSize()).isPositive();

            List<ByteArraySlice> result = kvTablet.multiGet(Collections.singletonList(encodedKey));
            assertThat(result).hasSize(1);
            assertThat(result.get(0)).isNotNull();
            assertThat(result.get(0).length()).isGreaterThan(16 * 1024);
        } finally {
            if (kvTablet != null) {
                kvTablet.close();
            }
            logTablet.close();
            allocator.close();
            scheduler.shutdown();
        }
    }

    private static RocksDBKv buildKv(File baseDir, Configuration conf, boolean enableStatistics)
            throws Exception {
        RocksDBResourceContainer container =
                new RocksDBResourceContainer(conf, baseDir, enableStatistics);
        return new RocksDBKvBuilder(baseDir, container, container.getColumnOptions()).build();
    }

    private static void flush(RocksDB db) throws Exception {
        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.flush(flushOptions);
        }
    }

    private static List<Path> listBlobFiles(Path dbDir) throws Exception {
        try (Stream<Path> stream = Files.list(dbDir)) {
            return stream.filter(p -> p.getFileName().toString().endsWith(".blob"))
                    .collect(Collectors.toList());
        }
    }

    private static byte[] filledBytes(int length, byte fill) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, fill);
        return bytes;
    }

    private static String repeatChar(char c, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, c);
        return new String(chars);
    }

    private static long gaugeValue(TableMetricGroup group, String name) {
        return ((Number) ((Gauge<?>) group.getMetrics().get(name)).getValue()).longValue();
    }
}
