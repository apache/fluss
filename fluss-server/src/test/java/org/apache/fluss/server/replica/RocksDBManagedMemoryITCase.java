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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.cluster.AlterConfig;
import org.apache.fluss.config.cluster.AlterConfigOpType;
import org.apache.fluss.exception.ConfigException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;

import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.TickerType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createTable;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.dropTable;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newAlterTableRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RocksDBManagedMemoryITCase {

    private static final String CONTRIBUTION =
            "table.kv.rocksdb.managed-memory.max-budget-per-replica";
    private static final long MIB = 1024L * 1024;
    private static final int KEYS_PER_READ = 320;

    @RegisterExtension
    public static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setClusterConf(clusterConfig())
                    .build();

    @Test
    void testTableContributionResizesLiveCacheAndWriteBuffer() throws Exception {
        TablePath path = new TestTableNames().tablePath("memory", "managed");
        long tableId =
                createTable(
                        CLUSTER,
                        path,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA_PK)
                                .distributedBy(1)
                                .property(CONTRIBUTION, "8mb")
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                                .build());
        TableBucket bucket = new TableBucket(tableId, 0);
        Replica replica = CLUSTER.waitAndGetLeaderReplica(bucket);
        RocksDBKv kv = replica.getKvTablet().getRocksDBKv();
        Statistics stats = kv.getStatistics();
        TabletServerMetricGroup metrics =
                CLUSTER.getTabletServerById(CLUSTER.waitAndGetLeader(bucket))
                        .getReplicaManager()
                        .getServerMetricGroup();
        awaitCapacity(metrics, 8);

        // Two disjoint SST working sets, each larger than the initial cache capacity.
        byte[] payload = new byte[32 * 1024];
        new Random(5318).nextBytes(payload);
        kv.put(key(0), payload);
        for (int i = 1; i < 2 * KEYS_PER_READ; i++) {
            kv.put(key(i), payload);
        }
        try (FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
            kv.getDb().flush(flush);
        }
        readKeys(kv, payload, 0);
        Map<String, String> cacheStats =
                kv.getDb().getMapProperty("rocksdb.block-cache-entry-stats");
        assertThat(Long.parseLong(cacheStats.get("bytes.block-based-table-reader"))).isPositive();
        assertThat(Long.parseLong(cacheStats.get("bytes.file-metadata"))).isPositive();
        assertThat(Long.parseLong(cacheStats.get("bytes.filter-meta-block"))).isPositive();
        long initialBound = 8 * MIB + 256 * 1024;
        assertThat(cacheCharge(metrics)).isPositive().isLessThanOrEqualTo(initialBound);

        alterContribution(
                path, Collections.singletonMap(CONTRIBUTION, "32mb"), Collections.emptyList());
        awaitCapacity(metrics, 32);
        readKeys(kv, payload, 0);
        long expandedUsage = cacheCharge(metrics);
        assertThat(expandedUsage).isGreaterThan(initialBound);

        // Cross the old 4 MiB WBM threshold while staying below the new 16 MiB threshold.
        byte[] writePayload = new byte[128 * 1024];
        for (int i = 0; i < 48; i++) {
            kv.put(key(1000 + i), writePayload);
        }
        assertThat(kv.getDb().getLongProperty("rocksdb.cur-size-active-mem-table"))
                .as("Active memtable after writing with the expanded WBM threshold")
                .isBetween(5 * MIB, 12 * MIB);
        kv.getDb().pauseBackgroundWork();
        try {
            long shared = value(metrics, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_USAGE);
            long reserved = value(metrics, MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_USAGE);
            long memtable = replica.getKvTablet().getRocksDBStatistics().getMemTableMemoryUsage();
            assertThat(shared - reserved).isPositive();
            assertThat(reserved).isPositive();
            assertThat(replica.getKvTablet().getRocksDBStatistics().getTableReadersMemoryUsage())
                    .isPositive();
            assertThat(replica.getKvTablet().getRocksDBStatistics().getBlockCacheMemoryUsage())
                    .isZero();
            assertThat(value(metrics, MetricNames.ROCKSDB_MEMORY_USAGE_TOTAL))
                    .isEqualTo(memtable + shared - reserved);
        } finally {
            kv.getDb().continueBackgroundWork();
        }

        ConfigOption<MemorySize> maxSize = ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE;
        ConfigOption<MemorySize> defaultBudget =
                ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA;
        ConfigOption<Double> ratio =
                ConfigOptions.KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO;
        long flushedBefore = stats.getTickerCount(TickerType.FLUSH_WRITE_BYTES);
        ConfigOption<MemorySize> limiter = ConfigOptions.KV_SHARED_RATE_LIMITER_BYTES_PER_SEC;
        alterServer(set(defaultBudget, "12mb"), set(ratio, "0.125"), set(limiter, "17mb"));
        Map<String, String> before =
                CLUSTER.getCoordinatorServer().getZooKeeperClient().fetchEntityConfig();
        assertThat(before)
                .containsEntry(defaultBudget.key(), "12mb")
                .containsEntry(limiter.key(), "17mb");
        assertThatThrownBy(
                        () ->
                                alterServer(
                                        set(defaultBudget, "13mb"),
                                        set(limiter, "18mb"),
                                        set(ratio, "NaN")))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining(ratio.key());
        assertThat(CLUSTER.getCoordinatorServer().getZooKeeperClient().fetchEntityConfig())
                .isEqualTo(before);
        awaitCapacity(metrics, 32, 4 * MIB);
        // Only W changes because the table still overrides the server budget.
        // The next write checks the reduced native threshold.
        kv.put(key(2000), new byte[] {1});
        waitUntil(
                () -> stats.getTickerCount(TickerType.FLUSH_WRITE_BYTES) > flushedBefore,
                Duration.ofSeconds(30),
                "The reduced WBM threshold must trigger a flush on the original DB.");

        alterContribution(path, Collections.emptyMap(), Collections.singletonList(CONTRIBUTION));
        awaitCapacity(metrics, 12, 12 * MIB / 8);
        alterServer(set(maxSize, "8mb"));
        awaitCapacity(metrics, 8, MIB);
        readKeys(kv, payload, KEYS_PER_READ);
        assertThat(cacheCharge(metrics)).isLessThan(expandedUsage);
        alterServer(set(maxSize, "128mb"), set(defaultBudget, "80mb"));
        awaitCapacity(metrics, 64, 8 * MIB);
        assertThatThrownBy(() -> alterServer(set(maxSize, "0b")))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining(maxSize.key());
        alterServer(reset(maxSize), reset(defaultBudget), reset(ratio), reset(limiter));
        awaitCapacity(metrics, 9);
        assertThat(CLUSTER.waitAndGetLeaderReplica(bucket).getKvTablet().getRocksDBKv())
                .isSameAs(kv);
        dropTable(CLUSTER, path);
        awaitCapacity(metrics, 0);
    }

    private static void readKeys(RocksDBKv kv, byte[] payload, int start) throws Exception {
        for (int i = start; i < start + KEYS_PER_READ; i++) {
            assertThat(kv.get(key(i))).isEqualTo(payload);
        }
    }

    private static byte[] key(int value) {
        return new byte[] {(byte) (value >>> 8), (byte) value};
    }

    private static void alterContribution(
            TablePath path, Map<String, String> values, List<String> resets) throws Exception {
        CLUSTER.newCoordinatorClient()
                .alterTable(
                        newAlterTableRequest(path, values, resets, Collections.emptyList(), false))
                .get();
    }

    private static void alterServer(AlterConfig... changes) throws Exception {
        CLUSTER.getCoordinatorServer()
                .getDynamicConfigManager()
                .alterConfigs(Arrays.asList(changes));
    }

    private static AlterConfig set(ConfigOption<?> option, String value) {
        return new AlterConfig(option.key(), value, AlterConfigOpType.SET);
    }

    private static AlterConfig reset(ConfigOption<?> option) {
        return new AlterConfig(option.key(), null, AlterConfigOpType.DELETE);
    }

    private static long cacheCharge(TabletServerMetricGroup metrics) {
        return value(metrics, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_USAGE)
                - value(metrics, MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_USAGE);
    }

    private static void awaitCapacity(TabletServerMetricGroup metrics, long mebiBytes)
            throws Exception {
        awaitCapacity(metrics, mebiBytes, mebiBytes * MIB / 2);
    }

    private static void awaitCapacity(
            TabletServerMetricGroup metrics, long mebiBytes, long expectedWriteBytes)
            throws Exception {
        long expected = mebiBytes * MIB;
        waitUntil(
                () ->
                        value(metrics, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_CAPACITY) == expected
                                && value(metrics, MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_CAPACITY)
                                        == expectedWriteBytes,
                Duration.ofSeconds(30),
                "The shared cache capacity and WBM threshold must follow table contributions.");
    }

    private static long value(TabletServerMetricGroup metrics, String name) {
        return ((Number) ((Gauge<?>) metrics.getMetrics().get(name)).getValue()).longValue();
    }

    private static Configuration clusterConfig() {
        Configuration config = new Configuration();
        config.setString("kv.rocksdb.managed-memory.max-size", "64mb");
        config.setString("kv.rocksdb.managed-memory.max-budget-per-replica", "9mb");
        config.setString("kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio", "0.5");
        return config.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.ofMebiBytes(64))
                .set(ConfigOptions.KV_METADATA_BLOCK_SIZE, MemorySize.parse("256b"))
                .set(ConfigOptions.KV_CACHE_INDEX_AND_FILTER_BLOCKS, false)
                .set(ConfigOptions.KV_SHARED_BLOCK_CACHE_SIZE, MemorySize.ofMebiBytes(16))
                .set(ConfigOptions.KV_SHARED_WRITE_BUFFER_SIZE, MemorySize.ofMebiBytes(12))
                .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofDays(1));
    }
}
