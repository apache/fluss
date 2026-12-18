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

package org.apache.fluss.server.metrics.group;

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.server.kv.rocksdb.RocksDBStatistics;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TabletServerMetricGroup}. */
class TabletServerMetricGroupTest {

    @Test
    void testIndexMetricsSharedUntilLastBucketStops() {
        TabletServerMetricGroup metrics =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
        TablePath path = TablePath.of("database", "table");
        TableBucket first = new TableBucket(2L, 0);
        TableBucket second = new TableBucket(2L, 1);
        TableMetricGroup group =
                metrics.addIndexBucketMetricGroup(path, first, true).getTableMetricGroup();
        assertThat(metrics.addIndexBucketMetricGroup(path, second, true).getTableMetricGroup())
                .isSameAs(group);
        assertThat(
                        metrics.addIndexBucketMetricGroup(path, new TableBucket(3L, 0), true)
                                .getTableMetricGroup())
                .isNotSameAs(group);
        metrics.removeIndexBucketMetricGroup(first);
        assertThat(group.bucketGroupsCount()).isEqualTo(1);
        metrics.removeIndexBucketMetricGroup(second);
        assertThat(metrics.addIndexBucketMetricGroup(path, first, true).getTableMetricGroup())
                .isNotSameAs(group);
        metrics.close();
    }

    @Test
    void testTotalMemoryCountsSharedCacheOnceAcrossRocksDBInstances() {
        TabletServerMetricGroup metricGroup =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
        TablePath tablePath = TablePath.of("database", "table");

        metricGroup
                .addTableBucketMetricGroup(
                        PhysicalTablePath.of(tablePath), new TableBucket(1L, 0), true)
                .registerRocksDBStatistics(statistics(10L));
        metricGroup
                .addTableBucketMetricGroup(
                        PhysicalTablePath.of(tablePath), new TableBucket(1L, 1), true)
                .registerRocksDBStatistics(statistics(20L));
        metricGroup.setSharedBlockCacheMetrics(() -> 100L, () -> 5L, 256L);

        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_MEMORY_USAGE_TOTAL)).isEqualTo(130L);
        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_USAGE))
                .isEqualTo(100L);
        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_PINNED_USAGE))
                .isEqualTo(5L);
        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_CAPACITY))
                .isEqualTo(256L);
    }

    @Test
    void testSharedWriteBufferMetrics() {
        TabletServerMetricGroup metricGroup =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
        metricGroup.setSharedWriteBufferMetrics(() -> 40L, 128L);

        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_USAGE))
                .isEqualTo(40L);
        assertThat(gaugeValue(metricGroup, MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_CAPACITY))
                .isEqualTo(128L);
    }

    @Test
    void testWalMemoryPoolMetrics() {
        TabletServerMetricGroup metricGroup =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
        metricGroup.registerKvWalMemoryPoolMetrics(() -> 100L, 256L);

        assertThat(gaugeValue(metricGroup, MetricNames.KV_WAL_MEMORY_POOL_USAGE)).isEqualTo(100L);
        assertThat(gaugeValue(metricGroup, MetricNames.KV_WAL_MEMORY_POOL_CAPACITY))
                .isEqualTo(256L);
    }

    @Test
    void testTotalMemoryIncludesIndexUntilBucketStops() {
        TabletServerMetricGroup metrics =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
        TablePath path = TablePath.of("database", "table");
        TableBucket index = new TableBucket(2L, 0);
        metrics.setSharedBlockCacheMetrics(() -> 100L, () -> 5L, 256L);
        metrics.addTableBucketMetricGroup(PhysicalTablePath.of(path), new TableBucket(1L, 0), true)
                .registerRocksDBStatistics(statistics(10L));
        metrics.addIndexBucketMetricGroup(path, index, true)
                .registerRocksDBStatistics(statistics(20L));
        assertThat(gaugeValue(metrics, MetricNames.ROCKSDB_MEMORY_USAGE_TOTAL)).isEqualTo(130L);
        metrics.removeIndexBucketMetricGroup(index);
        assertThat(gaugeValue(metrics, MetricNames.ROCKSDB_MEMORY_USAGE_TOTAL)).isEqualTo(110L);
        metrics.close();
    }

    private static RocksDBStatistics statistics(long usage) {
        return new RocksDBStatistics(null, null, null, null, null) {
            @Override
            public long getTotalMemoryUsage() {
                return usage;
            }
        };
    }

    private static Object gaugeValue(TabletServerMetricGroup metricGroup, String metricName) {
        return ((Gauge<?>) metricGroup.getMetrics().get(metricName)).getValue();
    }
}
