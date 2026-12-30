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
import org.apache.fluss.metrics.CharacterFilter;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.DescriptiveStatisticsHistogram;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MeterView;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.SimpleCounter;
import org.apache.fluss.metrics.ThreadSafeSimpleCounter;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The metric group for tablet server. */
public class TabletServerMetricGroup extends AbstractMetricGroup {

    private static final String NAME = "tabletserver";
    private static final int WINDOW_SIZE = 1024;

    private final Map<TablePath, TableMetricGroup> metricGroupByTable = new ConcurrentHashMap<>();
    private final Map<Long, TableMetricGroup> metricGroupByIndexTable = new ConcurrentHashMap<>();

    protected final String clusterId;
    protected final String rack;
    protected final String hostname;
    protected final int serverId;

    // ---- metrics ----
    private final Counter replicationBytesIn;
    private final Counter replicationBytesOut;
    private final Counter delayedWriteExpireCount;
    private final Counter delayedFetchFromFollowerExpireCount;
    private final Counter delayedFetchFromClientExpireCount;

    // aggregated metrics
    private final Counter messagesIn;
    private final Counter bytesIn;
    private final Counter bytesOut;

    // aggregated log metrics
    private final Counter logFlushCount;
    private final Histogram logFlushLatencyHistogram;

    // aggregated kv metrics
    private final Counter kvFlushCount;
    private final Histogram kvFlushLatencyHistogram;
    private final Counter kvTruncateAsDuplicatedCount;
    private final Counter kvTruncateAsErrorCount;

    // aggregated replica metrics
    private final Counter isrShrinks;
    private final Counter isrExpands;
    private final Counter failedIsrUpdates;
    private final Counter indexReplicationRetries;
    private final ConsumerGroupMetricGroup consumerGroups;

    /** Suppliers for shared block cache usage, set by KvManager when shared cache is enabled. */
    private volatile LongSupplier sharedBlockCacheUsageSupplier = () -> 0L;

    private volatile LongSupplier sharedBlockCachePinnedUsageSupplier = () -> 0L;

    private volatile LongSupplier sharedBlockCacheCapacity = () -> 0L;

    private volatile LongSupplier sharedCacheMemoryUsageSupplier =
            () -> sharedBlockCacheUsageSupplier.getAsLong();

    /** Supplier for shared write buffer usage, set by KvManager. */
    private volatile LongSupplier sharedWriteBufferUsageSupplier = () -> 0L;

    private volatile LongSupplier sharedWriteBufferCapacity = () -> 0L;

    private volatile boolean managedRocksDBMemory;

    public TabletServerMetricGroup(
            MetricRegistry registry, String clusterId, String rack, String hostname, int serverId) {
        super(registry, new String[] {clusterId, hostname, NAME}, null);
        this.clusterId = clusterId;
        this.rack = rack;
        this.hostname = hostname;
        this.serverId = serverId;
        consumerGroups = new ConsumerGroupMetricGroup(addGroup("consumerGroups"));

        replicationBytesIn = new ThreadSafeSimpleCounter();
        meter(MetricNames.REPLICATION_IN_RATE, new MeterView(replicationBytesIn));
        replicationBytesOut = new ThreadSafeSimpleCounter();
        meter(MetricNames.REPLICATION_OUT_RATE, new MeterView(replicationBytesOut));

        delayedWriteExpireCount = new ThreadSafeSimpleCounter();
        meter(MetricNames.DELAYED_WRITE_EXPIRES_RATE, new MeterView(delayedWriteExpireCount));
        delayedFetchFromFollowerExpireCount = new ThreadSafeSimpleCounter();
        meter(
                MetricNames.DELAYED_FETCH_FROM_FOLLOWER_EXPIRES_RATE,
                new MeterView(delayedFetchFromFollowerExpireCount));
        delayedFetchFromClientExpireCount = new ThreadSafeSimpleCounter();
        meter(
                MetricNames.DELAYED_FETCH_FROM_CLIENT_EXPIRES_RATE,
                new MeterView(delayedFetchFromClientExpireCount));

        messagesIn = new ThreadSafeSimpleCounter();
        meter(MetricNames.MESSAGES_IN_RATE, new MeterView(messagesIn));
        bytesIn = new ThreadSafeSimpleCounter();
        meter(MetricNames.BYTES_IN_RATE, new MeterView(bytesIn));
        bytesOut = new ThreadSafeSimpleCounter();
        meter(MetricNames.BYTES_OUT_RATE, new MeterView(bytesOut));

        // about flush
        logFlushCount = new SimpleCounter();
        meter(MetricNames.LOG_FLUSH_RATE, new MeterView(logFlushCount));
        logFlushLatencyHistogram =
                new DescriptiveStatisticsHistogram(
                        WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE);
        histogram(MetricNames.LOG_FLUSH_LATENCY_MS, logFlushLatencyHistogram);

        // about pre-write buffer.
        kvFlushCount = new SimpleCounter();
        meter(MetricNames.KV_FLUSH_RATE, new MeterView(kvFlushCount));
        kvFlushLatencyHistogram =
                new DescriptiveStatisticsHistogram(
                        WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE);
        histogram(MetricNames.KV_FLUSH_LATENCY_MS, kvFlushLatencyHistogram);
        kvTruncateAsDuplicatedCount = new SimpleCounter();
        meter(
                MetricNames.KV_PRE_WRITE_BUFFER_TRUNCATE_AS_DUPLICATED_RATE,
                new MeterView(kvTruncateAsDuplicatedCount));
        kvTruncateAsErrorCount = new SimpleCounter();
        meter(
                MetricNames.KV_PRE_WRITE_BUFFER_TRUNCATE_AS_ERROR_RATE,
                new MeterView(kvTruncateAsErrorCount));

        // replica metrics
        isrExpands = new SimpleCounter();
        meter(MetricNames.ISR_EXPANDS_RATE, new MeterView(isrExpands));
        isrShrinks = new SimpleCounter();
        meter(MetricNames.ISR_SHRINKS_RATE, new MeterView(isrShrinks));
        failedIsrUpdates = new SimpleCounter();
        indexReplicationRetries =
                counter(MetricNames.INDEX_REPLICATION_RETRIES_TOTAL, new ThreadSafeSimpleCounter());
        meter(MetricNames.FAILED_ISR_UPDATES_RATE, new MeterView(failedIsrUpdates));

        // Register server-level RocksDB aggregated metrics
        registerServerRocksDBMetrics();
    }

    /**
     * Register server-level RocksDB aggregated metrics. These metrics aggregate memory usage from
     * all tables.
     */
    private void registerServerRocksDBMetrics() {
        gauge(MetricNames.ROCKSDB_MEMORY_USAGE_TOTAL, this::getRocksDBMemoryUsageTotal);
        gauge(
                MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_USAGE,
                () -> sharedBlockCacheUsageSupplier.getAsLong());
        gauge(
                MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_CAPACITY,
                () -> sharedBlockCacheCapacity.getAsLong());
        gauge(
                MetricNames.ROCKSDB_SHARED_BLOCK_CACHE_PINNED_USAGE,
                () -> sharedBlockCachePinnedUsageSupplier.getAsLong());
        gauge(
                MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_USAGE,
                () -> sharedWriteBufferUsageSupplier.getAsLong());
        gauge(
                MetricNames.ROCKSDB_SHARED_WRITE_BUFFER_CAPACITY,
                () -> sharedWriteBufferCapacity.getAsLong());
    }

    private long getRocksDBMemoryUsageTotal() {
        boolean managed = managedRocksDBMemory;
        // Count the shared cache once. In managed mode it already includes table readers.
        return Stream.concat(
                                metricGroupByTable.values().stream(),
                                metricGroupByIndexTable.values().stream())
                        .flatMap(TableMetricGroup::allRocksDBStatistics)
                        .mapToLong(
                                stats ->
                                        managed
                                                ? stats.getMemTableMemoryUsage()
                                                : stats.getTotalMemoryUsage())
                        .sum()
                + sharedCacheMemoryUsageSupplier.getAsLong();
    }

    /**
     * Sets the shared block cache metrics. Called by KvManager when shared block cache is enabled.
     *
     * @param usageSupplier supplier for current cache usage
     * @param pinnedUsageSupplier supplier for current pinned cache usage
     * @param capacity configured cache capacity in bytes
     */
    public void setSharedBlockCacheMetrics(
            LongSupplier usageSupplier, LongSupplier pinnedUsageSupplier, long capacity) {
        LongSupplier checkedUsageSupplier =
                checkNotNull(usageSupplier, "usageSupplier must not be null");
        LongSupplier checkedPinnedUsageSupplier =
                checkNotNull(pinnedUsageSupplier, "pinnedUsageSupplier must not be null");
        this.sharedBlockCacheUsageSupplier = checkedUsageSupplier;
        this.sharedBlockCachePinnedUsageSupplier = checkedPinnedUsageSupplier;
        this.sharedBlockCacheCapacity = () -> capacity;
    }

    /**
     * Sets the shared write buffer metrics.
     *
     * <p>The usage is RocksDB's approximate logical charge for memtable allocations. It is not a
     * process RSS measurement or a hard memory bound.
     *
     * @param usageSupplier supplier for current shared write buffer usage
     * @param capacity configured soft capacity in bytes, or 0 when disabled
     */
    public void setSharedWriteBufferMetrics(LongSupplier usageSupplier, long capacity) {
        this.sharedWriteBufferUsageSupplier =
                checkNotNull(usageSupplier, "usageSupplier must not be null");
        this.sharedWriteBufferCapacity = () -> capacity;
    }

    /**
     * Sets live shared metrics. Cache usage includes the write buffer reservation. The cache
     * contribution to the total memory estimate excludes the reservation.
     */
    public void setManagedRocksDBMemoryMetrics(
            LongSupplier cacheUsage,
            LongSupplier pinnedUsage,
            LongSupplier cacheCapacity,
            LongSupplier writeUsage,
            LongSupplier writeCapacity,
            LongSupplier cacheMemoryUsage) {
        this.managedRocksDBMemory = true;
        this.sharedBlockCacheUsageSupplier = checkNotNull(cacheUsage);
        this.sharedBlockCachePinnedUsageSupplier = checkNotNull(pinnedUsage);
        this.sharedBlockCacheCapacity = checkNotNull(cacheCapacity);
        this.sharedWriteBufferUsageSupplier = checkNotNull(writeUsage);
        this.sharedWriteBufferCapacity = checkNotNull(writeCapacity);
        this.sharedCacheMemoryUsageSupplier = checkNotNull(cacheMemoryUsage);
    }

    /**
     * Registers gauges for the server-wide WAL memory pool used by primary key tables. Called once
     * by KvManager when creating the server buffer pool.
     *
     * @param usageSupplier supplier for the bytes currently allocated from the pool
     * @param capacity the total pool capacity in bytes
     */
    public void registerKvWalMemoryPoolMetrics(LongSupplier usageSupplier, long capacity) {
        gauge(MetricNames.KV_WAL_MEMORY_POOL_USAGE, usageSupplier::getAsLong);
        gauge(MetricNames.KV_WAL_MEMORY_POOL_CAPACITY, () -> capacity);
    }

    @Override
    protected final void putVariables(Map<String, String> variables) {
        variables.put("cluster_id", clusterId);
        if (rack != null) {
            variables.put("rack", rack);
        } else {
            // The value of an empty string indicates no rack
            variables.put("rack", "");
        }
        variables.put("host", hostname);
        variables.put("server_id", String.valueOf(serverId));
    }

    @Override
    protected String getGroupName(CharacterFilter filter) {
        return NAME;
    }

    /** Returns the metrics of the local consumer group coordinator. */
    public ConsumerGroupMetricGroup consumerGroups() {
        return consumerGroups;
    }

    public Counter replicationBytesIn() {
        return replicationBytesIn;
    }

    public Counter replicationBytesOut() {
        return replicationBytesOut;
    }

    public Counter delayedWriteExpireCount() {
        return delayedWriteExpireCount;
    }

    public Counter delayedFetchFromFollowerExpireCount() {
        return delayedFetchFromFollowerExpireCount;
    }

    public Counter delayedFetchFromClientExpireCount() {
        return delayedFetchFromClientExpireCount;
    }

    public Counter messageIn() {
        return messagesIn;
    }

    public Counter bytesIn() {
        return bytesIn;
    }

    public Counter bytesOut() {
        return bytesOut;
    }

    public Counter logFlushCount() {
        return logFlushCount;
    }

    public Histogram logFlushLatencyHistogram() {
        return logFlushLatencyHistogram;
    }

    public Counter kvFlushCount() {
        return kvFlushCount;
    }

    public Histogram kvFlushLatencyHistogram() {
        return kvFlushLatencyHistogram;
    }

    public Counter kvTruncateAsDuplicatedCount() {
        return kvTruncateAsDuplicatedCount;
    }

    public Counter kvTruncateAsErrorCount() {
        return kvTruncateAsErrorCount;
    }

    public Counter isrShrinks() {
        return isrShrinks;
    }

    public Counter isrExpands() {
        return isrExpands;
    }

    public Counter failedIsrUpdates() {
        return failedIsrUpdates;
    }

    /** Returns the node-wide index retry counter. */
    public Counter indexReplicationRetries() {
        return indexReplicationRetries;
    }

    /** Registers gauges backed by live node and replica state. */
    public void registerIndexReplicationGauges(
            DoubleSupplier bufferUsageRatio, LongSupplier maxSyncLagOffsets) {
        gauge(MetricNames.INDEX_REPLICATION_BUFFER_USAGE_RATIO, bufferUsageRatio::getAsDouble);
        gauge(MetricNames.INDEX_REPLICATION_MAX_SYNC_LAG_OFFSETS, maxSyncLagOffsets::getAsLong);
    }

    // ------------------------------------------------------------------------
    //  table buckets groups
    // ------------------------------------------------------------------------
    public BucketMetricGroup addTableBucketMetricGroup(
            PhysicalTablePath physicalTablePath, TableBucket bucket, boolean isKvTable) {
        TablePath tablePath = physicalTablePath.getTablePath();
        TableMetricGroup tableMetricGroup =
                metricGroupByTable.computeIfAbsent(
                        tablePath,
                        table -> new TableMetricGroup(registry, tablePath, isKvTable, this));
        return tableMetricGroup.addBucketMetricGroup(physicalTablePath.getPartitionName(), bucket);
    }

    /** Index tables share their owner's path but not its metric registry or bucket groups. */
    public BucketMetricGroup addIndexBucketMetricGroup(
            TablePath ownerTablePath, TableBucket bucket, boolean isKvTable) {
        return metricGroupByIndexTable
                .computeIfAbsent(
                        bucket.getTableId(),
                        id ->
                                new TableMetricGroup(
                                        NOPMetricRegistry.INSTANCE,
                                        ownerTablePath,
                                        isKvTable,
                                        this))
                .addBucketMetricGroup(null, bucket);
    }

    /** Releases the physical index group after its last bucket stops. */
    public void removeIndexBucketMetricGroup(TableBucket bucket) {
        removeBucketMetricGroup(metricGroupByIndexTable, bucket.getTableId(), bucket);
    }

    public void removeTableBucketMetricGroup(TablePath tablePath, TableBucket bucket) {
        removeBucketMetricGroup(metricGroupByTable, tablePath, bucket);
    }

    private static <K> void removeBucketMetricGroup(
            Map<K, TableMetricGroup> groups, K key, TableBucket bucket) {
        TableMetricGroup tableMetricGroup = groups.get(key);
        if (tableMetricGroup != null) {
            tableMetricGroup.removeBucketMetricGroup(bucket);
            if (tableMetricGroup.bucketGroupsCount() == 0) {
                tableMetricGroup.close();
                groups.remove(key);
            }
        }
    }
}
