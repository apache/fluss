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

package org.apache.fluss.metrics;

/** Collection of metric names. */
public class MetricNames {

    /** Encoded bytes in fully acknowledged windows per second. */
    public static final String INDEX_REPLICATION_COMPLETED_BYTES_RATE = "completedBytesPerSecond";
    /** Fraction of the shared page budget currently reserved. */
    public static final String INDEX_REPLICATION_BUFFER_USAGE_RATIO =
            "indexReplicationBufferUsageRatio";
    /** PutIndex latency including unsuccessful requests. */
    public static final String INDEX_REPLICATION_REQUEST_LATENCY_MS = "requestLatencyMs";
    /** Node-wide replication retry events. */
    public static final String INDEX_REPLICATION_RETRIES_TOTAL = "indexReplicationRetriesTotal";
    /** Largest local source lag for an index. */
    public static final String INDEX_REPLICATION_MAX_LAG_OFFSETS = "maxLagOffsets";
    /** Largest local gap between HW and the synchronous index watermark. */
    public static final String INDEX_REPLICATION_MAX_SYNC_LAG_OFFSETS =
            "indexReplicationMaxSyncLagOffsets";
    /** Longest time without progress among lagging local sources. */
    public static final String INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS = "maxNoProgressTimeMs";

    // --------------------------------------------------------------------------------------------
    // metrics for requests
    // --------------------------------------------------------------------------------------------
    public static final String REQUEST_QUEUE_SIZE = "requestQueueSize";
    public static final String REQUESTS_RATE = "requestsPerSecond";
    public static final String ERRORS_RATE = "errorsPerSecond";
    public static final String REQUEST_BYTES = "requestBytes";
    public static final String REQUEST_QUEUE_TIME_MS = "requestQueueTimeMs";
    public static final String REQUEST_PROCESS_TIME_MS = "requestProcessTimeMs";
    public static final String REQUEST_SYNC_PROCESS_TIME_US = "requestSyncProcessTimeUs";
    public static final String REQUEST_SYNC_PROCESS_TIME_US_SUM = "requestSyncProcessTimeUsSum";
    public static final String RESPONSE_SEND_TIME_MS = "responseSendTimeMs";
    public static final String REQUEST_TOTAL_TIME_MS = "totalTimeMs";

    // --------------------------------------------------------------------------------------------
    // metrics for coordinator server
    // --------------------------------------------------------------------------------------------
    public static final String ACTIVE_COORDINATOR_COUNT = "activeCoordinatorCount";
    public static final String ALIVE_COORDINATOR_COUNT = "aliveCoordinatorCount";
    public static final String ACTIVE_TABLET_SERVER_COUNT = "activeTabletServerCount";
    public static final String OFFLINE_BUCKET_COUNT = "offlineBucketCount";
    public static final String TABLE_COUNT = "tableCount";
    public static final String LAKE_TABLE_COUNT = "lakeTableCount";
    public static final String BUCKET_COUNT = "bucketCount";
    public static final String PARTITION_COUNT = "partitionCount";
    public static final String KV_LEADER_REPLICA_COUNT = "kvLeaderReplicaCount";
    public static final String KV_LEADER_REPLICA_CAPACITY = "kvLeaderReplicaCapacity";
    public static final String REPLICAS_TO_DELETE_COUNT = "replicasToDeleteCount";
    public static final String PENDING_LEADER_ACTIVATION_COUNT = "pendingLeaderActivationCount";
    // for coordinator sender (per-tablet-server control request sender threads)
    public static final String SENDER_QUEUE_SIZE = "senderQueueSize";
    public static final String SENDER_QUEUE_TIME_MS = "senderQueueTimeMs";
    public static final String SENDER_RETRY_COUNT = "senderRetryCount";
    public static final String SENDER_STALE_DROP_COUNT = "senderStaleDropCount";
    public static final String SENDER_ALIVE = "senderAlive";

    // for coordinator event processor
    public static final String EVENT_QUEUE_SIZE = "eventQueueSize";
    public static final String EVENT_QUEUE_TIME_MS = "eventQueueTimeMs";
    public static final String EVENT_PROCESSING_TIME_MS = "eventProcessingTimeMs";

    // for kv tablet which reported by coordinator
    public static final String KV_NUM_SNAPSHOTS = "numKvSnapshots";
    public static final String KV_ALL_SNAPSHOT_SIZE = "allKvSnapshotSize";
    public static final String SERVER_PHYSICAL_STORAGE_REMOTE_KV_SIZE = "remoteKvSize";

    // for kv snapshot lease.
    // TODO implemented it at the table level. Trace by: https://github.com/apache/fluss/issues/2297
    public static final String KV_SNAPSHOT_LEASE_COUNT = "kvSnapshotLeaseCount";
    public static final String LEASED_KV_SNAPSHOT_COUNT = "leasedKvSnapshotCount";

    // for lake tiering metrics - global level
    public static final String LAKE_TIERING_PENDING_TABLES_COUNT = "pendingTablesCount";
    public static final String LAKE_TIERING_RUNNING_TABLES_COUNT = "runningTablesCount";

    // for lake tiering table-level metrics
    public static final String LAKE_TIERING_TABLE_TIER_LAG = "tierLag";
    public static final String LAKE_TIERING_TABLE_TIERED_TIMESTAMP = "tieredTimestamp";
    public static final String LAKE_TIERING_TABLE_TIER_DURATION = "tierDuration";
    public static final String LAKE_TIERING_TABLE_FAILURES_TOTAL = "failuresTotal";
    public static final String LAKE_TIERING_TABLE_FILE_SIZE = "fileSize";
    public static final String LAKE_TIERING_TABLE_RECORD_COUNT = "recordCount";
    public static final String LAKE_TIERING_TABLE_PENDING_TIME = "pendingTime";
    public static final String LAKE_TIERING_TABLE_FRESHNESS = "freshness";

    // --------------------------------------------------------------------------------------------
    // metrics for tablet server
    // --------------------------------------------------------------------------------------------
    public static final String REPLICATION_IN_RATE = "replicationBytesInPerSecond";
    public static final String REPLICATION_OUT_RATE = "replicationBytesOutPerSecond";
    public static final String REPLICA_LEADER_COUNT = "leaderCount";
    public static final String REPLICA_COUNT = "replicaCount";
    public static final String WRITE_ID_COUNT = "writerIdCount";
    public static final String DELAYED_WRITE_COUNT = "delayedWriteCount";
    public static final String DELAYED_WRITE_EXPIRES_RATE = "delayedWriteExpiresPerSecond";
    public static final String DELAYED_FETCH_COUNT = "delayedFetchCount";
    public static final String DELAYED_FETCH_FROM_FOLLOWER_EXPIRES_RATE =
            "delayedFetchFromFollowerExpiresPerSecond";
    public static final String DELAYED_FETCH_FROM_CLIENT_EXPIRES_RATE =
            "delayedFetchFromClientExpiresPerSecond";
    public static final String HISTORICAL_INFLIGHT_REQUESTS = "inflightRequests";

    public static final String SERVER_LOGICAL_STORAGE_LOG_SIZE = "logSize";
    public static final String SERVER_LOGICAL_STORAGE_KV_SIZE = "kvSize";
    public static final String SERVER_PHYSICAL_STORAGE_LOCAL_SIZE = "localSize";
    public static final String SERVER_PHYSICAL_STORAGE_REMOTE_LOG_SIZE = "remoteLogSize";

    // for tablet server data disk write protection
    public static final String DISK_USAGE_RATIO = "diskUsageRatio";
    public static final String DISK_WRITE_LOCKED = "diskWriteLocked";

    // for historical lookup cache
    public static final String HISTORICAL_LOOKUP_CACHE_DISK_SIZE = "lookupCacheDiskSize";
    public static final String HISTORICAL_LOOKUP_CACHE_TABLE_COUNT = "lookupCacheTableCount";
    public static final String HISTORICAL_LOOKUP_CACHE_FILE_CAPACITY_EVICTIONS =
            "lookupCacheFileCapacityEvictions";

    // --------------------------------------------------------------------------------------------
    // metrics for user
    // --------------------------------------------------------------------------------------------
    public static final String BYTES_IN = "bytesIn";
    public static final String BYTES_OUT = "bytesOut";

    // --------------------------------------------------------------------------------------------
    // metrics for table
    // --------------------------------------------------------------------------------------------
    public static final String MESSAGES_IN_RATE = "messagesInPerSecond";
    public static final String BYTES_IN_RATE = "bytesInPerSecond";
    public static final String BYTES_OUT_RATE = "bytesOutPerSecond";

    public static final String TOTAL_FETCH_LOG_REQUESTS_RATE = "totalFetchLogRequestsPerSecond";
    public static final String FAILED_FETCH_LOG_REQUESTS_RATE = "failedFetchLogRequestsPerSecond";
    public static final String TOTAL_PRODUCE_FETCH_LOG_REQUESTS_RATE =
            "totalProduceLogRequestsPerSecond";
    public static final String FAILED_PRODUCE_FETCH_LOG_REQUESTS_RATE =
            "failedProduceLogRequestsPerSecond";

    public static final String REMOTE_KV_COPY_BYTES_RATE = "remoteKvCopyBytesPerSecond";

    public static final String REMOTE_LOG_COPY_BYTES_RATE = "remoteLogCopyBytesPerSecond";
    public static final String REMOTE_LOG_COPY_REQUESTS_RATE = "remoteLogCopyRequestsPerSecond";
    public static final String REMOTE_LOG_COPY_ERROR_RATE = "remoteLogCopyErrorPerSecond";
    public static final String REMOTE_LOG_DELETE_REQUESTS_RATE = "remoteLogDeleteRequestsPerSecond";
    public static final String REMOTE_LOG_DELETE_ERROR_RATE = "remoteLogDeleteErrorPerSecond";

    public static final String TOTAL_LOOKUP_REQUESTS_RATE = "totalLookupRequestsPerSecond";
    public static final String FAILED_LOOKUP_REQUESTS_RATE = "failedLookupRequestsPerSecond";
    public static final String LAKE_LOOKUPS_RATE = "lakeLookupsPerSecond";
    public static final String LAKE_LOOKUP_TIME_MS = "lakeLookupTimeMs";
    public static final String TOTAL_PUT_KV_REQUESTS_RATE = "totalPutKvRequestsPerSecond";
    public static final String FAILED_PUT_KV_REQUESTS_RATE = "failedPutKvRequestsPerSecond";
    public static final String TOTAL_LIMIT_SCAN_REQUESTS_RATE = "totalLimitScanRequestsPerSecond";
    public static final String FAILED_LIMIT_SCAN_REQUESTS_RATE = "failedLimitScanRequestsPerSecond";
    public static final String TOTAL_PREFIX_LOOKUP_REQUESTS_RATE =
            "totalPrefixLookupRequestsPerSecond";
    public static final String FAILED_PREFIX_LOOKUP_REQUESTS_RATE =
            "failedPrefixLookupRequestsPerSecond";

    // for replica
    public static final String UNDER_REPLICATED = "underReplicated";
    public static final String UNDER_MIN_ISR = "underMinIsr";
    public static final String AT_MIN_ISR = "atMinIsr";
    public static final String ISR_EXPANDS_RATE = "isrExpandsPerSecond";
    public static final String ISR_SHRINKS_RATE = "isrShrinksPerSecond";
    public static final String FAILED_ISR_UPDATES_RATE = "failedIsrUpdatesPerSecond";

    // for log tablet
    public static final String LOG_FLUSH_RATE = "logFlushPerSecond";
    public static final String LOG_FLUSH_LATENCY_MS = "logFlushLatencyMs";

    // for kv tablet
    public static final String KV_FLUSH_RATE = "kvFlushPerSecond";
    public static final String KV_FLUSH_LATENCY_MS = "kvFlushLatencyMs";
    public static final String KV_PRE_WRITE_BUFFER_TRUNCATE_AS_DUPLICATED_RATE =
            "preWriteBufferTruncateAsDuplicatedPerSecond";
    public static final String KV_PRE_WRITE_BUFFER_TRUNCATE_AS_ERROR_RATE =
            "preWriteBufferTruncateAsErrorPerSecond";

    // --------------------------------------------------------------------------------------------
    // RocksDB metrics
    // --------------------------------------------------------------------------------------------
    // Table-level native statistics and RocksDB instance properties.
    /** Cumulative write stall time for a table on one TabletServer. */
    public static final String ROCKSDB_WRITE_STALL_MICROS_TOTAL = "rocksdbWriteStallMicrosTotal";

    /**
     * @deprecated Since 1.1, use {@link #ROCKSDB_WRITE_STALL_MICROS_TOTAL}. This alias uses the
     *     shared table statistic, rather than the maximum bucket value, and will be removed in 2.0.
     */
    @Deprecated
    public static final String ROCKSDB_WRITE_STALL_MICROS_MAX = "rocksdbWriteStallMicrosMax";

    /** Combined Get P99 for a table on one TabletServer. */
    public static final String ROCKSDB_GET_LATENCY_MICROS_P99 = "rocksdbGetLatencyMicrosP99";

    /**
     * @deprecated Since 1.1, use {@link #ROCKSDB_GET_LATENCY_MICROS_P99}. This alias uses the
     *     shared table statistic, rather than the maximum bucket value, and will be removed in 2.0.
     */
    @Deprecated
    public static final String ROCKSDB_GET_LATENCY_MICROS_MAX = "rocksdbGetLatencyMicrosMax";

    /** Combined Write P99 for a table on one TabletServer. */
    public static final String ROCKSDB_WRITE_LATENCY_MICROS_P99 = "rocksdbWriteLatencyMicrosP99";

    /**
     * @deprecated Since 1.1, use {@link #ROCKSDB_WRITE_LATENCY_MICROS_P99}. This alias uses the
     *     shared table statistic, rather than the maximum bucket value, and will be removed in 2.0.
     */
    @Deprecated
    public static final String ROCKSDB_WRITE_LATENCY_MICROS_MAX = "rocksdbWriteLatencyMicrosMax";

    /** Maximum number of L0 files across all buckets of this table (Max aggregation). */
    public static final String ROCKSDB_NUM_FILES_AT_LEVEL0_MAX = "rocksdbNumFilesAtLevel0Max";

    /** Maximum flush pending indicator across all buckets of this table (Max aggregation). */
    public static final String ROCKSDB_FLUSH_PENDING_MAX = "rocksdbFlushPendingMax";

    /** Maximum compaction pending indicator across all buckets of this table (Max aggregation). */
    public static final String ROCKSDB_COMPACTION_PENDING_MAX = "rocksdbCompactionPendingMax";

    /** Combined compaction P99 for a table on one TabletServer. */
    public static final String ROCKSDB_COMPACTION_TIME_MICROS_P99 =
            "rocksdbCompactionTimeMicrosP99";

    /**
     * @deprecated Since 1.1, use {@link #ROCKSDB_COMPACTION_TIME_MICROS_P99}. This alias uses the
     *     shared table statistic, rather than the maximum bucket value, and will be removed in 2.0.
     */
    @Deprecated
    public static final String ROCKSDB_COMPACTION_TIME_MICROS_MAX =
            "rocksdbCompactionTimeMicrosMax";

    // --------------------------------------------------------------------------------------------
    // KV backpressure metrics (table-level)
    // --------------------------------------------------------------------------------------------
    /**
     * Maximum normalized backpressure value across all buckets of this table, in {@code [0, 1]}.
     * Reflects how close the hottest bucket is to the storage engine's hard-rejection trigger.
     */
    public static final String KV_BACKPRESSURE_MAX_PRESSURE = "kvBackpressureMaxPressure";

    /**
     * Total number of write requests rejected with {@code StorageBackpressureException} on this
     * table since process start. The rate of this counter reflects how often the storage engine
     * crosses its hard-rejection trigger.
     */
    public static final String KV_BACKPRESSURE_REJECTIONS_TOTAL = "kvBackpressureRejectionsTotal";

    // Table-level RocksDB metrics (aggregated from all buckets of a table, Sum aggregation)
    /** Total bytes read across all buckets of this table (Sum aggregation). */
    public static final String ROCKSDB_BYTES_READ_TOTAL = "rocksdbBytesReadTotal";

    /** Total bytes written across all buckets of this table (Sum aggregation). */
    public static final String ROCKSDB_BYTES_WRITTEN_TOTAL = "rocksdbBytesWrittenTotal";

    /** Total flush bytes written across all buckets of this table (Sum aggregation). */
    public static final String ROCKSDB_FLUSH_BYTES_WRITTEN_TOTAL = "rocksdbFlushBytesWrittenTotal";

    /** Total compaction bytes read across all buckets of this table (Sum aggregation). */
    public static final String ROCKSDB_COMPACTION_BYTES_READ_TOTAL =
            "rocksdbCompactionBytesReadTotal";

    /** Total compaction bytes written across all buckets of this table (Sum aggregation). */
    public static final String ROCKSDB_COMPACTION_BYTES_WRITTEN_TOTAL =
            "rocksdbCompactionBytesWrittenTotal";

    /** Total data block cache hits by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_DATA_HIT_TOTAL = "rocksdbBlockCacheDataHitTotal";

    /** Total data block cache misses by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_DATA_MISS_TOTAL =
            "rocksdbBlockCacheDataMissTotal";

    /** Total index block cache hits by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_INDEX_HIT_TOTAL =
            "rocksdbBlockCacheIndexHitTotal";

    /** Total index block cache misses by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_INDEX_MISS_TOTAL =
            "rocksdbBlockCacheIndexMissTotal";

    /** Total filter block cache hits by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_FILTER_HIT_TOTAL =
            "rocksdbBlockCacheFilterHitTotal";

    /** Total filter block cache misses by lookups of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_FILTER_MISS_TOTAL =
            "rocksdbBlockCacheFilterMissTotal";

    /** Total bytes written to RocksDB blob files across all buckets of this table. */
    public static final String ROCKSDB_BLOB_FILE_BYTES_WRITTEN_TOTAL =
            "rocksdbBlobFileBytesWrittenTotal";

    /** Total bytes read from RocksDB blob files across all buckets of this table. */
    public static final String ROCKSDB_BLOB_FILE_BYTES_READ_TOTAL = "rocksdbBlobFileBytesReadTotal";

    /** Total bytes relocated by RocksDB BlobDB garbage collection across all buckets. */
    public static final String ROCKSDB_BLOB_GC_BYTES_RELOCATED_TOTAL =
            "rocksdbBlobGcBytesRelocatedTotal";

    /** Total keys relocated by RocksDB BlobDB garbage collection across all buckets. */
    public static final String ROCKSDB_BLOB_GC_NUM_KEYS_RELOCATED_TOTAL =
            "rocksdbBlobGcNumKeysRelocatedTotal";

    /** Total number of blob files garbage-collected across all buckets of this table. */
    public static final String ROCKSDB_BLOB_GC_NUM_FILES_TOTAL = "rocksdbBlobGcNumFilesTotal";

    /** Total size in bytes of all RocksDB blob files across all buckets of this table. */
    public static final String ROCKSDB_TOTAL_BLOB_FILE_SIZE_TOTAL = "rocksdbTotalBlobFileSizeTotal";

    /** Total size in bytes of live RocksDB blob files across all buckets of this table. */
    public static final String ROCKSDB_LIVE_BLOB_FILE_SIZE_TOTAL = "rocksdbLiveBlobFileSizeTotal";

    // Server-level RocksDB metrics (aggregated from all tables, Sum aggregation)
    /** Total memory usage across all RocksDB instances in this server (Sum aggregation). */
    public static final String ROCKSDB_MEMORY_USAGE_TOTAL = "rocksdbMemoryUsageTotal";

    /** Memory usage of the shared RocksDB block cache in this server. */
    public static final String ROCKSDB_SHARED_BLOCK_CACHE_USAGE = "rocksdbSharedBlockCacheUsage";

    /** Configured capacity of the shared RocksDB block cache in this server. */
    public static final String ROCKSDB_SHARED_BLOCK_CACHE_CAPACITY =
            "rocksdbSharedBlockCacheCapacity";

    /** Pinned memory usage of the shared RocksDB block cache in this server. */
    public static final String ROCKSDB_SHARED_BLOCK_CACHE_PINNED_USAGE =
            "rocksdbSharedBlockCachePinnedUsage";

    /** Approximate memory charged to the shared RocksDB write buffer manager in this server. */
    public static final String ROCKSDB_SHARED_WRITE_BUFFER_USAGE = "rocksdbSharedWriteBufferUsage";

    /** Configured soft capacity of the shared RocksDB write buffer manager in this server. */
    public static final String ROCKSDB_SHARED_WRITE_BUFFER_CAPACITY =
            "rocksdbSharedWriteBufferCapacity";

    // Table-level RocksDB memory metrics (Sum aggregation)
    /** Total memtable memory usage across all buckets of this table. */
    public static final String ROCKSDB_MEMTABLE_MEMORY_USAGE_TOTAL =
            "rocksdbMemTableMemoryUsageTotal";

    /** Total unflushed memtable memory usage across all buckets of this table. */
    public static final String ROCKSDB_MEMTABLE_UNFLUSHED_MEMORY_USAGE_TOTAL =
            "rocksdbMemTableUnFlushedMemoryUsageTotal";

    /** Total table readers (indexes and filters) memory usage across all buckets of this table. */
    public static final String ROCKSDB_TABLE_READERS_MEMORY_USAGE_TOTAL =
            "rocksdbTableReadersMemoryUsageTotal";

    /** Total block cache memory usage across all buckets of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_MEMORY_USAGE_TOTAL =
            "rocksdbBlockCacheMemoryUsageTotal";

    /** Total pinned memory in block cache across all buckets of this table. */
    public static final String ROCKSDB_BLOCK_CACHE_PINNED_USAGE_TOTAL =
            "rocksdbBlockCachePinnedUsageTotal";

    // Server-level KV WAL memory pool metrics for primary key tables
    /** Memory used by the KV WAL memory pool for primary key tables in this server (bytes). */
    public static final String KV_WAL_MEMORY_POOL_USAGE = "kvWalMemoryPoolUsage";

    /** Total capacity of the KV WAL memory pool for primary key tables in this server (bytes). */
    public static final String KV_WAL_MEMORY_POOL_CAPACITY = "kvWalMemoryPoolCapacity";

    // --------------------------------------------------------------------------------------------
    // metrics for table bucket
    // --------------------------------------------------------------------------------------------

    // for tablet
    public static final String LAKE_PENDING_RECORDS = "pendingRecords";
    public static final String LAKE_PENDING_RECORDS_LAG = "pendingRecordsLag";

    // for log tablet
    public static final String LOG_NUM_SEGMENTS = "numSegments";
    public static final String LOG_START_OFFSET = "startOffset";
    public static final String LOG_END_OFFSET = "endOffset";
    public static final String REMOTE_LOG_SIZE = "size";
    public static final String LOG_LAKE_TIMESTAMP_LAG = "timestampLag";

    // for physical storage
    public static final String BUCKET_PHYSICAL_STORAGE_LOCAL_LOG_SIZE = "localLogSize";

    // for logic storage
    public static final String LOCAL_STORAGE_LOG_SIZE = "logSize";
    public static final String LOCAL_STORAGE_KV_SIZE = "kvSize";

    // --------------------------------------------------------------------------------------------
    // metrics for rpc client
    // --------------------------------------------------------------------------------------------
    public static final String CLIENT_REQUESTS_RATE_AVG = "requestsPerSecond_avg";
    public static final String CLIENT_REQUESTS_RATE_TOTAL = "requestsPerSecond_total";
    public static final String CLIENT_RESPONSES_RATE_AVG = "responsesPerSecond_avg";
    public static final String CLIENT_RESPONSES_RATE_TOTAL = "responsesPerSecond_total";
    public static final String CLIENT_BYTES_IN_RATE_AVG = "bytesInPerSecond_avg";
    public static final String CLIENT_BYTES_IN_RATE_TOTAL = "bytesInPerSecond_total";
    public static final String CLIENT_BYTES_OUT_RATE_AVG = "bytesOutPerSecond_avg";
    public static final String CLIENT_BYTES_OUT_RATE_TOTAL = "bytesOutPerSecond_total";
    public static final String CLIENT_REQUEST_LATENCY_MS_AVG = "requestLatencyMs_avg";
    public static final String CLIENT_REQUEST_LATENCY_MS_MAX = "requestLatencyMs_max";
    public static final String CLIENT_REQUESTS_IN_FLIGHT_TOTAL = "requestsInFlight_total";

    // --------------------------------------------------------------------------------------------
    // metrics for client
    // --------------------------------------------------------------------------------------------

    // for writer
    public static final String WRITER_BUFFER_TOTAL_BYTES = "bufferTotalBytes";
    public static final String WRITER_BUFFER_AVAILABLE_BYTES = "bufferAvailableBytes";
    public static final String WRITER_BUFFER_WAITING_THREADS = "bufferWaitingThreads";
    public static final String WRITER_BATCH_QUEUE_TIME_MS = "batchQueueTimeMs";
    public static final String WRITER_RECORDS_RETRY_RATE = "recordsRetryPerSecond";
    public static final String WRITER_RECORDS_SEND_RATE = "recordSendPerSecond";
    public static final String WRITER_BYTES_SEND_RATE = "bytesSendPerSecond";
    public static final String WRITER_BYTES_PER_BATCH = "bytesPerBatch";
    public static final String WRITER_RECORDS_PER_BATCH = "recordsPerBatch";
    public static final String WRITER_SEND_LATENCY_MS = "sendLatencyMs";

    // for record accumulator memory
    public static final String WRITER_ACCUMULATOR_HEAP_MEMORY_USED_BYTES =
            "accumulatorHeapMemoryUsedBytes";
    public static final String WRITER_ACCUMULATOR_ARROW_MEMORY_USED_BYTES =
            "accumulatorArrowMemoryUsedBytes";
    public static final String WRITER_ACCUMULATOR_DIRECT_MEMORY_ALLOCATED_BYTES =
            "accumulatorDirectMemoryAllocatedBytes";

    // for scanner
    public static final String SCANNER_TIME_MS_BETWEEN_POLL = "timeMsBetweenPoll";
    public static final String SCANNER_LAST_POLL_SECONDS_AGO = "lastPollSecondsAgo";
    public static final String SCANNER_POLL_IDLE_RATIO = "pollIdleRatio";
    public static final String SCANNER_FETCH_LATENCY_MS = "fetchLatencyMs";
    public static final String SCANNER_FETCH_RATE = "fetchRequestsPerSecond";
    public static final String SCANNER_BYTES_PER_REQUEST = "bytesPerRequest";
    public static final String SCANNER_RECORDS_LAG = "recordsLag";
    public static final String SCANNER_REMOTE_FETCH_BYTES_RATE = "remoteFetchBytesPerSecond";
    public static final String SCANNER_REMOTE_FETCH_RATE = "remoteFetchRequestsPerSecond";
    public static final String SCANNER_REMOTE_FETCH_ERROR_RATE = "remoteFetchErrorPerSecond";

    // for netty
    public static final String NETTY_USED_DIRECT_MEMORY = "usedDirectMemory";
    public static final String NETTY_NUM_DIRECT_ARENAS = "numDirectArenas";
    public static final String NETTY_NUM_ALLOCATIONS_PER_SECONDS = "numAllocationsPerSecond";
    public static final String NETTY_NUM_HUGE_ALLOCATIONS_PER_SECONDS =
            "numHugeAllocationsPerSecond";

    // for TLS, on the server and the client
    public static final String TLS_HANDSHAKE_FAILURES = "handshakeFailures";
    public static final String TLS_HANDSHAKE_SUCCESSES = "handshakeSuccesses";
    public static final String TLS_CERTIFICATE_DAYS_TO_EXPIRY = "certificateDaysToExpiry";

    // --------------------------------------------------------------------------------------------
    // metrics for tiering service
    // --------------------------------------------------------------------------------------------

    // for lake tiering metrics - operator level
    public static final String TIERING_SERVICE_READ_BYTES = "readBytes";
    public static final String TIERING_SERVICE_READ_BYTES_RATE = "readBytesPerSecond";

    // for lake tiering metrics - enumerator level
    public static final String TIERING_SERVICE_READERS_AWAITING_SPLIT_RATIO =
            "readersAwaitingSplitRatio";
}
