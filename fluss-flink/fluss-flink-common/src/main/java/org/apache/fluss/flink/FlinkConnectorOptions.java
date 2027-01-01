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

package org.apache.fluss.flink;

import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.flink.utils.FlinkConversions;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.DescribedEnum;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.description.InlineElement;
import org.apache.flink.table.catalog.CatalogMaterializedTable;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.apache.flink.configuration.description.TextElement.text;

/** Options for flink connector. */
public class FlinkConnectorOptions {

    public static final ConfigOption<String> AUTO_INCREMENT_FIELDS =
            ConfigOptions.key("auto-increment.fields")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Defines the auto increment columns. "
                                    + "The auto increment column can only be used in primary-key table."
                                    + "With an auto increment column in the table, whenever a new row is inserted into the table, "
                                    + "the new row will be assigned with the next available value from the auto-increment sequence."
                                    + "The data type of the auto increment column must be INT or BIGINT."
                                    + "Currently a table can have only one auto-increment column."
                                    + "Adding an auto increment column to an existing table is not supported.");

    public static final ConfigOption<Integer> BUCKET_NUMBER =
            ConfigOptions.key("bucket.num")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The target number of buckets for a Fluss table. "
                                    + "For partitioned tables, this value applies to newly created "
                                    + "partitions; existing partitions retain their original bucket count.");

    public static final ConfigOption<String> BUCKET_KEY =
            ConfigOptions.key("bucket.key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specific the distribution policy of the Fluss table. "
                                    + "Data will be distributed to each bucket according to the hash value of bucket-key (It must be a subset of the primary keys excluding partition keys of the primary key table). "
                                    + "If you specify multiple fields, delimiter is ','. "
                                    + "If the table has a primary key and a bucket key is not specified, the bucket key will be used as primary key(excluding the partition key). "
                                    + "If the table has no primary key and the bucket key is not specified, "
                                    + "the data will be distributed to each bucket randomly.");

    public static final ConfigOption<String> BOOTSTRAP_SERVERS =
            ConfigOptions.key("bootstrap.servers")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A list of host/port pairs to use for establishing the initial connection to the Fluss cluster. "
                                    + "The list should be in the form host1:port1,host2:port2,....");

    public static final ConfigOption<String> SCAN_KV_SNAPSHOT_LEASE_ID =
            ConfigOptions.key("scan.kv.snapshot.lease.id")
                    .stringType()
                    .defaultValue(String.valueOf(UUID.randomUUID()))
                    .withDescription(
                            "The lease ID used to protect acquired KV snapshots from deletion. If specified, "
                                    + "the snapshots will be retained until either the consumer finishes "
                                    + "processing all of them or the lease duration expires. By default, "
                                    + "this value is set to a randomly generated UUID string if not explicitly provided.");

    public static final ConfigOption<Duration> SCAN_KV_SNAPSHOT_LEASE_DURATION =
            ConfigOptions.key("scan.kv.snapshot.lease.duration")
                    .durationType()
                    .defaultValue(Duration.ofDays(1))
                    .withDescription(
                            "The time period how long to wait before expiring the kv snapshot lease to "
                                    + "avoid kv snapshot blocking to delete.");

    // --------------------------------------------------------------------------------------------
    // Lookup specific options
    // --------------------------------------------------------------------------------------------

    public static final ConfigOption<Boolean> LOOKUP_ASYNC =
            ConfigOptions.key("lookup.async")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Whether to set async lookup. Default is true.");

    public static final ConfigOption<Boolean> LOOKUP_ALLOW_ASYNC_INDEX =
            ConfigOptions.key("lookup.allow-async-index")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow lookups to use asynchronously maintained secondary indexes. "
                                    + "Results may omit recent changes.");

    public static final ConfigOption<Boolean> LOOKUP_INSERT_IF_NOT_EXISTS =
            ConfigOptions.key("lookup.insert-if-not-exists")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable insert-if-not-exists behavior for the lookup operation. "
                                    + "When enabled, if a lookup does not find a matching row, a new row will be inserted "
                                    + "with the lookup key values. This feature cannot be used with PREFIX_LOOKUP type. "
                                    + "Default is false.");

    // --------------------------------------------------------------------------------------------
    // Full lookup cache options
    // --------------------------------------------------------------------------------------------

    public static final ConfigOption<MemorySize> LOOKUP_FULL_CACHE_WRITE_BUFFER_SIZE =
            ConfigOptions.key("lookup.full-cache.rocksdb.write-buffer-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(32))
                    .withDescription(
                            "RocksDB memtable size per full-cache instance in the TaskManager.");

    public static final ConfigOption<Integer> LOOKUP_FULL_CACHE_WRITE_BUFFER_COUNT =
            ConfigOptions.key("lookup.full-cache.rocksdb.write-buffer-count")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Maximum number of RocksDB write buffers per full-cache instance; at least two.");

    public static final ConfigOption<MemorySize> LOOKUP_FULL_CACHE_BLOCK_CACHE_SIZE =
            ConfigOptions.key("lookup.full-cache.rocksdb.block-cache-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(32))
                    .withDescription(
                            "RocksDB block cache capacity per full-cache instance, including index and filter blocks. "
                                    + "Pinned blocks can exceed this capacity; this does not bound total native memory.");

    public static final ConfigOption<Integer> LOOKUP_FULL_CACHE_MAX_BACKGROUND_JOBS =
            ConfigOptions.key("lookup.full-cache.rocksdb.max-background-jobs")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Maximum RocksDB background flush and compaction jobs per full-cache instance.");

    public static final ConfigOption<Integer> LOOKUP_FULL_CACHE_MAX_OPEN_FILES =
            ConfigOptions.key("lookup.full-cache.rocksdb.max-open-files")
                    .intType()
                    .defaultValue(512)
                    .withDescription(
                            "Maximum open files per full-cache RocksDB instance; must be positive.");

    // --------------------------------------------------------------------------------------------
    // Scan specific options
    // --------------------------------------------------------------------------------------------

    /** Visibility boundary for Fluss scans. */
    public static final ConfigOption<ScanReadMode> SCAN_READ_MODE =
            ConfigOptions.key("scan.read-mode")
                    .enumType(ScanReadMode.class)
                    .defaultValue(ScanReadMode.AUTO)
                    .withDescription(
                            "'auto' waits for SYNC secondary indexes on streaming primary-key full scans (excluding lake union reads and single-row/limit/count pushdowns). "
                                    + "Other scans, including non-full startup modes, $changelog, and $binlog, use 'high-watermark'. "
                                    + "Explicit 'sync-index-watermark' also waits on non-full startup modes, $changelog, and $binlog, "
                                    + "but is unsupported for batch scans, log tables, $lake, and lake union reads.");

    public static final ConfigOption<ScanStartupMode> SCAN_STARTUP_MODE =
            ConfigOptions.key("scan.startup.mode")
                    .enumType(ScanStartupMode.class)
                    .defaultValue(ScanStartupMode.FULL)
                    .withDescription(
                            String.format(
                                    "Optional startup mode for Fluss source. Default is '%s'.",
                                    ScanStartupMode.FULL.value));

    public static final ConfigOption<String> SCAN_STARTUP_TIMESTAMP =
            ConfigOptions.key("scan.startup.timestamp")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional timestamp for Fluss source in case of startup mode is timestamp. "
                                    + "The format is 'timestamp' or 'yyyy-MM-dd HH:mm:ss'. "
                                    + "Like '1678883047356' or '2023-12-09 23:09:12'.");

    public static final ConfigOption<Boolean> SCAN_COMMIT_OFFSET_ON_CHECKPOINT =
            ConfigOptions.key("scan.commit-offset-on-checkpoint")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether to commit consumed offsets to the Fluss consumer group"
                                    + " on checkpoint completion. Defaults to true when"
                                    + " 'client.consumer.group.id' is configured, and false"
                                    + " otherwise. When enabled, the client's periodic auto-commit"
                                    + " is disabled automatically unless it is configured"
                                    + " explicitly, and offsets are committed when a checkpoint"
                                    + " completes. If checkpointing is disabled, no offsets are"
                                    + " committed. Requires a valid consumer group id"
                                    + " ('client.consumer.group.id') to be configured.");

    public static final ConfigOption<ScanBoundedMode> SCAN_BOUNDED_MODE =
            ConfigOptions.key("scan.bounded.mode")
                    .enumType(ScanBoundedMode.class)
                    .defaultValue(ScanBoundedMode.UNBOUNDED)
                    .withDescription(
                            String.format(
                                    "Bounded mode for the Fluss source. Default is '%s'. In batch "
                                            + "execution mode, '%s' behaves the same as '%s': the "
                                            + "source reads up to the latest log offsets captured "
                                            + "at startup. In streaming execution mode, a bounded "
                                            + "mode other than '%s' makes the source stop at the "
                                            + "given stopping offsets and then the job finishes "
                                            + "(a bounded streaming read). Bounded modes other "
                                            + "than '%s' are supported for log tables and the "
                                            + "changelog of primary key tables (earliest/latest/"
                                            + "timestamp startup mode), but not for the full "
                                            + "startup mode of primary key tables or the datalake "
                                            + "union read.",
                                    ScanBoundedMode.UNBOUNDED.value,
                                    ScanBoundedMode.UNBOUNDED.value,
                                    ScanBoundedMode.LATEST_OFFSET.value,
                                    ScanBoundedMode.UNBOUNDED.value,
                                    ScanBoundedMode.UNBOUNDED.value));

    public static final ConfigOption<String> SCAN_BOUNDED_TIMESTAMP =
            ConfigOptions.key("scan.bounded.timestamp")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional timestamp for Fluss source in case of bounded mode is timestamp. "
                                    + "The source stops before the first record batch whose commit "
                                    + "timestamp is greater than or equal to the given timestamp, i.e. "
                                    + "only records with a commit timestamp smaller than the given "
                                    + "timestamp are read. The format is 'timestamp' or "
                                    + "'yyyy-MM-dd HH:mm:ss'. Like '1678883047356' or '2023-12-09 23:09:12'.");

    public static final ConfigOption<Duration> SCAN_PARTITION_DISCOVERY_INTERVAL =
            ConfigOptions.key("scan.partition.discovery.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "The time interval for the Fluss source to discover "
                                    + "the new partitions for partitioned table while scanning."
                                    + " A non-positive value disables the partition discovery. The default value is 1 "
                                    + "minute. Currently, since Fluss Admin#listPartitions(TablePath tablePath) requires a large "
                                    + "number of requests to ZooKeeper in server, this option cannot be set too small, "
                                    + "as a small value would cause frequent requests and increase server load. In the future, "
                                    + "once list partitions is optimized, the default value of this parameter can be reduced.");

    public static final ConfigOption<Boolean> SCAN_FILTER_UNCHANGED_ROW_ENABLED =
            ConfigOptions.key("scan.filter-unchanged-row.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Skip complete update pairs when all columns read from a primary-key table "
                                    + "are unchanged, including when reading the full row. "
                                    + "Skipped updates do not advance watermarks.");

    public static final ConfigOption<Integer> SCAN_SPLIT_ASSIGNMENT_BATCH_SIZE =
            ConfigOptions.key("scan.split.assignment.batch-size")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "The maximum number of Fluss source splits assigned to a reader in "
                                    + "one assignment request. The value must be positive. A larger "
                                    + "value sends fewer requests, but Flink drops a request that "
                                    + "exceeds 'pekko.framesize', and a batch read then misses rows.");

    public static final ConfigOption<Boolean> SINK_IGNORE_DELETE =
            ConfigOptions.key("sink.ignore-delete")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Whether to ignore retract（-U/-D) record.");

    public static final ConfigOption<Boolean> SINK_ENABLE_RETRACT =
            ConfigOptions.key("sink.enable-retract")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enable field retraction for aggregation sinks. UPDATE_BEFORE and "
                                    + "DELETE retract their input contributions. Cannot be enabled "
                                    + "together with sink.ignore-delete. When false, changelog "
                                    + "negotiation and deletion retain their existing behavior.");

    public static final ConfigOption<String> SINK_PRODUCER_ID =
            ConfigOptions.key("sink.producer-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The producer ID for undo recovery. If not set, it is derived from the "
                                    + "Flink job ID and the Fluss target table ID. Configure this option "
                                    + "to reuse the same producer ID across job submissions for a table. "
                                    + "Use different IDs for different target tables.");

    @Deprecated
    public static final ConfigOption<Boolean> SINK_BUCKET_SHUFFLE =
            ConfigOptions.key("sink.bucket-shuffle")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to shuffle by bucket id before write to sink. Shuffling the data with the same "
                                    + "bucket id to be processed by the same task can improve the efficiency of client "
                                    + "processing and reduce resource consumption. For Log Table, bucket shuffle will "
                                    + "only take effect when the '"
                                    + BUCKET_KEY.key()
                                    + "' is defined. For Primary Key table, it is enabled by default. "
                                    + "This option is deprecated. Please use sink.distribution-mode instead, which provides more flexible distribution strategies.");

    public static final ConfigOption<DistributionMode> SINK_DISTRIBUTION_MODE =
            ConfigOptions.key("sink.distribution-mode")
                    .enumType(DistributionMode.class)
                    .defaultValue(DistributionMode.AUTO)
                    .withDescription(
                            "Defines the distribution mode for writing data to the sink. Available options are:\n"
                                    + "- BUCKET_BALANCE: Shuffles records by bucket key using an LCM-based logical-slot assignment. "
                                    + "This improves sink-subtask utilization and expected load distribution, particularly when the bucket count and sink parallelism do not evenly divide each other. "
                                    + "For a fixed bucket count and sink parallelism, records with the same bucket key always route to the same subtask, "
                                    + "while different bucket keys in the same physical bucket may be processed by different subtasks assigned to that bucket. "
                                    + "This mode does not guarantee that every physical bucket is distributed across all subtasks, or that every subtask receives data; actual load depends on the bucket-key distribution. "
                                    + "When the bucket count is an exact multiple of the sink parallelism, it behaves like BUCKET mode. "
                                    + "It requires 'bucket.key' to be defined and does not guarantee intra-bucket ordering. "
                                    + "It is not supported for tables using the aggregation merge engine because Undo Recovery requires each physical bucket to be written by exactly one subtask.\n"
                                    + "- AUTO: Automatically chooses the best mode based on the table type. "
                                    + "Uses BUCKET mode for Primary Key Tables and Log table with bucket key to maximize throughput, "
                                    + "and NONE for Log Tables without bucket key.\n"
                                    + "- NONE: Uses Flink's default shuffle strategy, which is typically FORWARD when the sink parallelism matches the upstream parallelism, or REBALANCE when parallelisms differ.\n"
                                    + "- BUCKET: Shuffle data by bucket ID before writing to sink. "
                                    + "This groups data with the same bucket ID to be processed by the same task, "
                                    + "which improves client processing efficiency and reduces resource consumption. "
                                    + "This mode is particularly recommended for Primary Key tables as it can significantly "
                                    + "improve throughput. For Log Tables, bucket shuffle only takes effect when the '"
                                    + BUCKET_KEY.key()
                                    + "' is defined. Note: When sink parallelism exceeds the number of buckets, "
                                    + "some sink tasks may remain idle without receiving data.\n"
                                    + "- PARTITION_DYNAMIC: Dynamically adjusts shuffle strategy based on partition key traffic patterns. "
                                    + "This mode monitors data distribution and adjusts the shuffle behavior to balance the load. "
                                    + "It is only supported for partitioned Log Tables, not for Primary Key tables now. "
                                    + "Use this mode when data is highly skewed across partitions or when there are many partitions. "
                                    + "Note: This mode has overhead costs including data statistics collection and additional shuffle operations.\n"
                                    + "- ADAPTIVE_RANGE: Clusters Log Table records by key range and splits hot keys across writers. "
                                    + "Enable checkpointing to adapt ranges to observed traffic. Without checkpoints writers receive records in round-robin order. "
                                    + "Memory and network costs grow with the number of distinct keys.");

    public static final ConfigOption<String> SINK_RANGE_DISTRIBUTION_COLUMNS =
            ConfigOptions.key("sink.range-distribution.columns")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Comma-separated columns in key order for ADAPTIVE_RANGE. "
                                    + "Partition columns always come first and are included once. "
                                    + "Defaults to the named columns in table.statistics.columns. "
                                    + "Specify this list when table.statistics.columns is '*' or when "
                                    + "the table has neither partition columns nor statistics columns.");

    // --------------------------------------------------------------------------------------------
    // table storage specific options
    // --------------------------------------------------------------------------------------------

    public static final List<ConfigOption<?>> TABLE_OPTIONS =
            FlinkConversions.toFlinkOptions(FlussConfigUtils.TABLE_OPTIONS.values());

    // --------------------------------------------------------------------------------------------
    // client specific options
    // --------------------------------------------------------------------------------------------

    public static final List<ConfigOption<?>> CLIENT_OPTIONS =
            FlinkConversions.toFlinkOptions(FlussConfigUtils.CLIENT_OPTIONS.values());

    // --------------------------------------------------------------------------------------------
    // modification disallowed connector options
    // --------------------------------------------------------------------------------------------

    public static final String SECONDARY_INDEX_PREFIX = "secondary-index.";

    public static final List<String> ALTER_DISALLOW_OPTIONS =
            Arrays.asList(
                    AUTO_INCREMENT_FIELDS.key(),
                    BUCKET_KEY.key(),
                    BUCKET_NUMBER.key(),
                    BOOTSTRAP_SERVERS.key());

    // -------------------------------------------------------------------------------------------
    // Only used internally to support materialized table
    // -------------------------------------------------------------------------------------------

    public static final String MATERIALIZED_TABLE_PREFIX = "materialized-table.";

    public static final ConfigOption<String> MATERIALIZED_TABLE_DEFINITION_QUERY =
            ConfigOptions.key("materialized-table.definition-query")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The definition query text of materialized table, text is expanded in contrast to the original SQL.");
    public static final ConfigOption<String> MATERIALIZED_TABLE_ORIGINAL_QUERY =
            ConfigOptions.key("materialized-table.original-query")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Original text of the materialized table definition that preserves the original formatting.");
    public static final ConfigOption<String> MATERIALIZED_TABLE_EXPANDED_QUERY =
            ConfigOptions.key("materialized-table.expanded-query")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Expanded text of the original materialized table definition with resolved identifiers.");
    public static final ConfigOption<String> MATERIALIZED_TABLE_INTERVAL_FRESHNESS =
            ConfigOptions.key("materialized-table.interval-freshness")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The freshness interval of materialized table which is used to determine the physical refresh mode.");
    public static final ConfigOption<String> MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT =
            ConfigOptions.key("materialized-table.interval-freshness.time-unit")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The time unit of freshness interval.");
    public static final ConfigOption<CatalogMaterializedTable.LogicalRefreshMode>
            MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE =
                    ConfigOptions.key("materialized-table.logical-refresh-mode")
                            .enumType(CatalogMaterializedTable.LogicalRefreshMode.class)
                            .noDefaultValue()
                            .withDescription("The logical refresh mode of materialized table.");
    public static final ConfigOption<CatalogMaterializedTable.RefreshMode>
            MATERIALIZED_TABLE_REFRESH_MODE =
                    ConfigOptions.key("materialized-table.refresh-mode")
                            .enumType(CatalogMaterializedTable.RefreshMode.class)
                            .noDefaultValue()
                            .withDescription("The physical refresh mode of materialized table.");
    public static final ConfigOption<CatalogMaterializedTable.RefreshStatus>
            MATERIALIZED_TABLE_REFRESH_STATUS =
                    ConfigOptions.key("materialized-table.refresh-status")
                            .enumType(CatalogMaterializedTable.RefreshStatus.class)
                            .noDefaultValue()
                            .withDescription("The refresh status of materialized table.");
    public static final ConfigOption<String> MATERIALIZED_TABLE_REFRESH_HANDLER_DESCRIPTION =
            ConfigOptions.key("materialized-table.refresh-handler-description")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The summary description of materialized table's refresh handler");
    public static final ConfigOption<String> MATERIALIZED_TABLE_REFRESH_HANDLER_BYTES =
            ConfigOptions.key("materialized-table.refresh-handler-bytes")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The serialized base64 bytes of refresh handler of materialized table.");

    /** The $changelog schema omits the primary key of the base table. */
    public static final ConfigOption<Boolean> INTERNAL_CHANGELOG_HAS_PRIMARY_KEY =
            ConfigOptions.key("_internal.changelog.has-primary-key")
                    .booleanType()
                    .defaultValue(false);

    /** Internal option to indicate whether the base table is partitioned for $binlog sources. */
    public static final ConfigOption<Boolean> INTERNAL_BINLOG_IS_PARTITIONED =
            ConfigOptions.key("_internal.binlog.is-partitioned")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Internal option: indicates whether the base table is partitioned for $binlog virtual tables. Not part of public API.");

    /** Read mode for {@link #SCAN_READ_MODE}. */
    public enum ScanReadMode implements DescribedEnum {
        AUTO("auto", text("Choose the visibility boundary from the scan and table indexes.")),
        HIGH_WATERMARK(
                "high-watermark", text("Read committed records without waiting for indexes.")),
        SYNC_INDEX_WATERMARK(
                "sync-index-watermark",
                text("Wait for SYNC secondary indexes to cover the records being read."));

        private final String value;
        private final InlineElement description;

        ScanReadMode(String value, InlineElement description) {
            this.value = value;
            this.description = description;
        }

        @Override
        public String toString() {
            return value;
        }

        @Override
        public InlineElement getDescription() {
            return description;
        }
    }

    /** Startup mode for the fluss scanner, see {@link #SCAN_STARTUP_MODE}. */
    public enum ScanStartupMode implements DescribedEnum {
        FULL(
                "full",
                text(
                        "Performs a full snapshot on the table upon first startup, "
                                + "and continue to read the latest changelog with exactly once guarantee. "
                                + "If the table to read is a log table, the full snapshot means "
                                + "reading from earliest log offset. If the table to read is a primary key table, "
                                + "the full snapshot means reading a latest snapshot which "
                                + "materializes all changes on the table.")),
        EARLIEST("earliest", text("Start reading logs from the earliest offset.")),
        LATEST("latest", text("Start reading logs from the latest offset.")),
        TIMESTAMP("timestamp", text("Start reading logs from user-supplied timestamp.")),
        GROUP_OFFSETS(
                "group-offsets",
                text(
                        "Start reading logs from the consumer group's last committed offsets."
                                + " Buckets without a committed offset follow"
                                + " 'client.consumer.auto-offset-reset'. Requires"
                                + " 'client.consumer.group.id' to be configured."));

        private final String value;
        private final InlineElement description;

        ScanStartupMode(String value, InlineElement description) {
            this.value = value;
            this.description = description;
        }

        @Override
        public String toString() {
            return value;
        }

        @Override
        public InlineElement getDescription() {
            return description;
        }
    }

    /** Bounded mode for the fluss scanner, see {@link #SCAN_BOUNDED_MODE}. */
    public enum ScanBoundedMode implements DescribedEnum {
        UNBOUNDED(
                "unbounded",
                text(
                        "In streaming execution mode, the source never stops. In batch execution "
                                + "mode, the source reads up to the latest log offsets captured "
                                + "at startup.")),
        LATEST_OFFSET(
                "latest-offset",
                text("Bounded by the latest log offsets captured when the source starts.")),
        TIMESTAMP(
                "timestamp",
                text(
                        "Bounded by a user-supplied timestamp. The source stops before the first "
                                + "record batch whose commit timestamp is greater than or equal "
                                + "to the given timestamp."));

        private final String value;
        private final InlineElement description;

        ScanBoundedMode(String value, InlineElement description) {
            this.value = value;
            this.description = description;
        }

        @Override
        public String toString() {
            return value;
        }

        @Override
        public InlineElement getDescription() {
            return description;
        }
    }
}
