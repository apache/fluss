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

package org.apache.fluss.config;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.utils.AutoPartitionStrategy;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Helper class to get table configs (prefixed with "table.*" properties).
 *
 * @since 0.6
 */
@PublicEvolving
public class TableConfig {

    // the table properties configuration
    private final Configuration config;

    /**
     * Creates a new table config.
     *
     * @param config the table properties configuration
     */
    public TableConfig(Configuration config) {
        this.config = config;
    }

    /** Gets the replication factor of the table. */
    public int getReplicationFactor() {
        return config.get(ConfigOptions.TABLE_REPLICATION_FACTOR);
    }

    /** Gets the managed RocksDB budget override, or empty to inherit the server default. */
    public Optional<MemorySize> getRocksDBManagedMemoryMaxBudgetPerReplica() {
        return config.getOptional(
                ConfigOptions.TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA);
    }

    /** Gets the minimum ISR override, or empty to inherit the current server configuration. */
    public Optional<Integer> getMinInSyncReplicas() {
        return config.getOptional(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS);
    }

    /** Gets the log format of the table. */
    public LogFormat getLogFormat() {
        return config.get(ConfigOptions.TABLE_LOG_FORMAT);
    }

    /** Gets the fixed persisted internal key layout of the table. */
    @Internal
    public KvKeyLayout getKvKeyLayout() {
        return config.get(ConfigOptions.TABLE_KV_KEY_LAYOUT);
    }

    /** Gets the fixed internal selection of fields persisted in KV values. */
    @Internal
    public KvValueEncoding getKvValueEncoding() {
        return config.get(ConfigOptions.TABLE_KV_VALUE_ENCODING);
    }

    /** Gets the kv format of the table. */
    public KvFormat getKvFormat() {
        return config.get(ConfigOptions.TABLE_KV_FORMAT);
    }

    /**
     * Gets the kv format version of the table. This is used for backward compatibility when
     * encoding strategy changes. Returns empty if the table was created before the version was
     * introduced (old tables).
     */
    public Optional<Integer> getKvFormatVersion() {
        return config.getOptional(ConfigOptions.TABLE_KV_FORMAT_VERSION);
    }

    /**
     * Gets the physical KV value layout version persisted with the table.
     *
     * <p>The KV format version controls the key encoding strategy, while the value layout version
     * controls the fixed header surrounding the BinaryRow payload in RocksDB. An empty value
     * identifies tables created before value layouts were versioned; those tables use the plain
     * layout.
     */
    public Optional<Integer> getKvValueLayoutVersion() {
        return config.getOptional(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION);
    }

    /**
     * Whether standby replicas are enabled for this primary key table. Returns false for legacy
     * tables that were created before this option was introduced.
     */
    public boolean isStandbyReplicaEnabled() {
        return config.getOptional(ConfigOptions.TABLE_KV_STANDBY_REPLICA_ENABLED).orElse(false);
    }

    /** Gets the log TTL of the table. */
    public long getLogTTLMs() {
        return config.get(ConfigOptions.TABLE_LOG_TTL).toMillis();
    }

    /** Gets the configured row TTL of a primary-key table. */
    public Optional<Duration> getKvTTL() {
        return config.getOptional(ConfigOptions.TABLE_KV_TTL);
    }

    /** Gets the retention used by the KV store for rows or deduplication markers. */
    @Internal
    public Optional<Duration> getKvStateTTL() {
        return hasDedupKeys() ? getDedupTTL() : getKvTTL();
    }

    /** Gets the deduplication key columns in declared order, including partition columns. */
    public List<String> getDedupKeys() {
        return parseDedupKeys(config.getOptional(ConfigOptions.TABLE_DEDUP_KEYS).orElse(null));
    }

    /** Parses deduplication key columns in declared order. */
    @Internal
    public static List<String> parseDedupKeys(@Nullable String value) {
        if (value == null) {
            return Collections.emptyList();
        }
        List<String> parsed = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (String entry : value.split(",", -1)) {
            String column = entry.trim();
            checkArgument(
                    !column.isEmpty(), "table.dedup.keys must not contain blank column names.");
            checkArgument(seen.add(column), "Duplicate deduplication key column '%s'.", column);
            parsed.add(column);
        }
        return Collections.unmodifiableList(parsed);
    }

    /** Returns whether deduplication keys are configured. */
    public boolean hasDedupKeys() {
        return config.contains(ConfigOptions.TABLE_DEDUP_KEYS);
    }

    /** Gets the retention of deduplication keys in a log table. */
    public Optional<Duration> getDedupTTL() {
        return config.getOptional(ConfigOptions.TABLE_DEDUP_TTL);
    }

    /** Gets the optional row-level TTL time column of the table. */
    public Optional<String> getKvTTLTimeColumn() {
        return config.getOptional(ConfigOptions.TABLE_KV_TTL_TIME_COLUMN);
    }

    /** Gets the local segments to retain for tiered log of the table. */
    public int getTieredLogLocalSegments() {
        return config.get(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS);
    }

    /** Gets the TTL of local segments for tiered log. */
    public long getLocalLogTTLMs() {
        return config.getOptional(ConfigOptions.TABLE_LOG_LOCAL_TTL)
                .orElseGet(() -> config.get(ConfigOptions.TABLE_LOG_TTL))
                .toMillis();
    }

    /** Whether the data lake is enabled. */
    public boolean isDataLakeEnabled() {
        return config.get(ConfigOptions.TABLE_DATALAKE_ENABLED);
    }

    /** Gets the target branch, or empty to retain the lake's default behavior. */
    public Optional<String> getDataLakeBranch() {
        return config.getOptional(ConfigOptions.TABLE_DATALAKE_BRANCH);
    }

    /** Whether historical partition access is enabled. */
    public boolean isHistoricalPartitionEnabled() {
        return config.get(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED);
    }

    /** Gets the lookup mode for historical partitions of the table. */
    public LakeLookupMode getHistoricalLookupMode() {
        return config.get(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE);
    }

    /**
     * Return the data lake format of the table. It'll be the datalake format configured in Fluss
     * whiling creating the table. Return empty if no datalake format configured while creating.
     */
    public Optional<DataLakeFormat> getDataLakeFormat() {
        return config.getOptional(ConfigOptions.TABLE_DATALAKE_FORMAT);
    }

    /**
     * Gets the data lake freshness of the table. It defines the maximum amount of time that the
     * datalake table's content should lag behind updates to the Fluss table.
     */
    public Duration getDataLakeFreshness() {
        return config.get(ConfigOptions.TABLE_DATALAKE_FRESHNESS);
    }

    /** Whether auto compaction is enabled. */
    public boolean isDataLakeAutoCompaction() {
        return config.get(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION);
    }

    /** Whether the table has deletion vectors. */
    public boolean isDeletionVectorsEnabled() {
        return config.get(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED);
    }

    /** Whether auto expire snapshot is enabled. */
    public boolean isDataLakeAutoExpireSnapshot() {
        return config.get(ConfigOptions.TABLE_DATALAKE_AUTO_EXPIRE_SNAPSHOT);
    }

    /** Gets the optional merge engine type of the table. */
    public Optional<MergeEngineType> getMergeEngineType() {
        return config.getOptional(ConfigOptions.TABLE_MERGE_ENGINE);
    }

    /** Whether an unchanged upsert should skip the state write and changelog. */
    public boolean isUpsertSkipUnchanged() {
        return config.get(ConfigOptions.TABLE_UPSERT_SKIP_UNCHANGED);
    }

    /**
     * Gets the optional {@link MergeEngineType#VERSIONED} merge engine version column of the table.
     */
    public Optional<String> getMergeEngineVersionColumn() {
        return config.getOptional(ConfigOptions.TABLE_MERGE_ENGINE_VERSION_COLUMN);
    }

    /** Gets the delete behavior of the table. */
    public Optional<DeleteBehavior> getDeleteBehavior() {
        return config.getOptional(ConfigOptions.TABLE_DELETE_BEHAVIOR);
    }

    /**
     * Gets the changelog image mode of the table. The changelog image mode defines what information
     * is included in the changelog for update operations.
     */
    public ChangelogImage getChangelogImage() {
        return config.get(ConfigOptions.TABLE_CHANGELOG_IMAGE);
    }

    /** Gets the Arrow compression type and compression level of the table. */
    public ArrowCompressionInfo getArrowCompressionInfo() {
        return ArrowCompressionInfo.fromConf(config);
    }

    /** Gets the auto partition strategy of the table. */
    public AutoPartitionStrategy getAutoPartitionStrategy() {
        return AutoPartitionStrategy.from(config);
    }

    /** Gets the number of auto-increment IDs cached per segment. */
    public long getAutoIncrementCacheSize() {
        return config.get(ConfigOptions.TABLE_AUTO_INCREMENT_CACHE_SIZE);
    }

    /** Returns the statistics available to writers and query planners. */
    @Internal
    public StatisticsColumnsConfig getEffectiveStatisticsColumns() {
        // Statistics computed before deduplication would include skipped records.
        return hasDedupKeys() ? StatisticsColumnsConfig.disabled() : getStatisticsColumns();
    }

    /** Gets whether statistics collection is configured for the table. */
    public boolean isStatisticsEnabled() {
        return getStatisticsColumns().isEnabled();
    }

    /**
     * Gets the statistics columns configuration of the table.
     *
     * @return a {@link StatisticsColumnsConfig} representing the statistics collection mode:
     *     DISABLED if not configured, ALL if "*", or SPECIFIED with the list of column names.
     */
    public StatisticsColumnsConfig getStatisticsColumns() {
        String columnsStr = config.get(ConfigOptions.TABLE_STATISTICS_COLUMNS);
        if (columnsStr == null) {
            return StatisticsColumnsConfig.disabled();
        }
        if ("*".equals(columnsStr)) {
            return StatisticsColumnsConfig.all();
        }
        List<String> columns =
                Arrays.stream(columnsStr.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toList());
        return StatisticsColumnsConfig.of(columns);
    }
}
