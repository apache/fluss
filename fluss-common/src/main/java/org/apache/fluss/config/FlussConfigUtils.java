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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.fs.FsPath;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Utilities of Fluss {@link ConfigOptions}. */
@Internal
public class FlussConfigUtils {

    public static final Map<String, ConfigOption<?>> TABLE_OPTIONS;
    public static final Map<String, ConfigOption<?>> CLIENT_OPTIONS;
    public static final String SEQUENCE_GROUP_OPTION_PREFIX = "sequence-group.";
    public static final String TABLE_PREFIX = "table.";
    public static final String CLIENT_PREFIX = "client.";
    public static final String CLIENT_SECURITY_PREFIX = "client.security.";

    public static final List<String> ALTERABLE_TABLE_OPTIONS;

    static {
        TABLE_OPTIONS = extractConfigOptions("table.");
        CLIENT_OPTIONS = extractConfigOptions("client.");
        ALTERABLE_TABLE_OPTIONS =
                Arrays.asList(
                        ConfigOptions.TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_ENABLED.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_MIN_SIZE.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_FILE_SIZE.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_COMPRESSION_TYPE.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_GC_ENABLED.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_GC_AGE_CUTOFF.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE.key(),
                        ConfigOptions.TABLE_KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL.key(),
                        ConfigOptions.TABLE_KAFKA_ENABLED.key(),
                        ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE.key(),
                        ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT.key(),
                        ConfigOptions.TABLE_KAFKA_CONVERT_KEY_TYPE.key(),
                        ConfigOptions.TABLE_DATALAKE_ENABLED.key(),
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED.key(),
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE.key(),
                        ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key(),
                        ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key(),
                        ConfigOptions.TABLE_DATALAKE_BRANCH.key(),
                        ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(),
                        ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(),
                        ConfigOptions.TABLE_LOG_TTL.key(),
                        ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS.key(),
                        ConfigOptions.TABLE_LOG_LOCAL_TTL.key(),
                        ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(),
                        ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(),
                        ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.key(),
                        ConfigOptions.TABLE_STATISTICS_COLUMNS.key(),
                        ConfigOptions.TABLE_KV_STANDBY_REPLICA_ENABLED.key());
    }

    /** Returns whether the option configures a sequence group. */
    public static boolean isSequenceGroupOption(String key) {
        return key.startsWith(SEQUENCE_GROUP_OPTION_PREFIX);
    }

    /** Identifies unsupported field-based sequence group options for server-side rejection. */
    public static boolean isLegacySequenceGroupOption(String key) {
        return key.startsWith("fields.")
                && (matchesLegacySequenceGroupSuffix(key, ".sequence-group")
                        || matchesLegacySequenceGroupSuffix(
                                key, ".sequence-group.remove-record-on-delete"));
    }

    private static boolean matchesLegacySequenceGroupSuffix(String key, String suffix) {
        return key.length() > "fields.".length() + suffix.length() && key.endsWith(suffix);
    }

    public static boolean isTableStorageConfig(String key) {
        return key.startsWith(TABLE_PREFIX);
    }

    public static boolean isAlterableTableOption(String key) {
        return ALTERABLE_TABLE_OPTIONS.contains(key);
    }

    /**
     * Returns the default remote data directory from the configuration. Used as a fallback for
     * tables or partitions that do not contain remote data directory metadata.
     *
     * @param conf the Fluss configuration
     * @return the default remote data directory path, never {@code null} if the configuration is
     *     valid (i.e., at least one of {@code remote.data.dir} or {@code remote.data.dirs} is set)
     * @throws IllegalConfigurationException if the configuration is invalid (i.e., both {@code
     *     remote.data.dir} and {@code remote.data.dirs} are unset)
     * @see ConfigOptions#REMOTE_DATA_DIR
     * @see ConfigOptions#REMOTE_DATA_DIRS
     */
    public static String getDefaultRemoteDataDir(Configuration conf) {
        List<String> remoteDataDirs = conf.get(ConfigOptions.REMOTE_DATA_DIRS);
        if (!remoteDataDirs.isEmpty()) {
            return remoteDataDirs.get(0);
        }

        String remoteDataDir = conf.get(ConfigOptions.REMOTE_DATA_DIR);
        if (remoteDataDir == null) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Either %s or %s must be configured.",
                            ConfigOptions.REMOTE_DATA_DIR.key(),
                            ConfigOptions.REMOTE_DATA_DIRS.key()));
        }
        return remoteDataDir;
    }

    @VisibleForTesting
    static Map<String, ConfigOption<?>> extractConfigOptions(String prefix) {
        Map<String, ConfigOption<?>> options = new HashMap<>();
        Field[] fields = ConfigOptions.class.getFields();
        // use Java reflection to collect all options matches the prefix
        for (Field field : fields) {
            if (!ConfigOption.class.isAssignableFrom(field.getType())) {
                continue;
            }
            try {
                ConfigOption<?> configOption = (ConfigOption<?>) field.get(null);
                if (configOption.key().startsWith(prefix)) {
                    options.put(configOption.key(), configOption);
                }
            } catch (IllegalAccessException e) {
                throw new RuntimeException(
                        "Unable to extract ConfigOption fields from ConfigOptions class.", e);
            }
        }
        return options;
    }

    public static void validateCoordinatorConfigs(Configuration conf) {
        validateServerConfigs(conf);
        validMinDuration(conf, ConfigOptions.COORDINATOR_CONTROL_REQUEST_RETRY_BACKOFF, 1);
        validMinDuration(conf, ConfigOptions.COORDINATOR_CONTROL_REQUEST_TIMEOUT, 1);
        validMinValue(conf, ConfigOptions.COORDINATOR_BULKLOAD_MAX_TARGETS, 1);
        validMinDuration(conf, ConfigOptions.COORDINATOR_BULKLOAD_RESULT_RETENTION, 1);
    }

    public static void validateTabletConfigs(Configuration conf) {
        validateServerConfigs(conf);

        Optional<Integer> serverId = conf.getOptional(ConfigOptions.TABLET_SERVER_ID);
        if (!serverId.isPresent()) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Configuration %s must be set.", ConfigOptions.TABLET_SERVER_ID.key()));
        }
        validMinValue(ConfigOptions.TABLET_SERVER_ID, serverId.get(), 0);
        validMinValue(conf, ConfigOptions.KV_DELETION_VECTORS_REBUILD_THREAD_NUM, 1);
    }

    public static void validateRemoteDataDirs(Configuration conf) {
        // Validate remote.data.dirs
        List<String> remoteDataDirs = conf.get(ConfigOptions.REMOTE_DATA_DIRS);
        for (int i = 0; i < remoteDataDirs.size(); i++) {
            String dir = remoteDataDirs.get(i);
            try {
                new FsPath(dir);
            } catch (Exception e) {
                throw new IllegalConfigurationException(
                        String.format(
                                "Invalid remote path for %s at index %d.",
                                ConfigOptions.REMOTE_DATA_DIRS.key(), i),
                        e);
            }
        }

        // Validate remote.data.dirs.strategy
        ConfigOptions.RemoteDataDirStrategy remoteDataDirStrategy =
                conf.get(ConfigOptions.REMOTE_DATA_DIRS_STRATEGY);
        if (remoteDataDirStrategy == ConfigOptions.RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN) {
            List<Integer> weights = conf.get(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS);
            if (!remoteDataDirs.isEmpty()) {
                if (remoteDataDirs.size() != weights.size()) {
                    throw new IllegalConfigurationException(
                            String.format(
                                    "The size of '%s' (%d) must match the size of '%s' (%d) when using WEIGHTED_ROUND_ROBIN strategy.",
                                    ConfigOptions.REMOTE_DATA_DIRS.key(),
                                    remoteDataDirs.size(),
                                    ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS.key(),
                                    weights.size()));
                }

                // Verify that each weight is non-negative and that the total weight is greater than
                // 0.
                long totalWeight = 0;
                for (int i = 0; i < weights.size(); i++) {
                    int weight = weights.get(i);
                    if (weight < 0) {
                        throw new IllegalConfigurationException(
                                String.format(
                                        "All weights in '%s' must be no less than 0, but found %d at index %d.",
                                        ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS.key(), weight, i));
                    }
                    totalWeight += weight;
                }
                if (totalWeight <= 0) {
                    throw new IllegalConfigurationException(
                            String.format(
                                    "The sum of all weights in '%s' must be greater than 0, but the current sum is %d.",
                                    ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS.key(), totalWeight));
                }
            }
        }
    }

    /** Validate common server configs. */
    protected static void validateServerConfigs(Configuration conf) {
        // Validate remote.data.dir and remote.data.dirs
        String remoteDataDir = conf.get(ConfigOptions.REMOTE_DATA_DIR);
        List<String> remoteDataDirs = conf.get(ConfigOptions.REMOTE_DATA_DIRS);
        if (remoteDataDir == null && remoteDataDirs.isEmpty()) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Either %s or %s must be configured.",
                            ConfigOptions.REMOTE_DATA_DIR.key(),
                            ConfigOptions.REMOTE_DATA_DIRS.key()));
        }

        if (remoteDataDir != null) {
            // Must validate that remote.data.dir is a valid FsPath
            try {
                new FsPath(conf.get(ConfigOptions.REMOTE_DATA_DIR));
            } catch (Exception e) {
                throw new IllegalConfigurationException(
                        String.format(
                                "Invalid configuration for %s.",
                                ConfigOptions.REMOTE_DATA_DIR.key()),
                        e);
            }
        }

        validateRemoteDataDirs(conf);

        validMinValue(conf, ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1);
        validMinValue(conf, ConfigOptions.KV_MAX_RETAINED_SNAPSHOTS, 1);
        validMinValue(conf, ConfigOptions.SERVER_IO_POOL_SIZE, 1);
        validMinValue(conf, ConfigOptions.BACKGROUND_THREADS, 1);
        validMinDuration(conf, ConfigOptions.LOG_RETENTION_CHECK_INTERVAL, 1);
        validMinDuration(
                conf,
                ConfigOptions.SERVER_HISTORICAL_PARTITION_LOOKUPER_CACHE_EXPIRE_AFTER_ACCESS,
                1);
        validateHistoricalLookupCacheRatio(conf);

        if (conf.get(ConfigOptions.LOG_SEGMENT_FILE_SIZE).getBytes() > Integer.MAX_VALUE) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid configuration for %s, it must be less than or equal %d bytes.",
                            ConfigOptions.LOG_SEGMENT_FILE_SIZE.key(), Integer.MAX_VALUE));
        }
    }

    private static void validateHistoricalLookupCacheRatio(Configuration conf) {
        double historicalLookupCacheMaxRatio =
                conf.get(ConfigOptions.SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO);
        if (!(historicalLookupCacheMaxRatio > 0.0 && historicalLookupCacheMaxRatio <= 1.0)) {
            throw new IllegalConfigurationException(
                    "Invalid configuration for %s, it must be within (0.0, 1.0].",
                    ConfigOptions.SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO.key());
        }
    }

    private static void validMinValue(
            Configuration conf, ConfigOption<Integer> option, int minValue) {
        validMinValue(option, conf.get(option), minValue);
    }

    private static void validMinValue(ConfigOption<Integer> option, int value, int minValue) {
        if (value < minValue) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid configuration for %s, it must be greater than or equal %d.",
                            option.key(), minValue));
        }
    }

    public static void validateClientConfigs(Configuration conf) {
        validMinValue(conf, ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        validMinDuration(conf, ConfigOptions.CLIENT_CONNECT_TIMEOUT, 1);
    }

    private static void validMinDuration(
            Configuration conf, ConfigOption<Duration> option, long minMillis) {
        long millis = conf.get(option).toMillis();
        if (millis < minMillis) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid configuration for %s, it must be greater than or equal %d ms.",
                            option.key(), minMillis));
        }
    }
}
