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
import org.apache.fluss.annotation.docs.ConfigOverrideDefault;
import org.apache.fluss.compression.ArrowCompressionType;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.utils.ArrayUtils;

import java.lang.reflect.Field;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.config.ConfigBuilder.key;
import static org.apache.fluss.config.ConfigOptions.CompactionStyle.FIFO;
import static org.apache.fluss.config.ConfigOptions.CompactionStyle.LEVEL;
import static org.apache.fluss.config.ConfigOptions.CompactionStyle.NONE;
import static org.apache.fluss.config.ConfigOptions.CompactionStyle.UNIVERSAL;
import static org.apache.fluss.config.ConfigOptions.InfoLogLevel.INFO_LEVEL;
import static org.apache.fluss.config.ConfigOptions.NoKeyAssigner.ROUND_ROBIN;
import static org.apache.fluss.config.ConfigOptions.NoKeyAssigner.STICKY;

/**
 * Config options for Fluss.
 *
 * @since 0.1
 */
@PublicEvolving
public class ConfigOptions {

    public static final String DEFAULT_LISTENER_NAME = "FLUSS";

    public static final int KV_FORMAT_VERSION_2 = 2;
    public static final int CURRENT_KV_FORMAT_VERSION = KV_FORMAT_VERSION_2;

    @Internal
    public static final String[] PARENT_FIRST_LOGGING_PATTERNS =
            new String[] {
                "org.slf4j",
                "org.apache.log4j",
                "org.apache.logging",
                "org.apache.commons.logging",
                "ch.qos.logback"
            };

    // ------------------------------------------------------------------------
    //  ConfigOptions for Fluss Cluster
    // ------------------------------------------------------------------------
    public static final ConfigOption<List<String>> CONFIG_PROVIDERS =
            key("config.providers")
                    .stringType()
                    .asList()
                    .defaultValues()
                    .withDescription(
                            "A comma-separated list of config provider identifiers to enable, e.g. "
                                    + "'directory,env'. Config providers resolve indirection markers of the "
                                    + "form ${provider:[path:]key} in configuration values at load time, so "
                                    + "secrets can be kept out of the configuration file (e.g. in a mounted "
                                    + "Kubernetes Secret or an environment variable). Built-in providers: "
                                    + "'directory' (${directory:/dir:file}, reads the file content), 'env' "
                                    + "(${env:VAR}, reads an environment variable) and 'file' "
                                    + "(${file:/path/to/file.properties:key}, reads a single property). "
                                    + "Providers are configured via config.providers.<identifier>.param.<param> "
                                    + "keys; the filesystem-reading providers require the 'allowed.paths' "
                                    + "parameter restricting which paths they may read.");

    public static final ConfigOption<Integer> DEFAULT_BUCKET_NUMBER =
            key("default.bucket.number")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "The default number of buckets for a table in Fluss cluster. It's "
                                    + "a cluster-level parameter, "
                                    + "and all the tables without specifying bucket number in the cluster will use the value "
                                    + "as the bucket number.");

    public static final ConfigOption<Integer> DEFAULT_REPLICATION_FACTOR =
            key("default.replication.factor")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "The default replication factor for the log of a table in Fluss cluster. It's "
                                    + "a cluster-level parameter, "
                                    + "and all the tables without specifying replication factor in the cluster will use the value "
                                    + "as replication factor.");

    public static final ConfigOption<String> REMOTE_DATA_DIR =
            key("remote.data.dir")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The directory used for storing the kv snapshot data files and remote log for log tiered storage"
                                    + " in a Fluss supported filesystem. "
                                    + "When upgrading to `remote.data.dirs`, please ensure this value is placed as the first entry in the new configuration."
                                    + "For new clusters, it is recommended to use `remote.data.dirs` instead. "
                                    + "If `remote.data.dirs` is configured, this value will be ignored.");

    public static final ConfigOption<List<String>> REMOTE_DATA_DIRS =
            key("remote.data.dirs")
                    .stringType()
                    .asList()
                    .defaultValues()
                    .withDescription(
                            "A comma-separated list of directories in Fluss supported filesystems "
                                    + "for storing the kv snapshot data files and remote log files of tables/partitions. "
                                    + "If configured, when a new table or a new partition is created, "
                                    + "one of the directories from this list will be selected according to the strategy "
                                    + "specified by `remote.data.dirs.strategy` (`ROUND_ROBIN` by default). "
                                    + "If not configured, the system uses `"
                                    + REMOTE_DATA_DIR.key()
                                    + "` as the sole remote data directory for all data.");

    public static final ConfigOption<RemoteDataDirStrategy> REMOTE_DATA_DIRS_STRATEGY =
            key("remote.data.dirs.strategy")
                    .enumType(RemoteDataDirStrategy.class)
                    .defaultValue(RemoteDataDirStrategy.ROUND_ROBIN)
                    .withDescription(
                            String.format(
                                    "The strategy for selecting the remote data directory from `%s`. "
                                            + "The candidate strategies are: %s, the default strategy is %s.\n"
                                            + "%s: this strategy employs a round-robin approach to select one from the available remote directories.\n"
                                            + "%s: this strategy selects one of the available remote directories based on the weights configured in `remote.data.dirs.weights`.",
                                    REMOTE_DATA_DIRS.key(),
                                    Arrays.toString(RemoteDataDirStrategy.values()),
                                    RemoteDataDirStrategy.ROUND_ROBIN,
                                    RemoteDataDirStrategy.ROUND_ROBIN,
                                    RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN));

    public static final ConfigOption<List<Integer>> REMOTE_DATA_DIRS_WEIGHTS =
            key("remote.data.dirs.weights")
                    .intType()
                    .asList()
                    .defaultValues()
                    .withDescription(
                            "When `"
                                    + REMOTE_DATA_DIRS_STRATEGY.key()
                                    + "` is set to `"
                                    + RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN
                                    + "`, specify one non-negative integer for each directory in `"
                                    + REMOTE_DATA_DIRS.key()
                                    + "`, in the same order. At least one weight must be positive. "
                                    + "Directories with zero weight receive no new tables or partitions. "
                                    + "Other strategies ignore this option.");

    public static final ConfigOption<MemorySize> REMOTE_FS_WRITE_BUFFER_SIZE =
            key("remote.fs.write-buffer-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4kb"))
                    .withDescription(
                            "The default size of the write buffer for writing the local files to remote file systems.");

    public static final ConfigOption<List<String>> PLUGIN_ALWAYS_PARENT_FIRST_LOADER_PATTERNS =
            key("plugin.classloader.parent-first-patterns.default")
                    .stringType()
                    .asList()
                    .defaultValues(
                            ArrayUtils.concat(
                                    // TODO: remove core-site after implement fluss hdfs security
                                    // utils
                                    new String[] {
                                        "java.",
                                        "org.apache.fluss.",
                                        "javax.annotation.",
                                        "org.apache.hadoop.",
                                        "core-site",
                                    },
                                    PARENT_FIRST_LOGGING_PATTERNS))
                    .withDescription(
                            "A (semicolon-separated) list of patterns that specifies which classes should always be"
                                    + " resolved through the plugin parent ClassLoader first. A pattern is a simple prefix that is checked "
                                    + " against the fully qualified class name. This setting should generally not be modified. To add another "
                                    + " pattern we recommend to use \"plugin.classloader.parent-first-patterns.additional\" instead.");

    public static final ConfigOption<List<String>>
            PLUGIN_ALWAYS_PARENT_FIRST_LOADER_PATTERNS_ADDITIONAL =
                    key("plugin.classloader.parent-first-patterns.additional")
                            .stringType()
                            .asList()
                            .defaultValues()
                            .withDescription(
                                    "A (semicolon-separated) list of patterns that specifies which classes should always be"
                                            + " resolved through the plugin parent ClassLoader first. A pattern is a simple prefix that is checked "
                                            + " against the fully qualified class name. These patterns are appended to \""
                                            + PLUGIN_ALWAYS_PARENT_FIRST_LOADER_PATTERNS.key()
                                            + "\".");

    public static final ConfigOption<Integer> COORDINATOR_BULKLOAD_MAX_TARGETS =
            key("coordinator.bulkload.max-targets")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "Maximum number of targets in one bulk load transaction. A bulk load target is"
                                    + " an entire non-partitioned table or one selected partition of a partitioned table,"
                                    + " regardless of how many buckets it contains.");

    public static final ConfigOption<Duration> COORDINATOR_BULKLOAD_RESULT_RETENTION =
            key("coordinator.bulkload.result-retention")
                    .durationType()
                    .defaultValue(Duration.ofDays(7))
                    .withDescription(
                            "Minimum retention of terminal BulkLoad results while the table exists.");

    public static final ConfigOption<Duration> AUTO_PARTITION_CHECK_INTERVAL =
            key("auto-partition.check.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The interval of auto partition check. "
                                    + "The default value is 10 minutes.");

    public static final ConfigOption<Duration> COORDINATOR_LIFECYCLE_THROTTLER_INFLIGHT_TIMEOUT =
            key("coordinator.lifecycle-throttler.inflight-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(3))
                    .withDescription(
                            "The timeout for an in-flight drop event in the coordinator's "
                                    + "TableLifecycleThrottler. If a drop event has been admitted "
                                    + "but the corresponding completion callback has not arrived "
                                    + "within this timeout, the throttler abandons tracking of "
                                    + "that drop and continues admitting the next pending drop.");

    public static final ConfigOption<Duration>
            COORDINATOR_LIFECYCLE_THROTTLER_TIMEOUT_CHECK_INTERVAL =
                    key("coordinator.lifecycle-throttler.timeout-check-interval")
                            .durationType()
                            .defaultValue(Duration.ofMinutes(1))
                            .withDescription(
                                    "The periodic interval at which the coordinator's "
                                            + "TableLifecycleThrottler scans in-flight drops for "
                                            + "timeouts.");

    public static final ConfigOption<Duration> COORDINATOR_REBALANCE_TARGET_UNAVAILABLE_TIMEOUT =
            key("coordinator.rebalance.target-unavailable-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(30))
                    .withDescription(
                            "The time after which a timed-out bucket migration is marked FAILED "
                                    + "if its target tablet servers remain unavailable and no "
                                    + "bucket-state progress is observed. Observed progress or all "
                                    + "target servers becoming live resets this timer. Must be at "
                                    + "least 1 ms and fit in a signed 64-bit millisecond value.");

    public static final ConfigOption<Duration> COORDINATOR_REBALANCE_NO_PROGRESS_TIMEOUT =
            key("coordinator.rebalance.no-progress-timeout")
                    .durationType()
                    .defaultValue(Duration.ofHours(24))
                    .withDescription(
                            "The time after which a timed-out bucket migration is marked FAILED "
                                    + "if no bucket-state progress is observed, even when its target "
                                    + "tablet servers are live. Observed progress resets this timer; "
                                    + "this does not limit the total migration duration. Must be at "
                                    + "least 1 ms and fit in a signed 64-bit millisecond value.");

    public static final ConfigOption<Integer> COORDINATOR_REBALANCE_MAX_TRACKED_TIMED_OUT_TASKS =
            key("coordinator.rebalance.max-tracked-timed-out-tasks")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "The maximum number of non-final timed-out bucket migrations tracked "
                                    + "before the coordinator stops admitting new bucket migrations. "
                                    + "Admission resumes when a tracked migration reaches a final "
                                    + "status. This limits concurrent migrations and reconciliation "
                                    + "work on the coordinator and ZooKeeper. Must be at least 1.");

    public static final ConfigOption<Integer> COORDINATOR_REBALANCE_MAX_INFLIGHT_TASKS =
            key("coordinator.rebalance.max-inflight-tasks")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The maximum number of bucket-level rebalance tasks that can be "
                                    + "executed concurrently by the coordinator. A higher value "
                                    + "can speed up rebalance, while a lower value reduces the "
                                    + "number of simultaneous bucket movements. Must be at least "
                                    + "1.");

    public static final ConfigOption<Duration> COORDINATOR_OFFLINE_LEADER_RETRY_DELAY =
            key("coordinator.offline-leader.retry-delay")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "The delay before the coordinator retries offline leaders on live "
                                    + "tablet servers after they are marked offline. This lets a "
                                    + "leader that was rejected because of temporary tablet-server "
                                    + "conditions, such as disk write protection, become electable "
                                    + "again after recovery.");

    public static final ConfigOption<Boolean> LOG_TABLE_ALLOW_CREATION =
            key("allow.create.log.tables")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allow creation of log tables. When set to false, "
                                    + "attempts to create log tables (tables without primary key) will be rejected. "
                                    + "The default value is true.");

    public static final ConfigOption<Boolean> KV_TABLE_ALLOW_CREATION =
            key("allow.create.kv.tables")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allow creation of kv tables (primary key tables). When set to false, "
                                    + "attempts to create kv tables (tables with primary key) will be rejected. "
                                    + "The default value is true.");

    public static final ConfigOption<Integer> MAX_PARTITION_NUM =
            key("max.partition.num")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "Limits the maximum number of partitions that can be created for a partitioned table "
                                    + "to avoid creating too many partitions.");

    public static final ConfigOption<Duration> ACL_NOTIFICATION_EXPIRATION_TIME =
            key("acl.notification.expiration-time")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(15))
                    .withDescription(
                            "The duration for which ACL notifications are valid before they expire. "
                                    + "This configuration determines the time window during which an ACL notification is considered active. "
                                    + "After this duration, the notification will no longer be valid and will be discarded. "
                                    + "The default value is 15 minutes. "
                                    + "This setting is important to ensure that ACL changes are propagated in a timely manner and do not remain active longer than necessary.");

    public static final ConfigOption<Boolean> AUTHORIZER_ENABLED =
            key("authorizer.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Specifies whether to enable the authorization feature. "
                                    + "If enabled, access control is enforced based on the authorization rules defined in the configuration. "
                                    + "If disabled, all operations and resources are accessible to all users.");

    public static final ConfigOption<String> AUTHORIZER_TYPE =
            key("authorizer.type")
                    .stringType()
                    .defaultValue("default")
                    .withDescription(
                            "Specifies the type of authorizer to be used for access control. "
                                    + "This value corresponds to the identifier of the authorization plugin. "
                                    + "The default value is `default`, which indicates the built-in authorizer implementation. "
                                    + "Custom authorizers can be implemented by providing a matching plugin identifier.");

    public static final ConfigOption<String> SUPER_USERS =
            key("super.users")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A semicolon-separated list of superusers who have unrestricted access to all operations and resources. "
                                    + "Note that the delimiter is semicolon since SSL user names may contain comma, "
                                    + "and each super user should be specified in the format `principal_type:principal_name`, e.g., `User:admin;User:bob`. "
                                    + "This configuration is critical for defining administrative privileges in the system.");

    public static final ConfigOption<Boolean> SECURITY_ACL_PRINCIPAL_IGNORE_CASE =
            key("security.acl.principal.ignore-case")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to perform case-insensitive matching on principal name and type "
                                    + "during ACL authorization checks. When set to true, principals "
                                    + "such as 'User:Admin' and 'user:admin' will be treated as the same principal. "
                                    + "Default is false for strict case-sensitive matching.");

    public static final ConfigOption<Integer> MAX_BUCKET_NUM =
            key("max.bucket.num")
                    .intType()
                    .defaultValue(4096)
                    .withDescription(
                            "The maximum number of buckets that can be created for a non-partitioned table "
                                    + "or for each partition of a partitioned table. "
                                    + "The default value is 4096. "
                                    + "This default is capped to reduce the risk that an assignment znode exceeds "
                                    + "ZooKeeper's packet size limit.");

    public static final ConfigOption<MemorySize> KV_LEADER_REPLICA_MEMORY_RESERVED =
            key("kv.leader-replica.memory-reserved")
                    .memoryType()
                    .defaultValue(MemorySize.ZERO)
                    .withDescription(
                            "The estimated memory consumption of each KV leader replica, "
                                    + "used by the CoordinatorServer to calculate the cluster-level "
                                    + "KV leader replica capacity. This value does not reserve or "
                                    + "enforce memory on the tablet server. The default value of 0 "
                                    + "disables memory-based KV leader replica capacity control. "
                                    + "Set a positive value to enable it. When enabled, the recommended "
                                    + "value is 8 MB, based on the measured memory consumption of an "
                                    + "empty KV leader replica.");

    /**
     * The network address and port the server binds to for accepting connections.
     *
     * <p>This specifies the interface and port where the server will listen for incoming requests.
     * The format is {@code listener_name://host:port}, supporting multiple addresses separated by
     * commas.
     *
     * <p>The default value {@code "CLIENT://localhost:9123"} is suitable for local development.
     */
    public static final ConfigOption<String> BIND_LISTENERS =
            key("bind.listeners")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The network address and port to which the server binds for accepting connections. "
                                    + "This defines the interface and port where the server will listen for incoming requests. "
                                    + "The format is `listener_name://host:port`, and multiple addresses can be specified, separated by commas. "
                                    + "Use `0.0.0.0` for the `host` to bind to all available interfaces which is dangerous on production and not suggested for production usage. "
                                    + "The `listener_name` serves as an identifier for the address in the configuration. For example, "
                                    + "`internal.listener.name` specifies the address used for internal server communication. "
                                    + "If multiple addresses are configured, ensure that the `listener_name` values are unique.");

    /**
     * The externally advertised address and port for client connections.
     *
     * <p>This specifies the address other nodes/clients should use to connect to this server. It is
     * required when the bind address ({@link #BIND_LISTENERS}) is not publicly reachable (e.g.,
     * when using {@code localhost} in {@code bind.listeners}). <b>Must be configured in distributed
     * environments</b> to ensure proper cluster discovery. If not explicitly set, the value of
     * {@code bind.listeners} will be used as fallback.
     */
    public static final ConfigOption<String> ADVERTISED_LISTENERS =
            key("advertised.listeners")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The externally advertised address and port for client connections. "
                                    + "Required in distributed environments when the bind address is not publicly reachable. "
                                    + "Format matches `bind.listeners` (listener_name://host:port). "
                                    + "Defaults to the value of `bind.listeners` if not explicitly configured.");

    public static final ConfigOption<String> INTERNAL_LISTENER_NAME =
            key("internal.listener.name")
                    .stringType()
                    .defaultValue(DEFAULT_LISTENER_NAME)
                    .withDescription("The listener for server internal communication.");

    public static final ConfigOption<List<String>> SERVER_SASL_ENABLED_MECHANISMS_CONFIG =
            key("security.sasl.enabled.mechanisms").stringType().asList().noDefaultValue();

    public static final ConfigOption<Integer> SERVER_IO_POOL_SIZE =
            key("server.io-pool.size")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "The size of the IO thread pool to run blocking operations for both coordinator and tablet servers. "
                                    + "This includes discard unnecessary snapshot files, transfer kv snapshot files, "
                                    + "and transfer remote log files. Increase this value if you experience slow IO operations. "
                                    + "The default value is 10.")
                    .withDeprecatedKeys("coordinator.io-pool.size");

    public static final ConfigOption<Integer> SERVER_HISTORICAL_PARTITION_THREAD_POOL_MAX_SIZE =
            key("server.historical-partition.thread-pool.max-size")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "The maximum number of threads used for historical partition operations, such as lake lookups and writes. "
                                    + "Threads are started lazily and released after the keep-alive timeout when idle.");

    public static final ConfigOption<Double>
            SERVER_HISTORICAL_PARTITION_LOOKUP_CACHE_MAX_DISK_RATIO =
                    key("server.historical-partition.lookup-cache.max-disk-ratio")
                            .doubleType()
                            .defaultValue(0.10)
                            .withDescription(
                                    "The maximum fraction of the total capacity of the volume containing the first available data directory allocated to historical partition lookup caches on a TabletServer. "
                                            + "All table lookupers share this capacity, with eviction at file granularity. Historical lookup cache files are stored under that data directory; additional data volumes are not used. "
                                            + "The valid range is (0.0, 1.0].");

    public static final ConfigOption<Duration>
            SERVER_HISTORICAL_PARTITION_LOOKUPER_CACHE_EXPIRE_AFTER_ACCESS =
                    key("server.historical-partition.lookuper-cache.expire-after-access")
                            .durationType()
                            .defaultValue(Duration.ofHours(3))
                            .withDescription(
                                    "The duration after which an idle historical partition table lookuper or an idle lookup file is removed from its cache. "
                                            + "Lookuper and file access times are tracked independently. This setting replaces the Paimon table-level lookup.cache-file-retention option for historical lookups. "
                                            + "Dynamic changes apply to both caches without replacing active lookupers.");

    public static final ConfigOption<Double> SERVER_DATA_DISK_WRITE_LIMIT_RATIO =
            key("server.data-disk.write-limit-ratio")
                    .doubleType()
                    .defaultValue(0.85)
                    .withDescription(
                            "Reject writes when the tablet server data disk usage reaches this ratio. "
                                    + "Writes resume when the usage reaches or drops below "
                                    + "server.data-disk.write-recover-ratio. "
                                    + "Set to 1.0 to disable the disk-usage protection entirely. "
                                    + "The valid range is "
                                    + "(server.data-disk.write-recover-ratio, 1.0]. When lowering "
                                    + "both ratios dynamically, update them in the same request or "
                                    + "lower server.data-disk.write-recover-ratio first.");

    public static final ConfigOption<Double> SERVER_DATA_DISK_WRITE_RECOVER_RATIO =
            key("server.data-disk.write-recover-ratio")
                    .doubleType()
                    .defaultValue(0.80)
                    .withDescription(
                            "Resume writes when the tablet server data disk usage reaches or "
                                    + "drops below this ratio. The valid range is "
                                    + "(0.0, server.data-disk.write-limit-ratio).");

    public static final ConfigOption<Duration> SERVER_DATA_DISK_CHECK_INTERVAL =
            key("server.data-disk.check-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "The interval at which the tablet server samples the local data disk "
                                    + "usage for the write-protection state machine. A shorter interval "
                                    + "narrows the time window during which writes can still flow in "
                                    + "after the disk crosses the limit ratio, at the cost of slightly "
                                    + "more frequent statvfs calls (which are in-memory and cheap). "
                                    + "The default 30s is suitable for typical write workloads.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Coordinator Server
    // ------------------------------------------------------------------------
    /**
     * The config parameter defining the network address to connect to for communication with the
     * coordinator server.
     *
     * <p>If the coordinator server is used as a bootstrap server (discover all the servers in the
     * cluster), the value of this config option should be a static hostname or address.
     *
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#BIND_LISTENERS}
     *     instead, which provides a more flexible configuration for multiple ports.
     */
    @Deprecated
    public static final ConfigOption<String> COORDINATOR_HOST =
            key("coordinator.host")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The config parameter defining the network address to connect to"
                                    + " for communication with the coordinator server."
                                    + " If the coordinator server is used as a bootstrap server"
                                    + " (discover all the servers in the cluster), the value of"
                                    + " this config option should be a static hostname or address."
                                    + "This option is deprecated. Please use bind.listeners instead, which provides a more flexible configuration for multiple ports");

    /**
     * The config parameter defining the network port to connect to for communication with the
     * coordinator server.
     *
     * <p>Like {@link ConfigOptions#COORDINATOR_HOST}, if the coordinator server is used as a
     * bootstrap server (discover all the servers in the cluster), the value of this config option
     * should be a static port. Otherwise, the value can be set to "0" for a dynamic service name
     * resolution. The value accepts a list of ports (“50100,50101”), ranges (“50100-50200”) or a
     * combination of both.
     *
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#BIND_LISTENERS}
     *     instead, which provides a more flexible configuration for multiple ports.
     */
    @Deprecated
    public static final ConfigOption<String> COORDINATOR_PORT =
            key("coordinator.port")
                    .stringType()
                    .defaultValue("9123")
                    .withDescription(
                            "The config parameter defining the network port to connect to"
                                    + " for communication with the coordinator server."
                                    + " Like "
                                    + COORDINATOR_HOST.key()
                                    + ", if the coordinator server is used as a bootstrap server"
                                    + " (discover all the servers in the cluster), the value of"
                                    + " this config option should be a static port. Otherwise,"
                                    + " the value can be set to \"0\" for a dynamic service name"
                                    + " resolution. The value accepts a list of ports"
                                    + " (“50100,50101”), ranges (“50100-50200”) or a combination of both."
                                    + "This option is deprecated. Please use bind.listeners instead, which provides a more flexible configuration for multiple ports");

    /**
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#SERVER_IO_POOL_SIZE}
     *     instead.
     */
    @Deprecated
    public static final ConfigOption<Integer> COORDINATOR_IO_POOL_SIZE =
            key("coordinator.io-pool.size")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "The size of the IO thread pool to run blocking operations for coordinator server. "
                                    + "This includes discard unnecessary snapshot files. "
                                    + "Increase this value if you experience slow unnecessary snapshot files clean. "
                                    + "The default value is 10. "
                                    + "This option is deprecated. Please use server.io-pool.size instead.");

    /**
     * The TTL (time-to-live) for producer offsets. Producer offsets older than this TTL will be
     * automatically cleaned up by the coordinator server.
     */
    public static final ConfigOption<Duration> COORDINATOR_PRODUCER_OFFSETS_TTL =
            key("coordinator.producer-offsets.ttl")
                    .durationType()
                    .defaultValue(Duration.ofHours(24))
                    .withDescription(
                            "The TTL (time-to-live) for producer offsets. "
                                    + "Producer offsets older than this TTL will be automatically cleaned up "
                                    + "by the coordinator server. Default is 24 hours.");

    /** The interval for cleaning up expired producer offsets and orphan files in remote storage. */
    public static final ConfigOption<Duration> COORDINATOR_PRODUCER_OFFSETS_CLEANUP_INTERVAL =
            key("coordinator.producer-offsets.cleanup-interval")
                    .durationType()
                    .defaultValue(Duration.ofHours(1))
                    .withDescription(
                            "The interval for cleaning up expired producer offsets "
                                    + "and orphan files in remote storage. Default is 1 hour.");

    public static final ConfigOption<Duration> COORDINATOR_CONTROL_REQUEST_RETRY_BACKOFF =
            key("coordinator.control-request.retry-backoff")
                    .durationType()
                    .defaultValue(Duration.ofMillis(100))
                    .withDescription(
                            "The backoff duration the coordinator waits before retrying a "
                                    + "control-plane request to a tablet server after a "
                                    + "transient RPC-layer failure.");

    public static final ConfigOption<Duration> COORDINATOR_CONTROL_REQUEST_TIMEOUT =
            key("coordinator.control-request.timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "The timeout the sender thread waits for a response to a "
                                    + "control-plane request before treating it as failed "
                                    + "and retrying.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Tablet Server
    // ------------------------------------------------------------------------
    /**
     * The external address of the network interface where the tablet server is exposed.
     *
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#BIND_LISTENERS}
     *     instead, which provides a more flexible configuration for multiple ports.
     */
    @Deprecated
    public static final ConfigOption<String> TABLET_SERVER_HOST =
            key("tablet-server.host")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The external address of the network interface where the TabletServer is exposed."
                                    + " Because different TabletServer need different values for this option, usually it is specified in an"
                                    + " additional non-shared TabletServer-specific config file."
                                    + "This option is deprecated. Please use bind.listeners instead, which provides a more flexible configuration for multiple ports");

    /**
     * The default network port the tablet server expects incoming IPC connections. The {@code "0"}
     * means that the TabletServer searches for a free port.
     *
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#BIND_LISTENERS}
     *     instead, which provides a more flexible configuration for multiple ports.
     */
    @Deprecated
    public static final ConfigOption<String> TABLET_SERVER_PORT =
            key("tablet-server.port")
                    .stringType()
                    .defaultValue("0")
                    .withDescription(
                            "The external RPC port where the TabletServer is exposed."
                                    + "This option is deprecated. Please use bind.listeners instead, which provides a more flexible configuration for multiple ports");

    public static final ConfigOption<Map<String, String>> SERVER_SECURITY_PROTOCOL_MAP =
            key("security.protocol.map")
                    .mapType()
                    .defaultValue(Collections.emptyMap())
                    .withDescription(
                            "A map defining the authentication protocol for each listener. "
                                    + "The format is `listenerName1:protocol1,listenerName2:protocol2`, e.g., `INTERNAL:PLAINTEXT,CLIENT:GSSAPI`. "
                                    + "Each listener can be associated with a specific authentication protocol. "
                                    + "The built-in protocols are `PLAINTEXT`, `SASL` and `mTLS`. "
                                    + "An `mTLS` listener must be listed in `security.ssl.enabled.listeners` and authenticates clients by their TLS certificate. "
                                    + "Listeners not included in the map will use PLAINTEXT by default, which does not require authentication.");

    public static final ConfigOption<Map<String, String>> SERVER_SASL_CREDENTIALS =
            key("security.sasl.plain.credentials")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "Map of user credentials for SASL/PLAIN authentication in 'username:password' format. "
                                    + "For example: 'admin:admin-secret,bob:bob-secret'. "
                                    + "This is syntactic sugar that auto-generates the JAAS config string.");

    public static final ConfigOption<String> SERVER_SASL_PLAIN_JAAS_CONFIG =
            key("security.sasl.plain.jaas.config")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "JAAS configuration string for server-side SASL/PLAIN authentication. "
                                    + "The value should use PlainLoginModule and define users with "
                                    + "'user_<username>=\"<password>\"' options. This option is generated "
                                    + "from 'security.sasl.plain.credentials' when that credential map is set, "
                                    + "and can also be configured directly for compatibility.");

    // ------------------------------------------------------------------------
    //  Server-side TLS (transport encryption + mTLS) options
    // ------------------------------------------------------------------------

    public static final ConfigOption<List<String>> SERVER_SSL_ENABLED_LISTENERS =
            key("security.ssl.enabled.listeners")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Listener names with TLS enabled, e.g. `CLIENT,INTERNAL`; others "
                                    + "accept plaintext. Requires `security.ssl.keystore.path`, or "
                                    + "`security.ssl.certificate.path` and `security.ssl.key.path`. A "
                                    + "listener whose `security.protocol.map` entry is `mTLS` must "
                                    + "be listed here, since it authenticates by certificate. Names "
                                    + "match exactly: spell and case them as in `bind.listeners` "
                                    + "and `security.protocol.map`, or no listener is selected.");

    public static final ConfigOption<List<String>> SERVER_SSL_ENABLED_PROTOCOLS =
            key("security.ssl.enabled.protocols")
                    .stringType()
                    .asList()
                    .defaultValues("TLSv1.2", "TLSv1.3")
                    .withDescription(
                            "TLS protocols enabled for incoming connections. `TLSv1.2` is kept "
                                    + "by default for JDK 8 builds older than 8u261.");

    public static final ConfigOption<List<String>> SERVER_SSL_CIPHER_SUITES =
            key("security.ssl.cipher.suites")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "Cipher suites enabled for TLS connections. Empty uses the provider "
                                    + "defaults.");

    public static final ConfigOption<String> SERVER_SSL_KEYSTORE_PATH =
            key("security.ssl.keystore.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Keystore file with the server certificate and key. Required with "
                                    + "`security.ssl.enabled.listeners`, unless "
                                    + "`security.ssl.certificate.path` and "
                                    + "`security.ssl.key.path` are set.");

    public static final ConfigOption<Password> SERVER_SSL_KEYSTORE_PASSWORD =
            key("security.ssl.keystore.password")
                    .passwordType()
                    .noDefaultValue()
                    .withDescription("The password to access the server keystore.");

    public static final ConfigOption<String> SERVER_SSL_KEYSTORE_TYPE =
            key("security.ssl.keystore.type")
                    .stringType()
                    .defaultValue("JKS")
                    .withDescription("Format of the server keystore: `JKS` or `PKCS12`.");

    public static final ConfigOption<Password> SERVER_SSL_KEY_PASSWORD =
            key("security.ssl.key.password")
                    .passwordType()
                    .noDefaultValue()
                    .withDescription(
                            "Password of the server private key. Defaults to "
                                    + "`security.ssl.keystore.password`.");

    public static final ConfigOption<String> SERVER_SSL_TRUSTSTORE_PATH =
            key("security.ssl.truststore.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Truststore file holding the certificates the server trusts. Required "
                                    + "for `mTLS` listeners, to validate client certificates, "
                                    + "unless `security.ssl.ca.path` is set.");

    public static final ConfigOption<Password> SERVER_SSL_TRUSTSTORE_PASSWORD =
            key("security.ssl.truststore.password")
                    .passwordType()
                    .noDefaultValue()
                    .withDescription("The password to access the server truststore.");

    public static final ConfigOption<String> SERVER_SSL_TRUSTSTORE_TYPE =
            key("security.ssl.truststore.type")
                    .stringType()
                    .defaultValue("JKS")
                    .withDescription("Format of the server truststore: `JKS` or `PKCS12`.");

    public static final ConfigOption<String> SERVER_SSL_CERTIFICATE_PATH =
            key("security.ssl.certificate.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "PEM file with the server certificate chain. Set together with "
                                    + "`security.ssl.key.path`.");

    public static final ConfigOption<String> SERVER_SSL_KEY_PATH =
            key("security.ssl.key.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "PEM file with the private key of `security.ssl.certificate.path`, as "
                                    + "an unencrypted RSA or EC key in PKCS#8 format "
                                    + "(`BEGIN PRIVATE KEY`).");

    public static final ConfigOption<String> SERVER_SSL_CA_PATH =
            key("security.ssl.ca.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("PEM file with the CA certificates the server trusts.");

    public static final ConfigOption<String> SERVER_SSL_PRINCIPAL_MAPPING_RULES =
            key("security.ssl.principal.mapping.rules")
                    .stringType()
                    .defaultValue("DEFAULT")
                    .withDescription(
                            "Rules that map the distinguished name of a client certificate, in "
                                    + "RFC 2253 form, to the principal name of an `mTLS` listener. "
                                    + "`DEFAULT` keeps the full distinguished name.");

    public static final ConfigOption<Duration> SERVER_SSL_RELOAD_INTERVAL =
            key("security.ssl.reload.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The interval to check the key and trust files of the "
                                    + "server for changes. A changed file is loaded for new "
                                    + "connections; open connections keep their session. `0 ms` "
                                    + "disables the periodic check.");

    public static final ConfigOption<Integer> TABLET_SERVER_ID =
            key("tablet-server.id")
                    .intType()
                    .noDefaultValue()
                    .withDescription("The id for the tablet server.");

    public static final ConfigOption<String> TABLET_SERVER_RACK =
            key("tablet-server.rack")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The rack for the tabletServer. This will be used in rack aware bucket assignment "
                                    + "for fault tolerance. Examples: `RACK1`, `cn-hangzhou-server10`");

    public static final ConfigOption<String> TABLET_SERVER_SOFTWARE_VERSION =
            key("tablet-server.software-version")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The software version this tablet server reports in Admin.describeCluster(). "
                                    + "If unset or blank, the server uses the Implementation-Version "
                                    + "from its JAR manifest. If neither is available, the version is omitted.");

    public static final ConfigOption<Double> TABLET_SERVER_ADVERTISED_RESOURCE_CPU_CORES =
            key("tablet-server.advertised-resource.cpu-cores")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription(
                            "The CPU capacity, in cores, that this tablet server advertises to the "
                                    + "CoordinatorServer for resource reporting. This option does not limit "
                                    + "CPU usage or configure a cgroup CPU quota. If not configured, the tablet "
                                    + "server detects the value from cgroup CPU quota or the JVM runtime.");

    public static final ConfigOption<MemorySize> TABLET_SERVER_ADVERTISED_RESOURCE_MEMORY_SIZE =
            key("tablet-server.advertised-resource.memory-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "The memory capacity that this tablet server advertises to the CoordinatorServer "
                                    + "for resource reporting and cluster-level KV leader replica capacity "
                                    + "estimation. This option does not configure JVM heap size, reserve memory, "
                                    + "or enforce a process or container memory limit. It represents total usable "
                                    + "capacity, not current memory usage or free memory. If not configured, the "
                                    + "tablet server detects the value from cgroup or operating system information.");

    public static final ConfigOption<String> DATA_DIR =
            key("data.dir")
                    .stringType()
                    .defaultValue("/tmp/fluss-data")
                    .withDescription(
                            "This configuration controls the directory where fluss will store its data. "
                                    + "The default value is /tmp/fluss-data");

    public static final ConfigOption<List<String>> DATA_DIRS =
            key("data.dirs")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "A comma-separated list of local directories used by TabletServer to store "
                                    + "local log, kv, checkpoints, and other node-local files. "
                                    + "If configured, this option takes precedence over `"
                                    + DATA_DIR.key()
                                    + "`. If not configured, `"
                                    + DATA_DIR.key()
                                    + "` is used as the only local data directory.");

    public static final ConfigOption<Duration> WRITER_ID_EXPIRATION_TIME =
            key("server.writer-id.expiration-time")
                    .durationType()
                    .defaultValue(Duration.ofDays(1))
                    .withDescription(
                            "The time that the tablet server will wait without receiving any write request from "
                                    + "a client before expiring the related status. The default value is 1 day.");

    public static final ConfigOption<Duration> WRITER_ID_EXPIRATION_CHECK_INTERVAL =
            key("server.writer-id.expiration-check-interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The interval at which to remove writer ids that have expired due to "
                                    + WRITER_ID_EXPIRATION_TIME.key()
                                    + " passing. The default value is 10 minutes.");

    public static final ConfigOption<Duration> KV_SCANNER_TTL =
            key("kv.scanner.ttl")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The time-to-live for an idle KV scanner session on the server. A scanner that has not "
                                    + "received a request within this duration will be automatically expired and its "
                                    + "resources released. The default value is 10 minutes.");

    public static final ConfigOption<Duration> KV_SCANNER_EXPIRATION_INTERVAL =
            key("kv.scanner.expiration-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "How often the TTL evictor runs to close idle scanner sessions. "
                                    + "The default value is 30 seconds.");

    public static final ConfigOption<Integer> KV_SCANNER_MAX_PER_BUCKET =
            key("kv.scanner.max-per-bucket")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "Maximum number of concurrent scanner sessions per bucket. "
                                    + "Exceeding this limit returns TOO_MANY_SCANNERS. "
                                    + "The default value is 8.");

    public static final ConfigOption<Integer> KV_SCANNER_MAX_PER_SERVER =
            key("kv.scanner.max-per-server")
                    .intType()
                    .defaultValue(200)
                    .withDescription(
                            "Maximum number of concurrent scanner sessions per tablet server. "
                                    + "Exceeding this limit returns TOO_MANY_SCANNERS. "
                                    + "The default value is 200.");

    public static final ConfigOption<MemorySize> KV_SCANNER_MAX_BATCH_SIZE =
            key("kv.scanner.max-batch-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("10mb"))
                    .withDescription(
                            "Server-side cap on the per-batch payload size for KV full-scan responses. "
                                    + "The effective batch size is min(client-requested batch_size_bytes, "
                                    + "this value). Protects the tablet server from out-of-memory if a "
                                    + "client passes an excessively large batch size. The default value is 10mb.");

    /** Concurrent source read and build cycles per TabletServer. */
    public static final ConfigOption<Integer> INDEX_REPLICATION_READER_THREADS =
            key("index.replication.reader.threads")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "Number of reader workers and maximum concurrent source read/build cycles per TabletServer. Must be positive.");

    /** Soft WAL read target for each index replication cycle. */
    public static final ConfigOption<MemorySize> INDEX_REPLICATION_SOURCE_MAX_BYTES =
            key("index.replication.source.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("8mb"))
                    .withDescription(
                            "The target number of bytes to read from a source bucket's committed WAL in each index replication cycle. The first complete WAL batch is always included, even if it exceeds this target. Valid values range from 1 to 2147483647 bytes.");

    /** Workers dispatching encoded index batches. */
    public static final ConfigOption<Integer> INDEX_REPLICATION_SENDER_THREADS =
            key("index.replication.sender.threads")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "Number of workers dispatching ready PutIndex batches per TabletServer. Must be positive.");

    /** Soft aggregation target for a PutIndex request. */
    public static final ConfigOption<MemorySize> INDEX_REPLICATION_REQUEST_TARGET_BYTES =
            key("index.replication.request.target-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1mb"))
                    .withDescription(
                            "Positive soft payload target when combining ready batches into a single PutIndex RPC.");

    /** Hard node-wide limit for retained payload pages. */
    public static final ConfigOption<MemorySize> INDEX_REPLICATION_BUFFER_MAX_BYTES =
            key("index.replication.buffer.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("128mb"))
                    .withDescription(
                            "Hard budget for encoded pages under construction, queued or in flight on a TabletServer. Must be at least 4096 bytes (one page).");

    /** Upper bound on exponential replication retry delays. */
    public static final ConfigOption<Duration> INDEX_REPLICATION_RETRY_BACKOFF_MAX =
            key("index.replication.retry-backoff-max")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription(
                            "Maximum retry delay (100 to 2147483647 ms). Delays double from 100 ms with 20% jitter. A maximum of 100 ms gives a fixed delay without jitter.");

    public static final ConfigOption<Integer> TABLET_SERVER_CONTROLLED_SHUTDOWN_MAX_RETRIES =
            key("tablet-server.controlled-shutdown.max-retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The maximum number of retries for controlled shutdown of the tablet server. "
                                    + "During controlled shutdown, the tablet server attempts to transfer leadership "
                                    + "of its buckets to other servers. If the transfer fails, it will retry up to "
                                    + "this number of times before proceeding with shutdown. The default value is 3.");

    public static final ConfigOption<Duration> TABLET_SERVER_CONTROLLED_SHUTDOWN_RETRY_INTERVAL =
            key("tablet-server.controlled-shutdown.retry-interval")
                    .durationType()
                    .defaultValue(Duration.ofMillis(1000))
                    .withDescription(
                            "The interval between retries during controlled shutdown of the tablet server. "
                                    + "When controlled shutdown fails to transfer bucket leadership, the tablet server "
                                    + "will wait for this duration before attempting the next retry. "
                                    + "The default value is 1000 milliseconds (1 second).");

    public static final ConfigOption<Integer> BACKGROUND_THREADS =
            key("server.background.threads")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "The number of threads to use for various background processing tasks.");

    public static final ConfigOption<MemorySize> SERVER_BUFFER_MEMORY_SIZE =
            key("server.buffer.memory-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("256mb"))
                    .withDescription(
                            "The total bytes of memory the server can use, e.g, buffer write-ahead-log rows.");

    public static final ConfigOption<MemorySize> SERVER_BUFFER_PAGE_SIZE =
            key("server.buffer.page-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("128kb"))
                    .withDescription(
                            "Size of every page in memory buffers (`"
                                    + SERVER_BUFFER_MEMORY_SIZE.key()
                                    + "`).");

    public static final ConfigOption<MemorySize> SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE =
            key("server.buffer.per-request-memory-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription(
                            "The minimum number of bytes that will be allocated by the writer rounded down to the closes multiple of "
                                    + SERVER_BUFFER_PAGE_SIZE.key()
                                    + "It must be greater than or equal to "
                                    + SERVER_BUFFER_PAGE_SIZE.key()
                                    + ". "
                                    + "This option allows to allocate memory in batches to have better CPU-cached friendliness due to contiguous segments.");

    public static final ConfigOption<Duration> SERVER_BUFFER_POOL_WAIT_TIMEOUT =
            key("server.buffer.wait-timeout")
                    .durationType()
                    .defaultValue(Duration.ofNanos(Long.MAX_VALUE))
                    .withDescription(
                            "Defines how long the buffer pool will block when waiting for segments to become available.");

    // ------------------------------------------------------------------
    // ZooKeeper Settings
    // ------------------------------------------------------------------

    /** The ZooKeeper address to use, when running Fluss with ZooKeeper. */
    public static final ConfigOption<String> ZOOKEEPER_ADDRESS =
            key("zookeeper.address")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The ZooKeeper address to use, when running Fluss with ZooKeeper.");

    /** The root path under which Fluss stores its entries in ZooKeeper. */
    public static final ConfigOption<String> ZOOKEEPER_ROOT =
            key("zookeeper.path.root")
                    .stringType()
                    .defaultValue("/fluss")
                    .withDescription(
                            "The root path under which Fluss stores its entries in ZooKeeper.");

    // ------------------------------------------------------------------------
    //  ZooKeeper Client Settings
    // ------------------------------------------------------------------------
    public static final ConfigOption<Integer> ZOOKEEPER_MAX_INFLIGHT_REQUESTS =
            key("zookeeper.client.max-inflight-requests")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "The maximum number of unacknowledged requests the client will send to ZooKeeper before blocking.");

    public static final ConfigOption<Duration> ZOOKEEPER_SESSION_TIMEOUT =
            key("zookeeper.client.session-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMillis(60_000L))
                    .withDeprecatedKeys("recovery.zookeeper.client.session-timeout")
                    .withDescription("Defines the session timeout for the ZooKeeper session.");

    public static final ConfigOption<Duration> ZOOKEEPER_CONNECTION_TIMEOUT =
            key("zookeeper.client.connection-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMillis(15_000L))
                    .withDeprecatedKeys("recovery.zookeeper.client.connection-timeout")
                    .withDescription("Defines the connection timeout for ZooKeeper.");

    public static final ConfigOption<Duration> ZOOKEEPER_RETRY_WAIT =
            key("zookeeper.client.retry-wait")
                    .durationType()
                    .defaultValue(Duration.ofMillis(5_000L))
                    .withDeprecatedKeys("recovery.zookeeper.client.retry-wait")
                    .withDescription("Defines the pause between consecutive retries.");

    public static final ConfigOption<Integer> ZOOKEEPER_MAX_RETRY_ATTEMPTS =
            key("zookeeper.client.max-retry-attempts")
                    .intType()
                    .defaultValue(3)
                    .withDeprecatedKeys("recovery.zookeeper.client.max-retry-attempts")
                    .withDescription(
                            "Defines the number of connection retries before the client gives up.");

    public static final ConfigOption<Boolean> ZOOKEEPER_TOLERATE_SUSPENDED_CONNECTIONS =
            key("zookeeper.client.tolerate-suspended-connections")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Defines whether a suspended ZooKeeper connection will be treated as an error that causes the leader "
                                    + "information to be invalidated or not. In case you set this option to %s, Fluss will wait until a "
                                    + "ZooKeeper connection is marked as lost before it revokes the leadership of components. This has the "
                                    + "effect that Fluss is more resilient against temporary connection instabilities at the cost of running "
                                    + "more likely into timing issues with ZooKeeper.");

    public static final ConfigOption<Boolean> ZOOKEEPER_ENSEMBLE_TRACKING =
            key("zookeeper.client.ensemble-tracker")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Defines whether Curator should enable ensemble tracker. This can be useful in certain scenarios "
                                    + "in which CuratorFramework is accessing to ZK clusters via load balancer or Virtual IPs. "
                                    + "Default Curator EnsembleTracking logic watches CuratorEventType.GET_CONFIG events and "
                                    + "changes ZooKeeper connection string. It is not desired behaviour when ZooKeeper is running under the Virtual IPs. "
                                    + "Under certain configurations EnsembleTracking can lead to setting of ZooKeeper connection string "
                                    + "with unresolvable hostnames.");

    public static final ConfigOption<String> ZOOKEEPER_CONFIG_PATH =
            key("zookeeper.client.config-path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The file path from which the ZooKeeper client reads its configuration. "
                                    + "This allows each ZooKeeper client instance to load its own configuration file, "
                                    + "instead of relying on shared JVM-level environment settings. "
                                    + "This enables fine-grained control over ZooKeeper client behavior.");

    public static final ConfigOption<Integer> ZOOKEEPER_MAX_BUFFER_SIZE =
            key("zookeeper.client.max-buffer-size")
                    .intType()
                    .defaultValue(100 * 1024 * 1024) // 100MB
                    .withDescription(
                            "The maximum buffer size (in bytes) for ZooKeeper client. "
                                    + "This corresponds to the jute.maxbuffer property. "
                                    + "Default is 100MB to match the RPC frame length limit.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Log
    // ------------------------------------------------------------------------

    public static final ConfigOption<MemorySize> LOG_SEGMENT_FILE_SIZE =
            key("log.segment.file-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1024m"))
                    .withDescription(
                            "This configuration controls the segment file size for the log. "
                                    + "Retention and cleaning is always done a file at a time so a "
                                    + "larger segment size means fewer files but less granular control over retention.");

    public static final ConfigOption<MemorySize> LOG_INDEX_FILE_SIZE =
            key("log.index.file-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("10m"))
                    .withDescription(
                            "This configuration controls the size of the index that maps offsets to file positions. "
                                    + "We preallocate this index file and shrink it only after log rolls. You generally "
                                    + "should not need to change this setting.");

    public static final ConfigOption<MemorySize> LOG_INDEX_INTERVAL_SIZE =
            key("log.index.interval-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4k"))
                    .withDescription(
                            "This setting controls how frequently fluss adds an index entry to its offset index. "
                                    + "The default setting ensures that we index a message roughly every 4096 bytes. "
                                    + "More indexing allows reads to jump closer to the exact position in the log but "
                                    + "makes the index larger. You probably don't need to change this.");

    public static final ConfigOption<Boolean> LOG_FILE_PREALLOCATE =
            key("log.file-preallocate")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "True if we should preallocate the file on disk when creating a new log segment.");

    public static final ConfigOption<Long> LOG_FLUSH_INTERVAL_MESSAGES =
            key("log.flush.interval-messages")
                    .longType()
                    .defaultValue(Long.MAX_VALUE)
                    .withDescription(
                            "This setting allows specifying an interval at which we will force a "
                                    + "fsync of data written to the log. For example if this was set to 1, "
                                    + "we would fsync after every message; if it were 5 we would fsync after every "
                                    + "five messages.");

    public static final ConfigOption<Duration> LOG_FLUSH_OFFSET_CHECKPOINT_INTERVAL =
            key("log.flush.offset.checkpoint-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(60))
                    .withDescription(
                            "The frequency with which we update the persistent record of the last "
                                    + "flush which acts as the log recovery point. The default "
                                    + "setting is 60 seconds.");

    public static final ConfigOption<Duration> LOG_RETENTION_CHECK_INTERVAL =
            key("log.retention.check-interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The frequency with which the log manager checks whether local log "
                                    + "segments are eligible for TTL cleanup. The value must be "
                                    + "greater than 0.");

    public static final ConfigOption<Boolean> LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED =
            key("log.retention.roll-active-segment.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to roll a non-empty active log segment after it has expired "
                                    + "according to the effective local cleanup TTL and the high "
                                    + "watermark has reached the log end offset. Enabled by default.");

    public static final ConfigOption<Duration> LOG_REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL =
            key("log.replica.high-watermark.checkpoint-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription(
                            "The frequency with which the high watermark is saved out to disk. "
                                    + "The default setting is 5 seconds.");

    public static final ConfigOption<Duration> LOG_REPLICA_MAX_LAG_TIME =
            key("log.replica.max-lag-time")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "If a follower replica hasn't sent any fetch log requests or hasn't "
                                    + "consumed up the leaders log end offset for at least this time, "
                                    + "the leader will remove the follower replica form isr");

    public static final ConfigOption<Integer> LOG_REPLICA_WRITE_OPERATION_PURGE_NUMBER =
            key("log.replica.write-operation-purge-number")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "The purge number (in number of requests) of the write operation manager, "
                                    + "the default value is 1000.");

    public static final ConfigOption<Integer> LOG_REPLICA_FETCH_OPERATION_PURGE_NUMBER =
            key("log.replica.fetch-operation-purge-number")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "The purge number (in number of requests) of the fetch log operation manager, "
                                    + "the default value is 1000.");

    public static final ConfigOption<Integer> LOG_REPLICA_FETCHER_NUMBER =
            key("log.replica.fetcher-number")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "Number of fetcher threads used to replicate log records from each source tablet server. "
                                    + "The total number of fetchers on each tablet server is bound by this parameter"
                                    + " multiplied by the number of tablet servers in the cluster. Increasing this "
                                    + "value can increase the degree of I/O parallelism in the follower and leader "
                                    + "tablet server at the cost of higher CPU and memory utilization.");

    public static final ConfigOption<Duration> LOG_REPLICA_FETCH_BACKOFF_INTERVAL =
            key("log.replica.fetch.backoff-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription("The amount of time to sleep when fetch bucket error occurs.")
                    .withFallbackKeys("log.replica.fetch-backoff-interval");

    public static final ConfigOption<MemorySize> LOG_REPLICA_FETCH_MAX_BYTES =
            key("log.replica.fetch.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription(
                            "The maximum amount of data the server should return for a fetch request from follower. "
                                    + "Records are fetched in batches, and if the first record batch in the first "
                                    + "non-empty bucket of the fetch is larger than this value, the record batch "
                                    + "will still be returned to ensure that the fetch can make progress. As such, "
                                    + "this is not a absolute maximum. Note that the fetcher performs multiple fetches "
                                    + "in parallel.")
                    .withDeprecatedKeys("log.fetch.max-bytes");

    public static final ConfigOption<MemorySize> LOG_REPLICA_FETCH_MAX_BYTES_FOR_BUCKET =
            key("log.replica.fetch.max-bytes-for-bucket")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1mb"))
                    .withDescription(
                            "The maximum amount of data the server should return for a table bucket in fetch request "
                                    + "from follower. Records are fetched in batches, the max bytes size is "
                                    + "config by this option.")
                    .withDeprecatedKeys("log.fetch.max-bytes-for-bucket");

    public static final ConfigOption<Duration> LOG_REPLICA_FETCH_WAIT_MAX_TIME =
            key("log.replica.fetch.wait-max-time")
                    .durationType()
                    .defaultValue(Duration.ofMillis(500))
                    .withDescription(
                            "The maximum time to wait for enough bytes to be available for a fetch log request "
                                    + "from follower to response. This value should always be less than the "
                                    + "`log.replica.max-lag-time` at all times to prevent frequent shrinking of ISR for "
                                    + "low throughput tables");

    public static final ConfigOption<MemorySize> LOG_REPLICA_FETCH_MIN_BYTES =
            key("log.replica.fetch.min-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1b"))
                    .withDescription(
                            "The minimum bytes expected for each fetch log request from follower to response. "
                                    + "If not enough bytes, wait up to "
                                    + LOG_REPLICA_FETCH_WAIT_MAX_TIME.key()
                                    + " time to return.");

    public static final ConfigOption<Integer> LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER =
            key("log.replica.min-in-sync-replicas-number")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "When a writer set `client.writer.acks` to all (-1), this configuration specifies the "
                                    + "minimum number of replicas that must acknowledge a write for "
                                    + "the write to be considered successful. If this minimum cannot be met, "
                                    + "then the writer will raise an exception (NotEnoughReplicas). "
                                    + "when used together, this config and `client.writer.acks` allow you to "
                                    + "enforce greater durability guarantees. A typical scenario would be "
                                    + "to create a table with a replication factor of 3. set this conf to 2, and "
                                    + "write with acks = -1. This will ensure that the writer raises an "
                                    + "exception if a majority of replicas don't receive a write.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Log tiered storage
    // ------------------------------------------------------------------------

    public static final ConfigOption<Duration> REMOTE_LOG_TASK_INTERVAL_DURATION =
            key("remote.log.task-interval-duration")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1))
                    .withDescription(
                            "Interval at which remote log manager runs the scheduled tasks like "
                                    + "copy segments, clean up remote log segments, delete local log segments etc. "
                                    + "If the value is set to 0, it means that the remote log storage is disabled.");

    public static final ConfigOption<Integer> REMOTE_LOG_TASK_MAX_UPLOAD_SEGMENTS =
            key("remote.log.task-max-upload-segments")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "The maximum number of log segments to upload to remote storage per "
                                    + "tiering task execution. This limits the upload batch size to "
                                    + "prevent overwhelming the remote storage when there is a large "
                                    + "backlog of segments to upload.");

    public static final ConfigOption<MemorySize> REMOTE_LOG_INDEX_FILE_CACHE_SIZE =
            key("remote.log.index-file-cache-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1gb"))
                    .withDescription(
                            "The size of the space allocated per local data directory to store "
                                    + "index files fetched from remote storage in the local storage.");

    public static final ConfigOption<Integer> REMOTE_LOG_MANAGER_THREAD_POOL_SIZE =
            key("remote.log-manager.thread-pool-size")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Size of the thread pool used in scheduling tasks to copy segments, "
                                    + "fetch remote log indexes and clean up remote log segments.");

    /**
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#SERVER_IO_POOL_SIZE}
     *     instead.
     */
    @Deprecated
    public static final ConfigOption<Integer> REMOTE_LOG_DATA_TRANSFER_THREAD_NUM =
            key("remote.log.data-transfer-thread-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The number of threads the server uses to transfer (download and upload) "
                                    + "remote log file can be  data file, index file and remote log metadata file. "
                                    + "This option is deprecated. Please use server.io-pool.size instead.");

    // ------------------------------------------------------------------------
    //  Netty Settings
    // ------------------------------------------------------------------------

    public static final ConfigOption<Integer> NETTY_SERVER_NUM_NETWORK_THREADS =
            key("netty.server.num-network-threads")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The number of network threads per listener resource group for receiving "
                                    + "requests and sending responses. When the server binds both the "
                                    + "listener selected by internal.listener.name and external listeners, "
                                    + "the internal listener uses a dedicated group and all external "
                                    + "listeners share another group. Otherwise, all listeners share "
                                    + "one group.");

    public static final ConfigOption<Integer> NETTY_SERVER_NUM_WORKER_THREADS =
            key("netty.server.num-worker-threads")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "The number of worker threads per listener resource group for processing "
                                    + "requests, which may include disk and remote I/O. When the server "
                                    + "binds both the listener selected by internal.listener.name and "
                                    + "external listeners, the internal listener uses a dedicated group "
                                    + "and all external listeners share another group. Otherwise, all "
                                    + "listeners share one group.");

    public static final ConfigOption<Integer> NETTY_SERVER_MAX_QUEUED_REQUESTS =
            key("netty.server.max-queued-requests")
                    .intType()
                    .defaultValue(500)
                    .withDescription(
                            "The soft backpressure threshold for queued requests shared by all workers "
                                    + "in a listener resource group. At or above this threshold, connections "
                                    + "that enqueue requests pause socket reads until capacity becomes "
                                    + "available. Already decoded frames and other readable connections "
                                    + "can temporarily push the queue above the threshold. "
                                    + "A separate internal listener has its own threshold. All external "
                                    + "listeners share one threshold.");

    public static final ConfigOption<Integer> NETTY_SERVER_MAX_QUEUED_HISTORICAL_REQUESTS =
            key("netty.server.max-queued-historical-requests")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "The maximum number of in-flight historical partition operations, including running and queued lookups and writes, before throttling new operations.");

    public static final ConfigOption<MemorySize> NETTY_SERVER_MAX_REQUEST_SIZE =
            key("netty.server.max-request-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("100mb"))
                    .withDescription(
                            "The maximum size of a single request that the server can receive. "
                                    + "This limits the maximum frame length at the Netty pipeline level "
                                    + "to protect the server from malicious clients sending oversized requests "
                                    + "that could exhaust server memory.");

    public static final ConfigOption<Duration> NETTY_CONNECTION_MAX_IDLE_TIME =
            key("netty.connection.max-idle-time")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "Close idle connections after the given time specified by this config.");

    public static final ConfigOption<Integer> NETTY_CLIENT_NUM_NETWORK_THREADS =
            key("netty.client.num-network-threads")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The number of threads that the client uses for sending requests to the "
                                    + "network and receiving responses from network. The default value is 4");

    public static final ConfigOption<Boolean> NETTY_CLIENT_ALLOCATOR_HEAP_BUFFER_FIRST =
            key("netty.client.allocator.heap-buffer-first")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to allocate heap buffer first for the netty client. "
                                    + "If set to false, direct buffer will be used first, "
                                    + "which requires sufficient off-heap memory to be available. "
                                    + "By default, inner clients (server-to-server) use false "
                                    + "and non-inner clients (external) use true.");

    // ------------------------------------------------------------------------
    //  Client Settings
    // ------------------------------------------------------------------------

    public static final ConfigOption<String> CLIENT_ID =
            key("client.id")
                    .stringType()
                    .defaultValue("")
                    .withDescription(
                            "An id string to pass to the server when making requests. The purpose of this is "
                                    + "to be able to track the source of requests beyond just ip/port by allowing "
                                    + "a logical application name to be included in server-side request logging.");

    public static final ConfigOption<Boolean> CLIENT_ARROW_USE_DIRECT_MEMORY =
            key("client.arrow.use-direct-memory")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to allocate client Arrow buffers through Netty direct buffers. "
                                    + "Applies to Arrow reads and writes. By default, native memory is "
                                    + "allocated through Unsafe, without JVM or Netty direct-memory "
                                    + "accounting. Both modes use off-heap memory and reuse chunks. "
                                    + "When enabled, allocations are subject to the applicable JVM or "
                                    + "Netty direct-memory limit, including cached chunks.");

    public static final ConfigOption<Duration> CLIENT_CONNECT_TIMEOUT =
            key("client.connect-timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(15))
                    .withDescription(
                            "The Netty client connect timeout. With TLS enabled, this option is also used "
                                    + "for the TLS handshake timeout.");

    public static final ConfigOption<List<String>> BOOTSTRAP_SERVERS =
            key("bootstrap.servers")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "A list of host/port pairs to use for establishing the initial connection to the Fluss cluster. "
                                    + "The list should be in the form host1:port1,host2:port2,.... "
                                    + "Since these servers are just used for the initial connection to discover the full cluster membership (which may change dynamically), "
                                    + "this list need not contain the full set of servers (you may want more than one, though, in case a server is down) ");

    public static final ConfigOption<MemorySize> CLIENT_WRITER_BUFFER_MEMORY_SIZE =
            key("client.writer.buffer.memory-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("64mb"))
                    .withDescription(
                            "The total bytes of memory the writer can use to buffer internal rows.");

    public static final ConfigOption<MemorySize> CLIENT_WRITER_BUFFER_PAGE_SIZE =
            key("client.writer.buffer.page-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("128kb"))
                    .withDescription(
                            "Size of every page in memory buffers (`"
                                    + CLIENT_WRITER_BUFFER_MEMORY_SIZE.key()
                                    + "`).");

    public static final ConfigOption<MemorySize> CLIENT_WRITER_PER_REQUEST_MEMORY_SIZE =
            key("client.writer.buffer.per-request-memory-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription(
                            "The minimum number of bytes that will be allocated by the writer rounded down to the closes multiple of "
                                    + CLIENT_WRITER_BUFFER_PAGE_SIZE.key()
                                    + "It must be greater than or equal to "
                                    + CLIENT_WRITER_BUFFER_PAGE_SIZE.key()
                                    + ". "
                                    + "This option allows to allocate memory in batches to have better CPU-cached friendliness due to contiguous segments.");

    public static final ConfigOption<Duration> CLIENT_WRITER_BUFFER_WAIT_TIMEOUT =
            key("client.writer.buffer.wait-timeout")
                    .durationType()
                    .defaultValue(Duration.ofNanos(Long.MAX_VALUE))
                    .withDescription(
                            "Defines how long the writer will block when waiting for segments to become available.");

    public static final ConfigOption<MemorySize> CLIENT_WRITER_BATCH_SIZE =
            key("client.writer.batch-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("2mb"))
                    .withDescription(
                            "The writer or walBuilder will attempt to batch records together into one batch for"
                                    + " the same bucket. This helps performance on both the client and the server.");

    public static final ConfigOption<Boolean> CLIENT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED =
            key("client.writer.dynamic-batch-size.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Controls whether the client writer dynamically adjusts the batch size based on actual write throughput. Enabled by default. "
                                    + "With dynamic batch sizing enabled, the writer adapts memory allocation per batch according to historical write sizes for the target table or partition. This ensures better memory utilization and performance under varying throughput conditions. The dynamic batch size is bounded: it will not exceed `"
                                    + CLIENT_WRITER_BATCH_SIZE.key()
                                    + "`, nor fall below `"
                                    + CLIENT_WRITER_BUFFER_PAGE_SIZE.key()
                                    + "`."
                                    + "When disabled, the writer uses a fixed batch size (`"
                                    + CLIENT_WRITER_BATCH_SIZE.key()
                                    + "`) for all batches, this may lead to frequent memory waits and suboptimal write performance if the incoming data rate is inconsistent across partitions.");

    public static final ConfigOption<Duration> CLIENT_WRITER_BATCH_TIMEOUT =
            key("client.writer.batch-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMillis(100))
                    .withDescription(
                            "The writer groups ay rows that arrive in between request sends into a single batched"
                                    + " request. Normally this occurs only under load when rows arrive faster than they "
                                    + "can be sent out. However in some circumstances the writer may want to"
                                    + "reduce the number of requests even under moderate load. This setting accomplishes"
                                    + " this by adding a small amount of artificial delay, that is, rather than "
                                    + "immediately sending out a row, the writer will wait for up to the given "
                                    + "delay to allow other records to be sent so that the sends can be batched together. "
                                    + "This can be thought of as analogous to Nagle's algorithm in TCP. This setting "
                                    + "gives the upper bound on the delay for batching: once we get "
                                    + CLIENT_WRITER_BATCH_SIZE.key()
                                    + " worth of rows for a bucket it will be sent immediately regardless of this setting, "
                                    + "however if we have fewer than this many bytes accumulated for this bucket we will delay"
                                    + " for the specified time waiting for more records to show up.");

    public static final ConfigOption<Boolean> CLIENT_WRITER_VARIANT_SHREDDING_ENABLED =
            key("client.writer.variant.shredding.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enable writer-local inference of typed top-level fields in VARIANT columns for Arrow log writes. "
                                    + "Disabled by default; evaluate write and full-value read overhead before enabling. "
                                    + "Layouts change only for new batches. Requires servers and readers that support shredded Arrow batches.");

    public static final ConfigOption<Double> CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD =
            key("client.writer.variant.shredding.presence-threshold")
                    .doubleType()
                    .defaultValue(0.5)
                    .withDescription(
                            "Minimum fraction of sampled rows containing a Variant object field, in [0, 1]. "
                                    + "SQL NULL and non-object rows count in the denominator; JSON null fields count as present.");

    public static final ConfigOption<Double>
            CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD =
                    key("client.writer.variant.shredding.type-consistency-threshold")
                            .doubleType()
                            .defaultValue(0.9)
                            .withDescription(
                                    "Minimum dominant-type fraction among present, non-null values of a Variant object field, in [0, 1]. "
                                            + "Combined windows are preferred. If their type consistency is below this threshold, "
                                            + "the latest complete window can supply the type when both its field presence and type consistency meet their thresholds. "
                                            + "Null-only fields are not selected for shredding.");

    public static final ConfigOption<Integer> CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS =
            key("client.writer.variant.shredding.max-fields")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "Maximum number of typed fields selected per Variant column. Must be non-negative; zero disables shredding.");

    public static final ConfigOption<Integer> CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE =
            key("client.writer.variant.shredding.min-sample-size")
                    .intType()
                    .defaultValue(1000)
                    .withDescription(
                            "Minimum number of rows from closed batches per table schema to complete a sample window. Must be positive. "
                                    + "Samples accumulate across closed batches. Layouts for new batches are inferred from the combined counts "
                                    + "of up to four recent complete windows. An incomplete window retains its samples without changing the layout.");

    public static final ConfigOption<NoKeyAssigner> CLIENT_WRITER_BUCKET_NO_KEY_ASSIGNER =
            key("client.writer.bucket.no-key-assigner")
                    .enumType(NoKeyAssigner.class)
                    .defaultValue(STICKY)
                    .withDescription(
                            String.format(
                                    "The bucket assigner for no key table. For table with bucket key or primary key, "
                                            + "we choose a bucket based on a hash of the key. For these table without "
                                            + "bucket key and primary key, we can use this option to specify bucket "
                                            + "assigner, the candidate assigner is %s, "
                                            + "the default assigner is %s.\n"
                                            + ROUND_ROBIN.name()
                                            + ": this strategy will assign the bucket id for the input row by round robin.\n"
                                            + STICKY.name()
                                            + ": this strategy will assign new bucket id only if the batch changed in record accumulator, "
                                            + "otherwise the bucket id will be the same as the front record.",
                                    Arrays.toString(NoKeyAssigner.values()),
                                    STICKY.name()));

    public static final ConfigOption<String> CLIENT_WRITER_ACKS =
            key("client.writer.acks")
                    .stringType()
                    .defaultValue("all")
                    .withDescription(
                            "The number of acknowledgments the writer requires the leader to have received before"
                                    + " considering a request complete. This controls the durability of records that "
                                    + "are sent. The following settings are allowed:\n"
                                    + "acks=0: If set to 0, then the writer will not wait for any acknowledgment "
                                    + "from the server at all. No guarantee can be mode that the server has received "
                                    + "the record in this case.\n"
                                    + "acks=1: This will mean the leader will write the record to its local log but "
                                    + "will respond without awaiting full acknowledge the record but before the followers"
                                    + " have replicated it then the record will be lost.\n"
                                    + "acks=-1 (all): This will mean the leader will wait for the full ser of in-sync "
                                    + "replicas to acknowledge the record. This guarantees that the record will not be "
                                    + "lost as long as at least one in-sync replica remains alive, This is the strongest"
                                    + " available guarantee.");

    public static final ConfigOption<MemorySize> CLIENT_WRITER_REQUEST_MAX_SIZE =
            key("client.writer.request-max-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("10mb"))
                    .withDescription(
                            "The maximum size of a request in bytes. This setting will limit the number of "
                                    + "record batches the writer will send in a single request to avoid sending "
                                    + "huge requests. Note that this retry is no different than if the writer resent "
                                    + "the row upon receiving the error.");

    public static final ConfigOption<Integer> CLIENT_WRITER_RETRIES =
            key("client.writer.retries")
                    .intType()
                    .defaultValue(Integer.MAX_VALUE)
                    .withDescription(
                            "Setting a value greater than zero will cause the client to resend any record whose "
                                    + "send fails with a potentially transient error.");

    public static final ConfigOption<Duration> CLIENT_WRITER_RETRY_BACKOFF =
            key("client.writer.retry-backoff")
                    .durationType()
                    .defaultValue(Duration.ofMillis(100))
                    .withDescription(
                            "The initial delay before retrying a write that failed with a retriable error. "
                                    + "The delay doubles with the batch retry count and uses 20% jitter, "
                                    + "up to client.writer.retry-backoff-max. Set to 0 to disable this backoff.");

    public static final ConfigOption<Duration> CLIENT_WRITER_RETRY_BACKOFF_MAX =
            key("client.writer.retry-backoff-max")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription(
                            "The maximum delay before retrying a write that failed with a retriable error. "
                                    + "Must be between the initial backoff and 2147483647ms. "
                                    + "The backoff applies per physical table bucket and is independent of "
                                    + "KV backpressure and disk-write protection.");

    public static final ConfigOption<Duration> CLIENT_WRITER_DISK_WRITE_LOCKED_BACKOFF =
            key("client.writer.disk-write-locked.backoff")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription(
                            "The initial retry backoff when disk write protection rejects a write. "
                                    + "Applies to both Log and KV writes, independently of KV backpressure. "
                                    + "The backoff doubles with the batch retry count and uses 20% jitter, "
                                    + "up to client.writer.disk-write-locked.backoff-max. "
                                    + "The value must be at least 1ms and no greater than the maximum backoff.");

    public static final ConfigOption<Duration> CLIENT_WRITER_DISK_WRITE_LOCKED_BACKOFF_MAX =
            key("client.writer.disk-write-locked.backoff-max")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription(
                            "The maximum retry backoff for a bucket whose writes are rejected by disk "
                                    + "write protection. Must be between the initial backoff and 2147483647ms. "
                                    + "Setting this equal to the initial backoff uses a fixed delay without jitter. "
                                    + "Writes retry automatically after the delay, subject to client.writer.retries. "
                                    + "Flush and graceful close also respect this delay.");

    public static final ConfigOption<Boolean> CLIENT_WRITER_ENABLE_IDEMPOTENCE =
            key("client.writer.enable-idempotence")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Enable idempotence for the writer. When idempotence is enabled, the writer "
                                    + "will ensure that exactly one copy of each record is written in the stream. "
                                    + "When idempotence is disabled, the writer retries due to server failures, "
                                    + "etc., may write duplicates of the retried record in the stream. Note that "
                                    + "enabling writer idempotence requires "
                                    + CLIENT_WRITER_RETRIES.key()
                                    + " to be greater than 0, and "
                                    + CLIENT_WRITER_ACKS.key()
                                    + " must be `all`.\n"
                                    + "Writer idempotence is enabled by default if no conflicting config are set. "
                                    + "If conflicting config are set and writer idempotence is not explicitly enabled, "
                                    + "idempotence is disabled. If idempotence is explicitly enabled and conflicting "
                                    + "config are set, a ConfigException is thrown");

    public static final ConfigOption<Boolean> CLIENT_WRITER_RECOVER_ON_OUT_OF_ORDER_SEQUENCE =
            key("client.writer.recover-on-out-of-order-sequence")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow an idempotent writer to retry with a new writer ID when the next batch "
                                    + "of a previously acknowledged bucket is rejected as out of order, for example after idle writer state expires. "
                                    + "A write RPC that might still reach the server prevents switching IDs, even if its retry succeeds. "
                                    + "A later batch's ACK alone cannot confirm an earlier rejected batch. "
                                    + "An unrecoverable out-of-order error, terminal request failure or exhausted write retries "
                                    + "stop the writer across all buckets, even outside recovery. If the last attempt failed "
                                    + "before send, at the disk write lock or at a full historical write queue, only that batch "
                                    + "fails when the client can confirm every attempt was rejected and reclaim the bucket's last assigned sequence. "
                                    + "A disk lock can reject a multi-batch historical log request after earlier batches have been appended.");

    public static final ConfigOption<Integer> CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET =
            key("client.writer.max-inflight-requests-per-bucket")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "The maximum number of unacknowledged requests per bucket for writer. This configuration can work only if "
                                    + CLIENT_WRITER_ENABLE_IDEMPOTENCE.key()
                                    + " is set to true. When the number of inflight "
                                    + "requests per bucket exceeds this setting, the writer will wait for the inflight "
                                    + "requests to complete before sending out new requests.");

    public static final ConfigOption<Boolean> CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED =
            key("client.writer.dynamic-create-partition.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether enable dynamic create partition for client writer. Enable by default."
                                    + " Dynamic partition strategy refers to creating partitions based on the data "
                                    + "being written for partitioned table if the wrote partition don't exists.");

    public static final ConfigOption<Duration> CLIENT_WRITER_KV_BACKPRESSURE_MAX_THROTTLE =
            key("client.writer.kv-backpressure.max-throttle")
                    .durationType()
                    .defaultValue(Duration.ofMillis(3000))
                    .withDescription(
                            "The upper bound of the per-bucket throttle delay the client applies in response to "
                                    + "KV backpressure signals piggybacked by the server. "
                                    + "Throttle delay is computed as: max_throttle * p^2, where p is the "
                                    + "normalized pressure in [0, 1) reported by the server. "
                                    + "Once the server rejects a write with StorageBackpressureException, "
                                    + "the client also uses this value as the initial retry backoff so that the "
                                    + "transition between throttle and rejection is continuous.");

    public static final ConfigOption<Duration> CLIENT_REQUEST_TIMEOUT =
            key("client.request-timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(30))
                    .withDescription(
                            "The timeout for a request to complete. If user set the write ack to -1, "
                                    + "this timeout is the max time that delayed write try to complete. "
                                    + "The default setting is 30 seconds.");

    public static final ConfigOption<Boolean> CLIENT_SCANNER_LOG_CHECK_CRC =
            key("client.scanner.log.check-crc")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Automatically check the CRC3 of the read records for LogScanner. This ensures no on-the-wire "
                                    + "or on-disk corruption to the messages occurred. This check "
                                    + "adds some overhead, so it may be disabled in cases seeking extreme performance.");

    public static final ConfigOption<Integer> CLIENT_SCANNER_LOG_MAX_POLL_RECORDS =
            key("client.scanner.log.max-poll-records")
                    .intType()
                    .defaultValue(500)
                    .withDescription(
                            "The maximum number of records returned in a single call to poll() for LogScanner. "
                                    + "Note that this config doesn't impact the underlying fetching behavior. "
                                    + "The Scanner will cache the records from each fetch request and returns "
                                    + "them incrementally from each poll.");

    public static final ConfigOption<String> CLIENT_SECURITY_PROTOCOL =
            key("client.security.protocol")
                    .stringType()
                    .defaultValue("PLAINTEXT")
                    .withDescription(
                            "The authentication protocol used to authenticate the client. "
                                    + "The built-in protocols are `PLAINTEXT`, `SASL` and `mTLS`. "
                                    + "`mTLS` authenticates the client with the certificate in `client.security.ssl.keystore.path` "
                                    + "or `client.security.ssl.certificate.path`, and requires `client.security.ssl.enabled`.");

    public static final ConfigOption<Boolean> CLIENT_SECURITY_ENABLE_PLUGIN_DISCOVERY =
            key("client.security.enable-plugin-discovery")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "When set to true, the client will additionally discover "
                                    + "authentication plugins from the configured plugins/ folder "
                                    + "via the PluginManager, in addition to the default classpath. "
                                    + "This is useful for standalone tools or scripts that run outside "
                                    + "the server JVM but still need to load authentication plugins "
                                    + "shipped in plugins/.");

    // ------------------------------------------------------------------------
    //  Client-side TLS (transport encryption + mTLS) options
    // ------------------------------------------------------------------------

    public static final ConfigOption<Boolean> CLIENT_SSL_ENABLED =
            key("client.security.ssl.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether the client connects over TLS. Must match the listener it "
                                    + "connects to (`security.ssl.enabled.listeners`). In the "
                                    + "server configuration it controls the connections between "
                                    + "servers, so it must be true exactly when the internal "
                                    + "listener (`internal.listener.name`) is TLS-enabled.");

    public static final ConfigOption<List<String>> CLIENT_SSL_ENABLED_PROTOCOLS =
            key("client.security.ssl.enabled.protocols")
                    .stringType()
                    .asList()
                    .defaultValues("TLSv1.2", "TLSv1.3")
                    .withDescription("TLS protocols enabled for client connections.");

    public static final ConfigOption<List<String>> CLIENT_SSL_CIPHER_SUITES =
            key("client.security.ssl.cipher.suites")
                    .stringType()
                    .asList()
                    .defaultValues()
                    .withDescription("Cipher suites enabled for client connections.");

    public static final ConfigOption<String> CLIENT_SSL_TRUSTSTORE_PATH =
            key("client.security.ssl.truststore.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Truststore file holding the certificates the client trusts. If "
                                    + "neither this nor `client.security.ssl.ca.path` is set, the "
                                    + "JVM default truststore is used.");

    public static final ConfigOption<String> CLIENT_SSL_TRUSTSTORE_PASSWORD =
            key("client.security.ssl.truststore.password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The password to access the client truststore.");

    public static final ConfigOption<String> CLIENT_SSL_TRUSTSTORE_TYPE =
            key("client.security.ssl.truststore.type")
                    .stringType()
                    .defaultValue("JKS")
                    .withDescription("Format of the client truststore: `JKS` or `PKCS12`.");

    public static final ConfigOption<String> CLIENT_SSL_KEYSTORE_PATH =
            key("client.security.ssl.keystore.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Keystore file with the client certificate and key.");

    public static final ConfigOption<String> CLIENT_SSL_KEYSTORE_PASSWORD =
            key("client.security.ssl.keystore.password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The password to access the client keystore.");

    public static final ConfigOption<String> CLIENT_SSL_KEYSTORE_TYPE =
            key("client.security.ssl.keystore.type")
                    .stringType()
                    .defaultValue("JKS")
                    .withDescription("Format of the client keystore: `JKS` or `PKCS12`.");

    public static final ConfigOption<String> CLIENT_SSL_KEY_PASSWORD =
            key("client.security.ssl.key.password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Password of the client private key. Defaults to "
                                    + "`client.security.ssl.keystore.password`.");

    public static final ConfigOption<String> CLIENT_SSL_CERTIFICATE_PATH =
            key("client.security.ssl.certificate.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "PEM file with the client certificate chain. Set together with "
                                    + "`client.security.ssl.key.path`.");

    public static final ConfigOption<String> CLIENT_SSL_KEY_PATH =
            key("client.security.ssl.key.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "PEM file with the private key of "
                                    + "`client.security.ssl.certificate.path`, as an unencrypted "
                                    + "RSA or EC key in PKCS#8 format (`BEGIN PRIVATE KEY`).");

    public static final ConfigOption<String> CLIENT_SSL_CA_PATH =
            key("client.security.ssl.ca.path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("PEM file with the CA certificates the client trusts.");

    public static final ConfigOption<String> CLIENT_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM =
            key("client.security.ssl.endpoint.identification.algorithm")
                    .stringType()
                    .defaultValue("https")
                    .withDescription(
                            "Algorithm verifying the server hostname against its certificate: "
                                    + "`https` or `ldaps`. Empty disables the check, which is not "
                                    + "recommended in production.");

    public static final ConfigOption<Duration> CLIENT_SSL_RELOAD_INTERVAL =
            key("client.security.ssl.reload.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(5))
                    .withDescription(
                            "The interval to check the key and trust files of the "
                                    + "client for changes. A changed file is loaded for new "
                                    + "connections; open connections keep their session. `0 ms` "
                                    + "disables the periodic check.");

    public static final ConfigOption<MemorySize> CLIENT_SCANNER_LOG_FETCH_MAX_BYTES =
            key("client.scanner.log.fetch.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription(
                            "The maximum amount of data the server should return for a fetch request from client. "
                                    + "Records are fetched in batches, and if the first record batch in the first "
                                    + "non-empty bucket of the fetch is larger than this value, the record batch "
                                    + "will still be returned to ensure that the fetch can make progress. As such, "
                                    + "this is not a absolute maximum.");

    public static final ConfigOption<MemorySize> CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET =
            key("client.scanner.log.fetch.max-bytes-for-bucket")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1mb"))
                    .withDescription(
                            "The maximum amount of data the server should return for a table bucket in fetch request "
                                    + "from client. Records are fetched in batches, the max bytes size is config by "
                                    + "this option.");

    public static final ConfigOption<Duration> CLIENT_SCANNER_LOG_FETCH_WAIT_MAX_TIME =
            key("client.scanner.log.fetch.wait-max-time")
                    .durationType()
                    .defaultValue(Duration.ofMillis(500))
                    .withDescription(
                            "The maximum time to wait for enough bytes to be available for a fetch log "
                                    + "request from client to response.");

    public static final ConfigOption<MemorySize> CLIENT_SCANNER_LOG_FETCH_MIN_BYTES =
            key("client.scanner.log.fetch.min-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("1b"))
                    .withDescription(
                            "The minimum bytes expected for each fetch log request from client to response. "
                                    + "If not enough bytes, wait up to "
                                    + CLIENT_SCANNER_LOG_FETCH_WAIT_MAX_TIME.key()
                                    + " time to return.");

    public static final ConfigOption<MemorySize> CLIENT_SCANNER_KV_FETCH_MAX_BYTES =
            key("client.scanner.kv.fetch.max-bytes")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4mb"))
                    .withDescription(
                            "The maximum amount of data the server should return per kv scan request when "
                                    + "performing a full primary key table scan. Records are streamed in batches; "
                                    + "the server may cap this value via '"
                                    + KV_SCANNER_MAX_BATCH_SIZE.key()
                                    + "'.");

    public static final ConfigOption<KvBatchStrategy> CLIENT_SCANNER_KV_BATCH_STRATEGY =
            key("client.scanner.kv.batch-strategy")
                    .enumType(KvBatchStrategy.class)
                    .defaultValue(KvBatchStrategy.SNAPSHOT_MERGE)
                    .withDescription(
                            "The strategy used for bounded reads of primary-key tables. "
                                    + "'snapshot-merge' (default) merges the latest kv snapshot with the "
                                    + "bounded changelog range that follows it; the scan is resumable and "
                                    + "reflects a single point in time. 'server-scan' scans the live kv state "
                                    + "on the tablet server instead, which avoids downloading snapshot files "
                                    + "and replaying the changelog, but the scan is not resumable and each "
                                    + "bucket is read at the point in time its scanner was opened. "
                                    + "A lake-union read uses the lake snapshot and Fluss log without "
                                    + "consulting this option; Fluss-only reads still follow this option. "
                                    + "Currently only the Flink connector honours this option.");

    public static final ConfigOption<Integer> CLIENT_LOOKUP_QUEUE_SIZE =
            key("client.lookup.queue-size")
                    .intType()
                    .defaultValue(25600)
                    .withDescription(
                            "The maximum number of lookup operations in the initial input queue. "
                                    + "Adding a lookup blocks while this queue is full. Lookups waiting "
                                    + "for a bucket's leader or for a retry are outside this limit, so the "
                                    + "total number of pending lookups can grow beyond it.");

    public static final ConfigOption<Integer> CLIENT_LOOKUP_MAX_BATCH_SIZE =
            key("client.lookup.max-batch-size")
                    .intType()
                    .defaultValue(128)
                    .withDescription(
                            "The maximum batch size of merging lookup operations to one lookup request.");

    public static final ConfigOption<Integer> CLIENT_LOOKUP_MAX_INFLIGHT_SIZE =
            key("client.lookup.max-inflight-requests")
                    .intType()
                    .defaultValue(128)
                    .withDescription(
                            "The maximum number of unacknowledged lookup requests for lookup operations.");

    public static final ConfigOption<Duration> CLIENT_LOOKUP_BATCH_TIMEOUT =
            key("client.lookup.batch-timeout")
                    .durationType()
                    .defaultValue(Duration.ofMillis(100))
                    .withDescription(
                            "The maximum time to wait for the lookup batch to full, if this timeout is reached, "
                                    + "the lookup batch will be closed to send.");

    public static final ConfigOption<Integer> CLIENT_LOOKUP_MAX_RETRIES =
            key("client.lookup.max-retries")
                    .intType()
                    .defaultValue(Integer.MAX_VALUE)
                    .withDescription(
                            "Setting a value greater than zero will cause the client to resend any lookup request "
                                    + "that fails with a potentially transient error.");

    public static final ConfigOption<Duration> CLIENT_LOOKUP_RETRY_BACKOFF =
            key("client.lookup.retry-backoff")
                    .durationType()
                    .defaultValue(Duration.ofMillis(100))
                    .withDescription(
                            "The initial delay before retrying a lookup that failed with a retriable error, "
                                    + "such as NOT_LEADER_OR_FOLLOWER, or whose bucket has no known leader. The "
                                    + "delay doubles with each attempt and uses 20% jitter, up to "
                                    + "client.lookup.retry-backoff-max. Attempts made while a bucket has no known "
                                    + "leader don't count toward client.lookup.max-retries. "
                                    + "Set to 0 to disable this backoff.");

    public static final ConfigOption<Duration> CLIENT_LOOKUP_RETRY_BACKOFF_MAX =
            key("client.lookup.retry-backoff-max")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription(
                            "The maximum delay before retrying a lookup. "
                                    + "Must be between the initial backoff and 2147483647ms.");

    public static final ConfigOption<Integer> CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES =
            key("client.lookup.secondary-index.max-candidates")
                    .intType()
                    .defaultValue(1024)
                    .withDescription(
                            "Maximum first-hop candidates per secondary index lookup before deduplication and main-table validation. "
                                    + "Exceeding this limit fails the lookup with LookupLimitExceededException without partial results. Must be positive.");

    public static final ConfigOption<Integer> CLIENT_SCANNER_REMOTE_LOG_PREFETCH_NUM =
            key("client.scanner.remote-log.prefetch-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The number of remote log segments to keep in local temp file for LogScanner, "
                                    + "which download from remote storage. The default setting is 4.");

    public static final ConfigOption<Integer> CLIENT_SCANNER_REMOTE_LOG_FETCH_MAX_RETRIES =
            key("client.scanner.remote-log.fetch.max-retries")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "The maximum number of retries for downloading a remote log segment file. "
                                    + "Each retry is delayed by an exponential backoff starting from "
                                    + "100ms and doubling up to a maximum of 5s. "
                                    + "The default setting is 5.");

    public static final ConfigOption<FetchLogReadPreference> CLIENT_SCANNER_LOG_READ_PREFERENCE =
            key("client.scanner.log.read-preference")
                    .enumType(FetchLogReadPreference.class)
                    .defaultValue(FetchLogReadPreference.LOCAL_FIRST)
                    .withDescription(
                            "The read preference for LogScanner. Supported values are local-first and remote-first.");

    @ConfigOverrideDefault("System.getProperty(\"java.io.tmpdir\") + \"/fluss\"")
    public static final ConfigOption<String> CLIENT_IO_TMP_DIR =
            key("client.io.tmpdir")
                    .stringType()
                    .defaultValue(System.getProperty("java.io.tmpdir") + "/fluss")
                    .withDescription(
                            "Local directory for temporary client data, including downloaded KV "
                                    + "snapshots and log segments, full-cache lookups, and BulkLoad "
                                    + "bucket writers.")
                    .withDeprecatedKeys("client.scanner.io.tmpdir");

    /**
     * @deprecated Use {@link #CLIENT_IO_TMP_DIR} instead.
     */
    @Deprecated
    @ConfigOverrideDefault("System.getProperty(\"java.io.tmpdir\") + \"/fluss\"")
    public static final ConfigOption<String> CLIENT_SCANNER_IO_TMP_DIR =
            key("client.scanner.io.tmpdir")
                    .stringType()
                    .defaultValue(CLIENT_IO_TMP_DIR.defaultValue())
                    .withDescription("Deprecated. Use client.io.tmpdir instead.");

    public static final ConfigOption<String> CLIENT_CONSUMER_GROUP_ID =
            key("client.consumer.group.id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "A unique identifier for the consumer group used to store offsets.");

    public static final ConfigOption<Boolean> CLIENT_CONSUMER_AUTO_COMMIT_ENABLED =
            key("client.consumer.auto-commit.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether consumed offsets are committed periodically in the background.");

    public static final ConfigOption<Duration> CLIENT_CONSUMER_AUTO_COMMIT_INTERVAL =
            key("client.consumer.auto-commit.interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription("The interval between automatic consumer offset commits.");

    public static final ConfigOption<ConsumerOffsetReset> CLIENT_CONSUMER_AUTO_OFFSET_RESET =
            key("client.consumer.auto-offset-reset")
                    .enumType(ConsumerOffsetReset.class)
                    .defaultValue(ConsumerOffsetReset.EARLIEST)
                    .withDescription(
                            "Controls the starting position when no committed offset exists. "
                                    + "Supported values are earliest, latest, and none.");

    public static final ConfigOption<Integer> REMOTE_FILE_DOWNLOAD_THREAD_NUM =
            key("client.remote-file.download-thread-num")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The number of threads the client uses to download remote files.");

    public static final ConfigOption<Duration> FILESYSTEM_SECURITY_TOKEN_RENEWAL_RETRY_BACKOFF =
            key("client.filesystem.security.token.renewal.backoff")
                    .durationType()
                    .defaultValue(Duration.ofHours(1))
                    .withDescription(
                            "The time period how long to wait before retrying to obtain new security tokens "
                                    + "for filesystem after a failure.");

    public static final ConfigOption<Double> FILESYSTEM_SECURITY_TOKEN_RENEWAL_TIME_RATIO =
            key("client.filesystem.security.token.renewal.time-ratio")
                    .doubleType()
                    .defaultValue(0.75)
                    .withDescription(
                            "Ratio of the token's expiration time when new credentials for access filesystem should be re-obtained.");

    public static final ConfigOption<Boolean> CLIENT_METRICS_ENABLED =
            key("client.metrics.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enable metrics for client. When metrics is enabled, the client "
                                    + "will collect metrics and report by the JMX metrics reporter.");

    public static final ConfigOption<String> CLIENT_SASL_MECHANISM =
            key("client.security.sasl.mechanism")
                    .stringType()
                    .defaultValue("PLAIN")
                    .withDescription(
                            "SASL mechanism to use for authentication.Currently, we only support plain.");

    public static final ConfigOption<String> CLIENT_SASL_JAAS_CONFIG =
            key("client.security.sasl.jaas.config")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "JAAS configuration string for the client. This option is retained for backward "
                                    + "compatibility only. Since only SASL/PLAIN is currently supported, only "
                                    + "PlainLoginModule is accepted. Prefer using 'client.security.sasl.username' "
                                    + "and 'client.security.sasl.password' directly.\n"
                                    + "Example: org.apache.fluss.security.auth.sasl.plain.PlainLoginModule required username=\"admin\" password=\"admin-secret\";");

    public static final ConfigOption<String> CLIENT_SASL_JAAS_USERNAME =
            key("client.security.sasl.username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The username to use for client-side SASL JAAS authentication. "
                                    + "This is used when the client connects to the Fluss cluster with SASL authentication enabled. "
                                    + "If not provided, the username will be read from the JAAS configuration string specified by `client.security.sasl.jaas.config`.");

    public static final ConfigOption<String> CLIENT_SASL_JAAS_PASSWORD =
            key("client.security.sasl.password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The password to use for client-side SASL JAAS authentication. "
                                    + "This is used when the client connects to the Fluss cluster with SASL authentication enabled. "
                                    + "If not provided, the password will be read from the JAAS configuration string specified by `client.security.sasl.jaas.config`.");

    public static final ConfigOption<String> CLIENT_SASL_AUTHORIZATION_ID =
            key("client.security.sasl.authorization-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The user to act as with SASL/PLAIN. If unset or empty, the authenticated "
                                    + "account is used. A different user requires a server-side grant "
                                    + "in 'security.sasl.listener.name.<listener>.plain.proxy-users'.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Fluss Table
    // ------------------------------------------------------------------------
    public static final ConfigOption<Integer> TABLE_REPLICATION_FACTOR =
            key("table.replication.factor")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The replication factor for the log of the new table. When it's not set, Fluss "
                                    + "will use the cluster's default replication factor configured by "
                                    + DEFAULT_REPLICATION_FACTOR.key()
                                    + ". It should be a positive number and not larger than the number of tablet servers in the "
                                    + "Fluss cluster. A value larger than the number of tablet servers in Fluss cluster "
                                    + "will result in an error when the new table is created.");

    public static final ConfigOption<Integer> TABLE_MIN_IN_SYNC_REPLICAS =
            key("table.min-in-sync-replicas")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The minimum number of in-sync replicas, including the leader, required for writes to "
                                    + "both primary-key and log tables with client.writer.acks set to all (-1). "
                                    + "If not configured, the table uses the current value of "
                                    + LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER.key()
                                    + ". The value must be positive and not larger than table.replication.factor. "
                                    + "This option can only be configured when creating a table.");

    public static final ConfigOption<LogFormat> TABLE_LOG_FORMAT =
            key("table.log.format")
                    .enumType(LogFormat.class)
                    .defaultValue(LogFormat.ARROW)
                    .withDescription(
                            "The format of the log records in log store. The default value is `arrow`. "
                                    + "The supported formats are `arrow`, `indexed` and `compacted`.");

    public static final ConfigOption<ArrowCompressionType> TABLE_LOG_ARROW_COMPRESSION_TYPE =
            key("table.log.arrow.compression.type")
                    .enumType(ArrowCompressionType.class)
                    .defaultValue(ArrowCompressionType.ZSTD)
                    .withDescription(
                            "The compression type of the log records if the log format is set to `ARROW`. "
                                    + "The candidate compression type is "
                                    + Arrays.toString(ArrowCompressionType.values()));

    public static final ConfigOption<Integer> TABLE_LOG_ARROW_COMPRESSION_ZSTD_LEVEL =
            key("table.log.arrow.compression.zstd.level")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The compression level of ZSTD for the log records if the log format is set to `ARROW` "
                                    + "and the compression type is set to `ZSTD`. The valid range is 1 to 22.");

    @Internal
    public static final ConfigOption<KvKeyLayout> TABLE_KV_KEY_LAYOUT =
            key("table.kv.key-layout")
                    .enumType(KvKeyLayout.class)
                    .defaultValue(KvKeyLayout.PLAIN)
                    .withDescription("Fixed internal layout for KV keys and WAL records.");

    @Internal
    public static final ConfigOption<KvValueEncoding> TABLE_KV_VALUE_ENCODING =
            key("table.kv.value-encoding")
                    .enumType(KvValueEncoding.class)
                    .defaultValue(KvValueEncoding.FULL_ROW)
                    .withDescription("Fixed internal selection of fields persisted in KV values.");

    public static final ConfigOption<KvFormat> TABLE_KV_FORMAT =
            key("table.kv.format")
                    .enumType(KvFormat.class)
                    .defaultValue(KvFormat.COMPACTED)
                    .withDescription(
                            "The format of the kv records in kv store. The default value is `compacted`. "
                                    + "The supported formats are `compacted` and `indexed`.");

    /** The version of the KV format. */
    public static final ConfigOption<Integer> TABLE_KV_FORMAT_VERSION =
            key("table.kv.format-version")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The version of the kv format. "
                                    + "Automatically set by the coordinator during table creation if not configured by users. "
                                    + "Note: The datalake encoding and bucketing strategy mentioned below only takes effect "
                                    + "when 'datalake.format' is configured at cluster level. "
                                    + "Version Behaviors: "
                                    + "(1) Version 1: Tables created before 'table.kv.format-version' was introduced are treated as version 1. "
                                    + "Uses datalake's encoder (e.g., Paimon/Iceberg) for both primary key and bucket key encoding. "
                                    + "This may not support prefix lookup properly because some datalake encoders (like Paimon) "
                                    + "don't guarantee that encoded bucket key bytes are a prefix of encoded primary key bytes. "
                                    + "(2) Version 2 (current): New tables use Fluss's default encoder for primary key encoding "
                                    + "when bucket key differs from primary key, which ensures proper prefix lookup support. "
                                    + "When bucket key equals primary key (default bucket key), it still uses datalake's encoder "
                                    + "for optimization (encoded bytes can be reused for bucket calculation). "
                                    + "Bucket key encoding always uses datalake's encoder to align with datalake bucket calculation.");

    /** The version of the physical KV value layout. */
    public static final ConfigOption<Integer> TABLE_KV_VALUE_LAYOUT_VERSION =
            key("table.kv.value-layout-version")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The version of the physical KV value layout in RocksDB. "
                                    + "The coordinator sets this option during table creation. "
                                    + "Tables created before this option was introduced use the plain layout.");

    public static final ConfigOption<MemorySize>
            TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA =
                    key("table.kv.rocksdb.managed-memory.max-budget-per-replica")
                            .memoryType()
                            .noDefaultValue()
                            .withDescription(
                                    "Overrides the server budget for each primary-key replica opening or holding a local RocksDB instance. Reset restores the server budget.");

    public static final ConfigOption<Boolean> TABLE_KV_ROCKSDB_BLOB_ENABLED =
            key("table.kv.rocksdb.blob.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.enabled' for this primary-key table. "
                                    + "When enabled, values larger than or equal to the configured min-size are stored in separate '.blob' files. "
                                    + "Takes effect when opening a RocksDB instance (e.g., on leader failover or TabletServer restart). "
                                    + "Snapshots containing '.blob' files require clients using 'fluss-rocksdbjni' and are not readable by legacy FRocksDB 6.20.3 readers. "
                                    + "Reset restores the server default.");

    public static final ConfigOption<MemorySize> TABLE_KV_ROCKSDB_BLOB_MIN_SIZE =
            key("table.kv.rocksdb.blob.min-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.min-size' for this primary-key table. "
                                    + "Values smaller than this threshold stay inlined in SST files; 0b stores all values in blob files. "
                                    + "Reset restores the server default.");

    public static final ConfigOption<MemorySize> TABLE_KV_ROCKSDB_BLOB_FILE_SIZE =
            key("table.kv.rocksdb.blob.file-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.file-size' for this primary-key table. "
                                    + "Must be positive. Reset restores the server default.");

    public static final ConfigOption<KvCompressionType> TABLE_KV_ROCKSDB_BLOB_COMPRESSION_TYPE =
            key("table.kv.rocksdb.blob.compression-type")
                    .enumType(KvCompressionType.class)
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.compression-type' for this primary-key table. "
                                    + "Optional values include NO, SNAPPY, LZ4, ZSTD. Reset restores the server default.");

    public static final ConfigOption<Boolean> TABLE_KV_ROCKSDB_BLOB_GC_ENABLED =
            key("table.kv.rocksdb.blob.gc.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.gc.enabled' for this primary-key table. "
                                    + "Reset restores the server default.");

    public static final ConfigOption<Double> TABLE_KV_ROCKSDB_BLOB_GC_AGE_CUTOFF =
            key("table.kv.rocksdb.blob.gc.age-cutoff")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.gc.age-cutoff' for this primary-key table. "
                                    + "Must be a finite value in [0.0, 1.0]. Reset restores the server default.");

    public static final ConfigOption<Double> TABLE_KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD =
            key("table.kv.rocksdb.blob.gc.force-threshold")
                    .doubleType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.gc.force-threshold' for this primary-key table. "
                                    + "Must be a finite value in [0.0, 1.0]. Reset restores the server default.");

    public static final ConfigOption<MemorySize> TABLE_KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE =
            key("table.kv.rocksdb.blob.compaction-readahead-size")
                    .memoryType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.compaction-readahead-size' for this primary-key table. "
                                    + "A value of 0b disables blob compaction readahead. Reset restores the server default.");

    public static final ConfigOption<Integer> TABLE_KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL =
            key("table.kv.rocksdb.blob.file-starting-level")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Overrides 'kv.rocksdb.blob.file-starting-level' for this primary-key table. "
                                    + "Must be non-negative (0 starts blob separation at memtable flush). Reset restores the server default.");

    public static final ConfigOption<Boolean> TABLE_KV_STANDBY_REPLICA_ENABLED =
            key("table.kv.standby-replica.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether to enable standby replicas for primary key tables. "
                                    + "Standby replicas maintain recent KV snapshots for fast leader promotion. "
                                    + "Disabled if not configured, including for tables created before this option was introduced. "
                                    + "Can be dynamically enabled via ALTER TABLE.");

    public static final ConfigOption<Duration> TABLE_KV_TTL =
            key("table.kv.ttl")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The best-effort row-level TTL for primary key data. "
                                    + "The changelog retention of a primary key table is controlled separately by 'table.log.ttl'. "
                                    + "If not set, row-level TTL is disabled. "
                                    + "The duration must be at least 1 millisecond. "
                                    + "Expired rows may remain visible until RocksDB compaction removes them.");

    public static final ConfigOption<String> TABLE_KV_TTL_TIME_COLUMN =
            key("table.kv.ttl.time-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The event-time column for row-level TTL. "
                                    + "If not set, row-level TTL uses processing time. "
                                    + "If set, the column must be BIGINT epoch milliseconds, TIMESTAMP, or TIMESTAMP_LTZ. "
                                    + "TIMESTAMP values are interpreted in the TabletServer's system time zone. "
                                    + "Rows with null event-time values do not expire through TTL.");

    public static final ConfigOption<Boolean> TABLE_AUTO_PARTITION_ENABLED =
            key("table.auto-partition.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether enable auto partition for the table. Disable by default."
                                    + " When auto partition is enabled, the partitions of the table will be created automatically.");

    public static final ConfigOption<String> TABLE_AUTO_PARTITION_KEY =
            key("table.auto-partition.key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "This configuration defines the time-based partition key to be used for auto-partitioning when a table is partitioned with multiple keys. "
                                    + "Auto-partitioning utilizes a time-based partition key to handle partitions automatically, including creating new ones and removing outdated ones, "
                                    + "by comparing the time value of the partition with the current system time. "
                                    + "In the case of a table using multiple partition keys (such as a composite partitioning strategy), "
                                    + "this feature determines which key should serve as the primary time dimension for making auto-partitioning decisions."
                                    + "And If the table has only one partition key, this config is not necessary. Otherwise, it must be specified.");

    public static final ConfigOption<AutoPartitionTimeUnit> TABLE_AUTO_PARTITION_TIME_UNIT =
            key("table.auto-partition.time-unit")
                    .enumType(AutoPartitionTimeUnit.class)
                    .defaultValue(AutoPartitionTimeUnit.DAY)
                    .withDescription(
                            "The time granularity for auto created partitions. "
                                    + "The default value is `DAY`. "
                                    + "Valid values are `HOUR`, `DAY`, `MONTH`, `QUARTER`, `YEAR`. "
                                    + "If the value is `HOUR`, the partition format for "
                                    + "auto created is yyyyMMddHH. "
                                    + "If the value is `DAY`, the partition format for "
                                    + "auto created is yyyyMMdd by default. "
                                    + "If the value is `MONTH`, the partition format for "
                                    + "auto created is yyyyMM. "
                                    + "If the value is `QUARTER`, the partition format for "
                                    + "auto created is yyyyQ. "
                                    + "If the value is `YEAR`, the partition format for "
                                    + "auto created is yyyy. The default format can be overridden "
                                    + "by `table.auto-partition.time-format`.");

    public static final ConfigOption<String> TABLE_AUTO_PARTITION_TIME_FORMAT =
            key("table.auto-partition.time-format")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The DateTimeFormatter pattern for auto-created partitions. "
                                    + "By default, the format is determined by `table.auto-partition.time-unit`: "
                                    + "`yyyy` for YEAR, `yyyyQ` for QUARTER, `yyyyMM` for MONTH, "
                                    + "`yyyyMMdd` for DAY, and `yyyyMMddHH` for HOUR. "
                                    + "A custom format must list time fields from the largest to the smallest unit, "
                                    + "include every field required by the configured time unit, and use fixed-width numeric fields. "
                                    + "For example, `yyyy-MM-dd` is valid for DAY, while `MM-yyyy`, `yyyy-MM`, and `yyyy-M-dd` are invalid. "
                                    + "The generated partition value must also satisfy Fluss partition-name restrictions: "
                                    + "at most 200 ASCII alphanumeric, underscore, or hyphen characters, without the reserved `__` prefix. "
                                    + "Optional pattern sections using `[` and `]` are not supported. "
                                    + "The format is retained when auto partitioning is disabled and continues to validate manually created partitions.");

    public static final ConfigOption<String> TABLE_AUTO_PARTITION_TIMEZONE =
            key("table.auto-partition.time-zone")
                    .stringType()
                    .defaultValue(ZoneId.systemDefault().getId())
                    .withDescription(
                            "The time zone for auto partitions, which is by default the same as the system time zone.");

    public static final ConfigOption<Integer> TABLE_AUTO_PARTITION_NUM_PRECREATE =
            key("table.auto-partition.num-precreate")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "The number of partitions to pre-create for auto created partitions in each check for auto partition. "
                                    + "For example, if the current check time is 2024-11-11 and the value is "
                                    + "configured as 3, then partitions 20241111, 20241112, 20241113 will be pre-created. "
                                    + "If any one partition exists, it'll skip creating the partition. "
                                    + "The default value is 2, which means 2 partitions will be pre-created. "
                                    + "If the `table.auto-partition.time-unit` is `DAY`(default), one precreated partition is for today and another one is for tomorrow."
                                    + "For a partition table with multiple partition keys, pre-create is unsupported and will be set to 0 automatically when creating table if it is not explicitly specified.");

    public static final ConfigOption<Integer> TABLE_AUTO_PARTITION_NUM_RETENTION =
            key("table.auto-partition.num-retention")
                    .intType()
                    .defaultValue(7)
                    .withDescription(
                            "The number of history partitions to retain for auto created partitions in each check for auto partition. "
                                    + "For example, if the current check time is 2024-11-11, time-unit is DAY, and the value is "
                                    + "configured as 3, then the history partitions 20241108, 20241109, 20241110 will be retained. "
                                    + "The partitions earlier than 20241108 will be deleted. "
                                    + "The default value is 7.");

    public static final ConfigOption<Duration> TABLE_LOG_TTL =
            key("table.log.ttl")
                    .durationType()
                    .defaultValue(Duration.ofDays(7))
                    .withDescription(
                            "The time to live for log segments. The configuration controls the "
                                    + "maximum time log segments are retained before they become "
                                    + "eligible for deletion. When remote log tiering is enabled, "
                                    + "this value controls the retention of remote log segments. "
                                    + "Setting the value to '0ms' disables TTL-based deletion. "
                                    + "The default value is 7 days.");

    public static final ConfigOption<Integer> TABLE_TIERED_LOG_LOCAL_SEGMENTS =
            key("table.log.tiered.local-segments")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "The number of log segments to retain in local for each table when log tiered storage is enabled. "
                                    + "It must be greater that 0. The default is 2.");

    public static final ConfigOption<Duration> TABLE_LOG_LOCAL_TTL =
            key("table.log.local-ttl")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The time to live for local log segments. The configuration controls the "
                                    + "maximum time local log segments are retained before they become "
                                    + "eligible for deletion. When remote log tiering is enabled, an "
                                    + "expired local segment is deleted only after it has been copied "
                                    + "to remote storage. Setting the value to '0ms' disables TTL-based "
                                    + "deletion. If not configured, the value inherits `table.log.ttl`. "
                                    + "When both values are positive, it must be less than or equal to "
                                    + "`table.log.ttl`.");

    public static final ConfigOption<Boolean> TABLE_DATALAKE_ENABLED =
            key("table.datalake.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether enable lakehouse storage for the table. Disabled by default. "
                                    + "When this option is set to ture and the datalake tiering service is up,"
                                    + " the table will be tiered and compacted into datalake format stored on lakehouse storage.");

    public static final ConfigOption<Boolean> TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED =
            key("table.datalake.historical-partition.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable historical partition access for the table. "
                                    + "When enabled, the coordinator creates and retains a system partition "
                                    + "for routing writes to expired partitions and, for primary-key tables, "
                                    + "lookups of expired partitions to lake storage. Currently, this option "
                                    + "only supports auto-partitioned Paimon tables with a single partition "
                                    + "key. Disabled by default. "
                                    + "After changing this option, restart existing lookup jobs that need "
                                    + "to look up historical partition data so that their clients load the "
                                    + "updated table configuration.");

    /** Lookup strategy for historical partitions stored in lake storage. */
    @Internal
    public static final ConfigOption<LakeLookupMode>
            TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE =
                    key("table.datalake.historical-partition.lookup-mode")
                            .enumType(LakeLookupMode.class)
                            .defaultValue(LakeLookupMode.SST)
                            .withDescription(
                                    "The lookup mode for historical partitions stored in Paimon. "
                                            + "SST uses local lookup files cached from lake storage. "
                                            + "SCAN scans the requested partition and bucket with primary-key filters "
                                            + "and a limit of one row, without creating local lookup files. "
                                            + "This option can be changed with ALTER TABLE SET or reset to SST with ALTER TABLE RESET.");

    public static final ConfigOption<DataLakeFormat> TABLE_DATALAKE_FORMAT =
            key("table.datalake.format")
                    .enumType(DataLakeFormat.class)
                    .noDefaultValue()
                    .withDescription(
                            "The data lake format of the table specifies the tiered Lakehouse storage format. Currently, supported formats are `paimon`, `iceberg`, `hudi`, and `lance`. "
                                    + "In the future, more kinds of data lake formats will be supported, such as DeltaLake. "
                                    + "Once the `table.datalake.format` property is configured, Fluss adopts the key encoding and bucketing strategy used by the corresponding data lake format. "
                                    + "This ensures consistency in key encoding and bucketing, enabling seamless **Union Read** functionality across Fluss and Lakehouse. "
                                    + "The `table.datalake.format` can be pre-defined before enabling `table.datalake.enabled`. This allows the data lake feature to be dynamically enabled on the table without requiring table recreation. "
                                    + "If `table.datalake.format` is not explicitly set during table creation, the table will default to the format specified by the `datalake.format` configuration in the Fluss cluster.");

    public static final ConfigOption<String> TABLE_DATALAKE_DATABASE_NAME =
            key("table.datalake.database-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the database name of the datalake table. This option is currently supported only for Paimon and Iceberg. "
                                    + "If not set, the Fluss database name is used. The option may be configured before the lake table is created and cannot be changed after creation.");

    public static final ConfigOption<String> TABLE_DATALAKE_TABLE_NAME =
            key("table.datalake.table-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the table name of the datalake table. This option is currently supported only for Paimon and Iceberg. "
                                    + "If not set, the Fluss table name is used. The option may be configured before the lake table is created and cannot be changed after creation.");

    public static final ConfigOption<String> TABLE_DATALAKE_BRANCH =
            key("table.datalake.branch")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the target branch of the datalake table. Currently only supported for Paimon. "
                                    + "If unset, the lake storage's default behavior is used.");

    public static final ConfigOption<Duration> TABLE_DATALAKE_FRESHNESS =
            key("table.datalake.freshness")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(3))
                    .withDescription(
                            "It defines the maximum amount of time that the datalake table's content should lag behind updates to the Fluss table. "
                                    + "Based on this target freshness, the Fluss service automatically moves data from the Fluss table and updates to the datalake table, so that the data in the datalake table is kept up to date within this target. "
                                    + "If the data does not need to be as fresh, you can specify a longer target freshness time to reduce costs.");

    public static final ConfigOption<Boolean> TABLE_DATALAKE_AUTO_COMPACTION =
            key("table.datalake.auto-compaction")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, compaction will be triggered automatically when tiering service writes to the datalake. It is disabled by default.");

    public static final ConfigOption<Boolean> TABLE_DATALAKE_AUTO_EXPIRE_SNAPSHOT =
            key("table.datalake.auto-expire-snapshot")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, snapshot expiration will be triggered automatically when tiering service commits to the datalake. It is disabled by default.");

    public static final ConfigOption<Boolean> TABLE_DATALAKE_DELETION_VECTORS_ENABLED =
            key("table.datalake.deletion-vectors.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable derived deletion vectors for the primary key table. "
                                    + "Requires the Iceberg lake format and can only be set when the table is created. "
                                    + "Disabled by default.");

    public static final ConfigOption<MergeEngineType> TABLE_MERGE_ENGINE =
            key("table.merge-engine")
                    .enumType(MergeEngineType.class)
                    .noDefaultValue()
                    .withDescription(
                            "Defines the merge engine for the primary key table. By default, primary key table doesn't have merge engine. "
                                    + "The supported merge engines are `first_row`, `versioned`, and `aggregation`. "
                                    + "The `first_row` merge engine will keep the first row of the same primary key. "
                                    + "The `versioned` merge engine will keep the row with the largest version of the same primary key. "
                                    + "The `aggregation` merge engine will aggregate rows with the same primary key using field-level aggregate functions.");

    public static final ConfigOption<Boolean> TABLE_UPSERT_SKIP_UNCHANGED =
            key("table.upsert.skip-unchanged")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "For a primary key table using the default merge behavior, skip the state write and changelog when the complete candidate row has the same schema ID and serialized row bytes as the stored row. "
                                    + "This also applies to partial updates and partial deletes. "
                                    + "It requires FULL changelog image mode and cannot be combined with row-level KV TTL or a merge engine. As with other tables without a merge engine, OVERWRITE writes are unsupported. "
                                    + "FULL changelog image mode already reads the previous value for every upsert. Comparing it with the complete candidate row adds comparison costs.");

    public static final ConfigOption<String> TABLE_MERGE_ENGINE_VERSION_COLUMN =
            // we may need to introduce "del-column" in the future to support delete operation
            key("table.merge-engine.versioned.ver-column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The column name of the version column for the `versioned` merge engine. "
                                    + "If the merge engine is set to `versioned`, the version column must be set.");

    public static final ConfigOption<DeleteBehavior> TABLE_DELETE_BEHAVIOR =
            key("table.delete.behavior")
                    .enumType(DeleteBehavior.class)
                    .defaultValue(DeleteBehavior.ALLOW)
                    .withDescription(
                            "Defines the delete behavior for the primary key table. "
                                    + "The supported delete behaviors are `allow`, `ignore`, and `disable`. "
                                    + "The `allow` behavior allows normal delete operations (default for default merge engine). "
                                    + "The `ignore` behavior silently skips delete requests without error. "
                                    + "The `disable` behavior rejects delete requests with a clear error message. "
                                    + "For tables with FIRST_ROW, VERSIONED, or AGGREGATION merge engines, this option defaults to `ignore`. "
                                    + "Note: For AGGREGATION merge engine, when set to `allow`, delete operations will remove the entire record.");

    public static final ConfigOption<Long> TABLE_AUTO_INCREMENT_CACHE_SIZE =
            key("table.auto-increment.cache-size")
                    .longType()
                    .defaultValue(100000L)
                    .withDescription(
                            "The cache size of auto-increment IDs fetched from the distributed counter each time. "
                                    + "This value determines the length of the locally cached ID segment. Default: 100000. "
                                    + "A larger cache size may cause significant auto-increment ID gaps, especially when unused cached ID segments are discarded due to TabletServer restarts or abnormal terminations. "
                                    + "Conversely, a smaller cache size increases the frequency of ID fetch requests to the distributed counter, introducing extra network overhead and reducing write throughput and performance.");

    public static final ConfigOption<ChangelogImage> TABLE_CHANGELOG_IMAGE =
            key("table.changelog.image")
                    .enumType(ChangelogImage.class)
                    .defaultValue(ChangelogImage.FULL)
                    .withDescription(
                            "Defines the changelog image mode for the primary key table. "
                                    + "This configuration is inspired by similar settings in database systems like MySQL's binlog_row_image and PostgreSQL's replica identity. "
                                    + "The supported modes are `FULL` (default) and `WAL`. "
                                    + "The `FULL` mode produces both UPDATE_BEFORE and UPDATE_AFTER records for update operations, capturing complete information about updates and allowing tracking of previous values. "
                                    + "The `WAL` mode does not produce UPDATE_BEFORE records. Only INSERT, UPDATE_AFTER (and DELETE if allowed) records are emitted. "
                                    + "When WAL mode is enabled, the default merge engine is used (no merge engine configured), updates are full row updates (not partial update), and the table has no auto-increment columns, sequence groups or deletion vectors, an optimization is applied to skip looking up old values, "
                                    + "and in this case INSERT operations are converted to UPDATE_AFTER events. "
                                    + "This mode reduces storage and transmission costs but loses the ability to track previous values. "
                                    + "This option only affects primary key tables.");

    public static final ConfigOption<String> TABLE_STATISTICS_COLUMNS =
            key("table.statistics.columns")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Configures column-level statistics collection for the table. "
                                    + "By default this option is not set and no column statistics are collected. "
                                    + "The value '*' means collect statistics for all supported columns. "
                                    + "A comma-separated list of column names means collect statistics only for the specified columns. "
                                    + "Supported types include: BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, "
                                    + "STRING, CHAR, DECIMAL, DATE, TIME, TIMESTAMP, and TIMESTAMP_LTZ. "
                                    + "Example: 'id,name,timestamp' to collect statistics only for specified columns. "
                                    + "Note: enabling column statistics requires the V1 batch format. "
                                    + "Downstream consumers must be upgraded to Fluss v1.0+ before enabling this option, "
                                    + "as older versions cannot parse the extended batch format.");

    public static final ConfigOption<Boolean> TABLE_KAFKA_ENABLED =
            key("table.kafka.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to expose this table as a Kafka topic. Requires a non-partitioned "
                                    + "log table using the Arrow log format.");

    public static final ConfigOption<KafkaValueConversionType> TABLE_KAFKA_CONVERT_VALUE_TYPE =
            key("table.kafka.convert.value.type")
                    .enumType(KafkaValueConversionType.class)
                    .defaultValue(KafkaValueConversionType.PARSE_JSON)
                    .withDescription(
                            "How to convert Kafka record values. 'binary' stores the raw bytes in "
                                    + "_kafka_value (BYTES); 'string' decodes UTF-8 text into _kafka_value "
                                    + "(STRING); 'parse_json' parses a JSON object and maps its fields "
                                    + "according to table.kafka.convert.value.layout. Defaults to 'parse_json'.");

    public static final ConfigOption<KafkaValueConversionLayout> TABLE_KAFKA_CONVERT_VALUE_LAYOUT =
            key("table.kafka.convert.value.layout")
                    .enumType(KafkaValueConversionLayout.class)
                    .defaultValue(KafkaValueConversionLayout.FLAT)
                    .withDescription(
                            "How to map JSON object fields when table.kafka.convert.value.type is "
                                    + "'parse_json'. 'flat' maps fields by name to top-level table columns; "
                                    + "'nested' maps them to fields in the _kafka_value column, which must "
                                    + "have ROW type. Defaults to 'flat'. Ignored for 'binary' and 'string' conversion.");

    public static final ConfigOption<KafkaKeyConversionType> TABLE_KAFKA_CONVERT_KEY_TYPE =
            key("table.kafka.convert.key.type")
                    .enumType(KafkaKeyConversionType.class)
                    .noDefaultValue()
                    .withDescription(
                            "How to convert Kafka record keys. Only 'binary' is supported, which stores "
                                    + "raw key bytes in the _kafka_key column of type BYTES. If this column "
                                    + "is declared, keys are stored even when this option is omitted. "
                                    + "Without this column, keys are not stored and this option must be left unset.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Consumer Offsets
    // ------------------------------------------------------------------------

    public static final ConfigOption<MemorySize> OFFSET_METADATA_MAX_BYTES =
            key("server.consumer-offsets.metadata.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4kb"))
                    .withDescription(
                            "The maximum size for a metadata entry associated with an offset commit.");

    public static final ConfigOption<Duration> OFFSETS_RETENTION =
            key("server.consumer-offsets.ttl")
                    .durationType()
                    .defaultValue(Duration.ofDays(7))
                    .withDescription(
                            "The retention period for committed consumer offsets after they become inactive.");

    public static final ConfigOption<Integer> OFFSETS_TABLE_NUM_BUCKETS =
            key("server.consumer-offsets.table.bucket-count")
                    .intType()
                    .defaultValue(16)
                    .withDescription(
                            "The number of buckets for the consumer-offset system table. This value should not change after deployment. "
                                    + "Unlike log tables, each KV bucket leader maintains a separate RocksDB instance, so a large value "
                                    + "introduces overhead for small and medium clusters. Increase it only if the consumer-offset write "
                                    + "load cannot be handled by the default number of bucket leaders.");

    public static final ConfigOption<Integer> OFFSETS_TABLE_REPLICATION_FACTOR =
            key("server.consumer-offsets.table.replication-factor")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The replication factor for the consumer-offset system table. Table creation waits until the cluster has enough tablet servers.");

    public static final ConfigOption<Duration> OFFSET_COMMIT_TIMEOUT =
            key("server.consumer-offsets.commit-timeout")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription(
                            "The maximum time to wait for all replicas to acknowledge an offset commit.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Kv
    // ------------------------------------------------------------------------
    public static final ConfigOption<Duration> KV_SNAPSHOT_INTERVAL =
            key("kv.snapshot.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The interval to perform periodic snapshot for kv data. "
                                    + "The default setting is 10 minutes.");

    public static final ConfigOption<Integer> KV_SNAPSHOT_SCHEDULER_THREAD_NUM =
            key("kv.snapshot.scheduler-thread-num")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "The number of threads that the server uses to schedule snapshot kv data for all the replicas in the server.");

    public static final ConfigOption<Integer> KV_FLUSH_THREAD_NUM =
            key("kv.flush.thread-num")
                    .intType()
                    .defaultValue(10)
                    .withDescription(
                            "The number of threads that the server uses to asynchronously flush primary-key table writes to RocksDB. "
                                    + "The default value is 10.");

    public static final ConfigOption<Integer> KV_DELETION_VECTORS_REBUILD_THREAD_NUM =
            key("kv.deletion-vectors.rebuild-thread-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The number of threads that the server uses to rebuild the deletion vectors of buckets after it became their leader. "
                                    + "The default value is 4.");

    /**
     * @deprecated This option is deprecated. Please use {@link ConfigOptions#SERVER_IO_POOL_SIZE}
     *     instead.
     */
    @Deprecated
    public static final ConfigOption<Integer> KV_SNAPSHOT_TRANSFER_THREAD_NUM =
            key("kv.snapshot.transfer-thread-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The number of threads the server uses to transfer (download and upload) kv snapshot files. "
                                    + "This option is deprecated. Please use server.io-pool.size instead.");

    public static final ConfigOption<Integer> KV_MAX_RETAINED_SNAPSHOTS =
            key("kv.snapshot.num-retained")
                    .intType()
                    .defaultValue(2)
                    .withDescription("The maximum number of completed snapshots to retain.");

    public static final ConfigOption<Duration> KV_SNAPSHOT_LEASE_EXPIRATION_CHECK_INTERVAL =
            key("kv.snapshot.lease.expiration-check-interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(10))
                    .withDescription(
                            "The interval to check the expiration of kv snapshot lease. "
                                    + "The default setting is 10 minutes.");

    public static final ConfigOption<Integer> KV_MAX_BACKGROUND_THREADS =
            key("kv.rocksdb.thread.num")
                    .intType()
                    .defaultValue(-1)
                    .withDescription(
                            "`max_background_jobs` sizes RocksDB's global `Env::Default()` background thread pools "
                                    + "shared by all KV bucket RocksDB instances on a TabletServer and limits "
                                    + "concurrent flush and compaction jobs across the TabletServer. "
                                    + "The default (`-1`) uses the CPU count available to the JVM: "
                                    + "`clamp(floor(3 * vCPUs / 4), 2, 16)` (2 cores: 2, 4 cores: 3, "
                                    + "8 cores: 6, 16 cores: 12, 22 or more cores: 16). "
                                    + "Any positive integer overrides automatic sizing. "
                                    + "This requires a TabletServer restart to take effect.");

    public static final ConfigOption<Integer> KV_MAX_OPEN_FILES =
            key("kv.rocksdb.files.open")
                    .intType()
                    .defaultValue(-1)
                    .withDescription(
                            "The maximum number of open files (per  bucket of table) that can be used by the DB, `-1` means no limit. "
                                    + "The default value is `-1`.");

    public static final ConfigOption<Boolean> KV_USE_DIRECT_READS =
            key("kv.rocksdb.use-direct-reads")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to use direct I/O for RocksDB SST reads. "
                                    + "This applies to primary key tables, does not affect WAL or MANIFEST I/O, "
                                    + "and requires a TabletServer restart to take effect. "
                                    + "The default value is `false`.");

    public static final ConfigOption<Boolean> KV_USE_DIRECT_IO_FOR_FLUSH_AND_COMPACTION =
            key("kv.rocksdb.use-direct-io-for-flush-and-compaction")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to use direct I/O for RocksDB SST reads and writes during flush and compaction. "
                                    + "This applies to primary key tables, does not affect WAL or MANIFEST I/O, "
                                    + "and requires a TabletServer restart to take effect. "
                                    + "The default value is `false`.");

    public static final ConfigOption<MemorySize> KV_COMPACTION_READAHEAD_SIZE =
            key("kv.rocksdb.compaction.readahead-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(2))
                    .withDescription(
                            "The amount of data to prefetch when reading RocksDB SST files during compaction. "
                                    + "A value of `0` disables compaction readahead. "
                                    + "This applies to primary key tables and requires a TabletServer restart to take effect. "
                                    + "The default value is `2MB`.");

    public static final ConfigOption<MemorySize> KV_LOG_MAX_FILE_SIZE =
            key("kv.rocksdb.log.max-file-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("25mb"))
                    .withDescription(
                            "The maximum size of RocksDB's file used for information logging. "
                                    + "If the log files becomes larger than this, a new file will be created. "
                                    + "If 0, all logs will be written to one log file. "
                                    + "The default maximum file size is `25MB`. ");

    public static final ConfigOption<Integer> KV_LOG_FILE_NUM =
            key("kv.rocksdb.log.file-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The maximum number of files RocksDB should keep for information logging (Default setting: 4).");

    public static final ConfigOption<String> KV_LOG_DIR =
            key("kv.rocksdb.log.dir")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The directory for RocksDB's information logging files. "
                                    + "If empty (Fluss default setting), log files will be in the same directory as the Fluss log. "
                                    + "If non-empty, this directory will be used and the data directory's absolute path will be used as the prefix of the log file name. "
                                    + "If setting this option as a non-existing location, e.g `/dev/null`, RocksDB will then create the log under its own database folder as before.");

    public static final ConfigOption<InfoLogLevel> KV_LOG_LEVEL =
            key("kv.rocksdb.log.level")
                    .enumType(InfoLogLevel.class)
                    .defaultValue(INFO_LEVEL)
                    .withDescription(
                            String.format(
                                    "The specified information logging level for RocksDB. "
                                            + "Candidate log level is %s. If unset, Fluss will use %s. "
                                            + "Note: RocksDB info logs will not be written to the Fluss's tablet server logs and there "
                                            + "is no rolling strategy, unless you configure %s, %s, and %s accordingly. "
                                            + "Without a rolling strategy, it may lead to uncontrolled "
                                            + "disk space usage if configured with increased log levels! "
                                            + "There is no need to modify the RocksDB log level, unless for troubleshooting RocksDB.",
                                    Arrays.toString(InfoLogLevel.values()),
                                    INFO_LEVEL,
                                    KV_LOG_DIR.key(),
                                    KV_LOG_MAX_FILE_SIZE.key(),
                                    KV_LOG_FILE_NUM.key()));

    public static final ConfigOption<MemorySize> KV_WRITE_BATCH_SIZE =
            key("kv.rocksdb.write-batch-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("2mb"))
                    .withDescription(
                            "The max size of the consumed memory for RocksDB batch write, "
                                    + "will flush just based on item count if this config set to 0.");

    public static final ConfigOption<MemorySize> KV_SHARED_RATE_LIMITER_BYTES_PER_SEC =
            key("kv.rocksdb.shared-rate-limiter.bytes-per-sec")
                    .memoryType()
                    .defaultValue(new MemorySize(Long.MAX_VALUE))
                    .withDescription(
                            "The shared rate limit in bytes per second for RocksDB flush and compaction operations "
                                    + "across all RocksDB instances in the TabletServer. "
                                    + "All KV tablets share a single global RateLimiter to prevent disk IO from being saturated. "
                                    + "The RateLimiter is always enabled. The default value is Long.MAX_VALUE (effectively unlimited). "
                                    + "Set to a lower value (e.g., 100MB) to limit the rate.");

    public static final ConfigOption<MemorySize> KV_ROCKSDB_MANAGED_MEMORY_MAX_SIZE =
            key("kv.rocksdb.managed-memory.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.ZERO)
                    .withDescription(
                            "Maximum capacity target of the TabletServer's managed RocksDB memory pool. Zero uses legacy memory settings.");

    public static final ConfigOption<MemorySize> KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA =
            key("kv.rocksdb.managed-memory.max-budget-per-replica")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(192))
                    .withDescription(
                            "Maximum contribution to the shared memory pool's capacity target per KV replica opening or holding a local RocksDB instance.");

    public static final ConfigOption<Double>
            KV_ROCKSDB_MANAGED_MEMORY_WRITE_BUFFER_FLUSH_THRESHOLD_RATIO =
                    key("kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio")
                            .doubleType()
                            .defaultValue(0.4)
                            .withDescription(
                                    "Shared write buffer flush threshold as a finite fraction in (0, 1] of the current managed pool capacity.");

    public static final ConfigOption<MemorySize> KV_SHARED_BLOCK_CACHE_SIZE =
            key("kv.rocksdb.shared-block-cache.size")
                    .memoryType()
                    .defaultValue(MemorySize.ZERO)
                    .withDescription(
                            "Soft capacity of the legacy shared RocksDB block cache in a TabletServer. "
                                    + "Zero disables the legacy shared cache. Managed RocksDB memory ignores this setting.");

    public static final ConfigOption<MemorySize> KV_SHARED_WRITE_BUFFER_SIZE =
            key("kv.rocksdb.shared-write-buffer.size")
                    .memoryType()
                    .defaultValue(MemorySize.ZERO)
                    .withDescription(
                            "Legacy shared RocksDB memtable flush threshold across KV tablets in a TabletServer. "
                                    + "Zero disables the legacy shared write buffer manager. Managed RocksDB memory ignores this setting. "
                                    + "Changes require a TabletServer restart.");

    // --------------------------------------------------------------------------
    // Provided configurable ColumnFamilyOptions within Fluss
    // --------------------------------------------------------------------------

    public static final ConfigOption<CompactionStyle> KV_COMPACTION_STYLE =
            key("kv.rocksdb.compaction.style")
                    .enumType(CompactionStyle.class)
                    .defaultValue(LEVEL)
                    .withDescription(
                            String.format(
                                    "The specified compaction style for DB. Candidate compaction style is %s, %s, %s or %s, "
                                            + "and Fluss chooses `%s` as default style.",
                                    LEVEL.name(),
                                    FIFO.name(),
                                    UNIVERSAL.name(),
                                    NONE.name(),
                                    LEVEL.name()));

    public static final ConfigOption<Boolean> KV_USE_DYNAMIC_LEVEL_SIZE =
            key("kv.rocksdb.compaction.level.use-dynamic-size")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, RocksDB will pick target size of each level dynamically. From an empty DB, "
                                    + "RocksDB would make last level the base level, which means merging L0 data into the last level, "
                                    + "until it exceeds max_bytes_for_level_base. And then repeat this process for second last level and so on. "
                                    + "The default value is `false`. "
                                    + "For more information, please refer to %s https://github.com/facebook/rocksdb/wiki/Leveled-Compaction#level_compaction_dynamic_level_bytes-is-true"
                                    + "RocksDB's doc.");

    public static final ConfigOption<List<KvCompressionType>> KV_COMPRESSION_PER_LEVEL =
            key("kv.rocksdb.compression.per.level")
                    .enumType(KvCompressionType.class)
                    .asList()
                    .defaultValues(
                            KvCompressionType.LZ4,
                            KvCompressionType.LZ4,
                            KvCompressionType.LZ4,
                            KvCompressionType.LZ4,
                            KvCompressionType.LZ4,
                            KvCompressionType.ZSTD,
                            KvCompressionType.ZSTD)
                    .withDescription(
                            "A comma-separated list of Compression Type. Different levels can have different "
                                    + "compression policies. In many cases, lower levels use fast compression algorithms,"
                                    + " while higher levels with more data use slower but more effective compression algorithms. "
                                    + "The N th element in the List corresponds to the compression type of the level N-1"
                                    + "When `kv.rocksdb.compaction.level.use-dynamic-size` is true, compression_per_level[0] still determines L0, but other "
                                    + "elements are based on the base level and may not match the level seen in the info log. "
                                    + "Note: If the List size is smaller than the level number, the undefined lower level uses the last Compression Type in the List. "
                                    + "The optional values include NO, SNAPPY, LZ4, ZSTD. "
                                    + "For more information about compression type, please refer to doc https://github.com/facebook/rocksdb/wiki/Compression. "
                                    + "The default value is ‘LZ4,LZ4,LZ4,LZ4,LZ4,ZSTD,ZSTD’, indicates there is lz4 compaction of level0 and level4，"
                                    + "ZSTD compaction algorithm is used from level5 to level6. "
                                    + "LZ4 is a lightweight compression algorithm so it usually strikes a good balance between space and CPU usage.  "
                                    + "ZSTD is more space save than LZ4, but it is more CPU-intensive. "
                                    + "Different machines deploy compaction modes according to CPU and I/O resources. The default value is for the scenario that "
                                    + "CPU resources are adequate. If you find the IO pressure of the system is not big when writing a lot of data,"
                                    + " but CPU resources are inadequate, you can exchange I/O resources for CPU resources and change the compaction mode to `NO,NO,NO,LZ4,LZ4,ZSTD,ZSTD`. ");

    public static final ConfigOption<MemorySize> KV_TARGET_FILE_SIZE_BASE =
            key("kv.rocksdb.compaction.level.target-file-size-base")
                    .memoryType()
                    .defaultValue(MemorySize.parse("64mb"))
                    .withDescription(
                            "The target file size for compaction, which determines a level-1 file size. "
                                    + "The default value is `64MB`.");

    public static final ConfigOption<MemorySize> KV_MAX_SIZE_LEVEL_BASE =
            key("kv.rocksdb.compaction.level.max-size-level-base")
                    .memoryType()
                    .defaultValue(MemorySize.parse("256mb"))
                    .withDescription(
                            "The upper-bound of the total size of level base files in bytes. "
                                    + "The default value is `256MB`.");

    public static final ConfigOption<MemorySize> KV_WRITE_BUFFER_SIZE =
            key("kv.rocksdb.writebuffer.size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("64mb"))
                    .withDescription(
                            "The amount of data built up in memory (backed by an unsorted log on disk) "
                                    + "before converting to a sorted on-disk files. The default writebuffer size is `64MB`.");

    public static final ConfigOption<Integer> KV_MAX_WRITE_BUFFER_NUMBER =
            key("kv.rocksdb.writebuffer.count")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "The maximum number of write buffers that are built up in memory. "
                                    + "The default value is `2`.");

    public static final ConfigOption<Integer> KV_MIN_WRITE_BUFFER_NUMBER_TO_MERGE =
            key("kv.rocksdb.writebuffer.number-to-merge")
                    .intType()
                    .defaultValue(1)
                    .withDescription(
                            "The minimum number of write buffers that will be merged together before writing to storage. "
                                    + "The default value is `1`.");

    public static final ConfigOption<MemorySize> KV_BLOCK_SIZE =
            key("kv.rocksdb.block.blocksize")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4kb"))
                    .withDescription(
                            "The approximate size (in bytes) of user data packed per block. "
                                    + "The default blocksize is `4KB`.");

    public static final ConfigOption<MemorySize> KV_METADATA_BLOCK_SIZE =
            key("kv.rocksdb.block.metadata-blocksize")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4kb"))
                    .withDescription(
                            "Approximate size of partitioned metadata packed per block. "
                                    + "Currently applied to indexes block when partitioned index/filters option is enabled. "
                                    + "The default blocksize is `4KB`.");

    public static final ConfigOption<MemorySize> KV_BLOCK_CACHE_SIZE =
            key("kv.rocksdb.block.cache-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("8mb"))
                    .withDescription(
                            "Capacity of each private RocksDB block cache. "
                                    + "A shared cache takes precedence when enabled through legacy or managed memory settings.");

    public static final ConfigOption<Boolean> KV_USE_BLOOM_FILTER =
            key("kv.rocksdb.use-bloom-filter")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Adds whole-key entries to Bloom filters in new SST files. "
                                    + "This setting is independent of `kv.rocksdb.use-prefix-bloom-filter`.");

    public static final ConfigOption<Boolean> KV_USE_PREFIX_BLOOM_FILTER =
            key("kv.rocksdb.use-prefix-bloom-filter")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Adds prefix entries to Bloom filters for primary-key KV tables whose bucket keys "
                                    + "form a supported strict prefix of the physical primary key. "
                                    + "This setting is independent of `kv.rocksdb.use-bloom-filter`. "
                                    + "Unsupported key layouts and historical KV state retain their existing behavior, "
                                    + "with fallback reasons logged at DEBUG. Restart TabletServers to apply to existing KV instances. "
                                    + "New SST files acquire these filters during flush and compaction. Existing SSTs remain readable.");

    public static final ConfigOption<Double> KV_BLOOM_FILTER_BITS_PER_KEY =
            key("kv.rocksdb.bloom-filter.bits-per-key")
                    .doubleType()
                    .defaultValue(10.0)
                    .withDescription(
                            "Bits per key that bloom filter will use, this only take effect when bloom filter is used. "
                                    + "The default value is 10.0.");

    /**
     * @deprecated RocksDB no longer supports building block-based Bloom filters.
     */
    @Deprecated
    public static final ConfigOption<Boolean> KV_BLOOM_FILTER_BLOCK_BASED_MODE =
            key("kv.rocksdb.bloom-filter.block-based-mode")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Deprecated. RocksDB no longer supports building block-based Bloom filters. "
                                    + "Fluss ignores this option.");

    @ConfigOverrideDefault("false (legacy), true (managed)")
    public static final ConfigOption<Boolean> KV_CACHE_INDEX_AND_FILTER_BLOCKS =
            key("kv.rocksdb.block.cache-index-and-filter-blocks")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Stores index and filter blocks in the block cache alongside data blocks. "
                                    + "Defaults to false in legacy mode. "
                                    + "Managed RocksDB memory always caches these blocks regardless of this option.");

    @ConfigOverrideDefault("false (legacy), true (managed)")
    public static final ConfigOption<Boolean> KV_PARTITIONED_INDEX_FILTERS =
            key("kv.rocksdb.block.partitioned-index-filters")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Enables partitioned indexes and partitions any whole-key or prefix Bloom filters "
                                    + "enabled for the table. Managed RocksDB memory always enables partitioning. "
                                    + "Requires a positive `kv.rocksdb.block.metadata-blocksize`. "
                                    + "Only newly generated SSTs "
                                    + "use this format; existing SSTs remain readable when this option is enabled or disabled. "
                                    + "Partitions use the block cache even when metadata caching is disabled. "
                                    + "Takes effect when opening a RocksDB instance.");

    public static final ConfigOption<Boolean> KV_CACHE_INDEX_AND_FILTER_BLOCKS_WITH_HIGH_PRIORITY =
            key("kv.rocksdb.block.cache-index-and-filter-blocks-with-high-priority")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Gives cached index and filter blocks a higher initial eviction countdown. "
                                    + "Takes effect when opening a RocksDB instance.");

    @ConfigOverrideDefault("false (legacy), true (managed)")
    public static final ConfigOption<Boolean> KV_PIN_L0_FILTER_AND_INDEX_BLOCKS_IN_CACHE =
            key("kv.rocksdb.block.pin-l0-filter-and-index-blocks-in-cache")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Pins index and filter blocks for eligible L0 SSTs in the block cache, including lower-level partitions. "
                                    + "Defaults to false in legacy mode. "
                                    + "Managed RocksDB memory always pins these blocks regardless of this option.");

    public static final ConfigOption<Boolean> KV_PIN_TOP_LEVEL_INDEX_AND_FILTER =
            key("kv.rocksdb.block.pin-top-level-index-and-filter")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Pins the top-level blocks of partitioned indexes and filters in the block cache. "
                                    + "Managed RocksDB memory always pins these blocks regardless of this option.");

    public static final ConfigOption<Boolean> KV_ROCKSDB_BLOB_ENABLED =
            key("kv.rocksdb.blob.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to enable RocksDB integrated BlobDB (KV separation) for primary-key tables. "
                                    + "When enabled, values larger than or equal to 'kv.rocksdb.blob.min-size' are stored in separate '.blob' files "
                                    + "instead of inline in LSM SST files, reducing compaction write amplification for large-value workloads. "
                                    + "Existing SST and blob files remain readable when this option is toggled. "
                                    + "Takes effect when opening a RocksDB instance. "
                                    + "Note: Snapshots containing '.blob' files require clients using 'fluss-rocksdbjni' and are not readable by legacy FRocksDB 6.20.3 readers. "
                                    + "The default value is `false`.");

    public static final ConfigOption<MemorySize> KV_ROCKSDB_BLOB_MIN_SIZE =
            key("kv.rocksdb.blob.min-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("4kb"))
                    .withDescription(
                            "The minimum value size to store in separate RocksDB '.blob' files when BlobDB is enabled. "
                                    + "Values smaller than this threshold remain inlined in SST files. "
                                    + "Setting to `0b` stores all values in blob files. "
                                    + "The default value is `4KB`.");

    public static final ConfigOption<MemorySize> KV_ROCKSDB_BLOB_FILE_SIZE =
            key("kv.rocksdb.blob.file-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("256mb"))
                    .withDescription(
                            "The target size limit for each RocksDB '.blob' file when BlobDB is enabled. "
                                    + "Must be positive. The default value is `256MB`.");

    public static final ConfigOption<KvCompressionType> KV_ROCKSDB_BLOB_COMPRESSION_TYPE =
            key("kv.rocksdb.blob.compression-type")
                    .enumType(KvCompressionType.class)
                    .defaultValue(KvCompressionType.LZ4)
                    .withDescription(
                            "The compression algorithm used for RocksDB '.blob' files when BlobDB is enabled. "
                                    + "The optional values include NO, SNAPPY, LZ4, ZSTD. "
                                    + "The default value is `LZ4`.");

    public static final ConfigOption<Boolean> KV_ROCKSDB_BLOB_GC_ENABLED =
            key("kv.rocksdb.blob.gc.enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to enable background garbage collection for RocksDB '.blob' files during compaction "
                                    + "when BlobDB is enabled. The default value is `true`.");

    public static final ConfigOption<Double> KV_ROCKSDB_BLOB_GC_AGE_CUTOFF =
            key("kv.rocksdb.blob.gc.age-cutoff")
                    .doubleType()
                    .defaultValue(0.25)
                    .withDescription(
                            "The age cutoff ratio in [0.0, 1.0] for RocksDB BlobDB garbage collection. "
                                    + "The oldest fraction of blob files up to this cutoff are eligible for garbage collection during compaction. "
                                    + "The default value is `0.25`.");

    public static final ConfigOption<Double> KV_ROCKSDB_BLOB_GC_FORCE_THRESHOLD =
            key("kv.rocksdb.blob.gc.force-threshold")
                    .doubleType()
                    .defaultValue(1.0)
                    .withDescription(
                            "The garbage ratio threshold in [0.0, 1.0] above which eligible blob files are forced to be "
                                    + "garbage-collected during compaction. Setting a lower value (e.g., `0.5`) reclaims space more aggressively "
                                    + "for update-heavy workloads; `1.0` disables forced garbage collection. "
                                    + "The default value is `1.0`.");

    public static final ConfigOption<MemorySize> KV_ROCKSDB_BLOB_COMPACTION_READAHEAD_SIZE =
            key("kv.rocksdb.blob.compaction-readahead-size")
                    .memoryType()
                    .defaultValue(MemorySize.ofMebiBytes(2))
                    .withDescription(
                            "The amount of data to prefetch when reading RocksDB '.blob' files during compaction and blob garbage collection. "
                                    + "A value of `0b` disables blob compaction readahead. "
                                    + "The default value is `2MB`.");

    public static final ConfigOption<Integer> KV_ROCKSDB_BLOB_FILE_STARTING_LEVEL =
            key("kv.rocksdb.blob.file-starting-level")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "The lowest LSM level at which RocksDB separates large values into '.blob' files when BlobDB is enabled. "
                                    + "Must be non-negative; `0` enables blob file creation starting at memtable flush (L0). "
                                    + "The default value is `0`.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for Kv recovering
    // ------------------------------------------------------------------------
    public static final ConfigOption<MemorySize> KV_RECOVER_LOG_RECORD_BATCH_MAX_SIZE =
            key("kv.recover.log-record-batch.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription(
                            "The max fetch size for fetching log to apply to kv during recovering kv.");

    public static final ConfigOption<Integer> KV_RECOVERY_REMOTE_LOG_PREFETCH_NUM =
            key("kv.recover.remote-log.prefetch-num")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "The maximum number of remote log segments that can be downloaded "
                                    + "but not yet consumed during KV recovery. A larger value "
                                    + "overlaps more remote storage downloads with consumption, "
                                    + "at the cost of extra local disk usage. Setting to 1 keeps "
                                    + "the historical behavior (one-step prefetch).");

    public static final ConfigOption<Integer> KV_RECOVERY_REMOTE_LOG_DOWNLOAD_THREADS =
            key("kv.recover.remote-log.download-threads")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "The number of threads used to download remote log segments during "
                                    + "KV recovery. Should be less than or equal to "
                                    + "'kv.recover.remote-log.prefetch-num'.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for KV backpressure
    // ------------------------------------------------------------------------

    public static final ConfigOption<Integer> KV_BACKPRESSURE_L0_SLOWDOWN_TRIGGER =
            key("kv.backpressure.l0-slowdown-trigger")
                    .intType()
                    .defaultValue(8)
                    .withDescription(
                            "The L0 file count at which Fluss starts emitting proactive backpressure to clients. "
                                    + "This value should be lower than the underlying storage engine's own "
                                    + "L0 slowdown trigger (RocksDB level0_slowdown_writes_trigger, default 20), "
                                    + "so that clients begin throttling before the storage engine is forced to throttle itself. "
                                    + "The gap between this value and the storage trigger forms the throttle ramp-up window.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for metrics
    // ------------------------------------------------------------------------
    public static final ConfigOption<List<String>> METRICS_REPORTERS =
            key("metrics.reporters")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "An optional list of reporter names. "
                                    + "If configured, only reporters whose name matches in the list will be started");

    public static final ConfigOption<String> METRICS_REPORTER_PROMETHEUS_PORT =
            key("metrics.reporter.prometheus.port")
                    .stringType()
                    .defaultValue("9249")
                    .withDescription(
                            "The port the Prometheus reporter listens on."
                                    + "In order to be able to run several instances of the reporter "
                                    + "on one host (e.g. when one TabletServer is colocated with "
                                    + "the CoordinatorServer) it is advisable to use a port range "
                                    + "like 9250-9260.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for prometheus push gateway reporter
    // ------------------------------------------------------------------------
    public static final ConfigOption<String> METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_HOST_URL =
            key("metrics.reporter.prometheus-push.host-url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The PushGateway server host URL including scheme, host name, and port.");

    public static final ConfigOption<String> METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_JOB_NAME =
            key("metrics.reporter.prometheus-push.job-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The job name under which metrics will be pushed");

    public static final ConfigOption<Boolean>
            METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_RANDOM_JOB_NAME_SUFFIX =
                    key("metrics.reporter.prometheus-push.random-job-name-suffix")
                            .booleanType()
                            .defaultValue(true)
                            .withDescription(
                                    "Specifies whether a random suffix should be appended to the job name. "
                                            + "This is useful when multiple instances of the reporter "
                                            + "are running on the same host.");

    public static final ConfigOption<Boolean>
            METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_DELETE_ON_SHUTDOWN =
                    key("metrics.reporter.prometheus-push.delete-on-shutdown")
                            .booleanType()
                            .defaultValue(true)
                            .withDescription(
                                    "Specifies whether to delete metrics from the PushGateway on shutdown. Fluss will try its best to delete the metrics but this is not guaranteed.");

    public static final ConfigOption<String> METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_GROUPING_KEY =
            key("metrics.reporter.prometheus-push.grouping-key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Specifies the grouping key which is the group and global labels of all metrics. The label name and value are separated by '=', and labels are separated by ';', e.g., k1=v1;k2=v2.");

    public static final ConfigOption<Duration>
            METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_PUSH_INTERVAL =
                    key("metrics.reporter.prometheus-push.push-interval")
                            .durationType()
                            .defaultValue(Duration.ofSeconds(10))
                            .withDescription(
                                    "The interval of pushing metrics to Prometheus PushGateway.");

    public static final ConfigOption<String> METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_USERNAME =
            key("metrics.reporter.prometheus-push.username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The username for Basic Auth of the Prometheus PushGateway. "
                                    + "Leave it unset to disable authentication.");

    public static final ConfigOption<Password> METRICS_REPORTER_PROMETHEUS_PUSHGATEWAY_PASSWORD =
            key("metrics.reporter.prometheus-push.password")
                    .passwordType()
                    .noDefaultValue()
                    .withDescription(
                            "The password for Basic Auth of the Prometheus PushGateway. "
                                    + "Only takes effect when username is configured. "
                                    + "The value is automatically redacted when the configuration "
                                    + "is logged or displayed.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for jmx reporter
    // ------------------------------------------------------------------------
    public static final ConfigOption<String> METRICS_REPORTER_JMX_HOST =
            key("metrics.reporter.jmx.port")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The port for "
                                    + "the JMXServer that JMX clients can connect to. If not set, the JMXServer won't start. "
                                    + "In order to be able to run several instances of the reporter "
                                    + "on one host (e.g. when one TabletServer is colocated with "
                                    + "the CoordinatorServer) it is advisable to use a port range "
                                    + "like 9990-9999.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for influxdb reporter
    // ------------------------------------------------------------------------
    public static final ConfigOption<String> METRICS_REPORTER_INFLUXDB_VERSION =
            key("metrics.reporter.influxdb.version")
                    .stringType()
                    .defaultValue("v3")
                    .withDescription(
                            "The InfluxDB version to connect to. Supported values are 'v2' and 'v3'. "
                                    + "For InfluxDB v2, the 'org' configuration is required; for InfluxDB v3, it is not needed.");

    public static final ConfigOption<String> METRICS_REPORTER_INFLUXDB_HOST_URL =
            key("metrics.reporter.influxdb.host-url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The InfluxDB server host URL including scheme, host name, and port.");

    public static final ConfigOption<String> METRICS_REPORTER_INFLUXDB_BUCKET =
            key("metrics.reporter.influxdb.bucket")
                    .stringType()
                    .noDefaultValue()
                    .withFallbackKeys("metrics.reporter.influxdb.database")
                    .withDescription("The InfluxDB bucket/database name.");

    public static final ConfigOption<String> METRICS_REPORTER_INFLUXDB_ORG =
            key("metrics.reporter.influxdb.org")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The InfluxDB organization name. Required for InfluxDB v2, not needed for InfluxDB v3.");

    public static final ConfigOption<String> METRICS_REPORTER_INFLUXDB_TOKEN =
            key("metrics.reporter.influxdb.token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The InfluxDB authentication token.");

    public static final ConfigOption<Duration> METRICS_REPORTER_INFLUXDB_PUSH_INTERVAL =
            key("metrics.reporter.influxdb.push-interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(10))
                    .withDescription("The interval of reporting metrics to InfluxDB.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for lakehouse storage
    // ------------------------------------------------------------------------
    public static final ConfigOption<Boolean> DATALAKE_ENABLED =
            key("datalake.enabled")
                    .booleanType()
                    .noDefaultValue()
                    .withDescription(
                            "Whether the Fluss cluster is ready to create and manage lakehouse tables. "
                                    + "If unset, Fluss keeps the legacy behavior where configuring `datalake.format` "
                                    + "also enables lakehouse tables. If set to `false`, Fluss pre-binds the lake format "
                                    + "for newly created tables but does not allow lakehouse tables yet. If set to `true`, "
                                    + "Fluss fully enables lakehouse tables. When this option is explicitly set to `true`, "
                                    + "`datalake.format` must also be configured.");

    public static final ConfigOption<DataLakeFormat> DATALAKE_FORMAT =
            key("datalake.format")
                    .enumType(DataLakeFormat.class)
                    .noDefaultValue()
                    .withDescription(
                            "The datalake format used by Fluss as lakehouse storage. Currently, supported formats are Paimon, Iceberg, Hudi, and Lance. "
                                    + "In the future, more kinds of data lake format will be supported, such as DeltaLake.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for tiering service
    // ------------------------------------------------------------------------

    public static final ConfigOption<Boolean> LAKE_TIERING_AUTO_EXPIRE_SNAPSHOT =
            key("lake.tiering.auto-expire-snapshot")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "If true, snapshot expiration will be triggered automatically when tiering service commits to the datalake, "
                                    + "even if "
                                    + ConfigOptions.TABLE_DATALAKE_AUTO_EXPIRE_SNAPSHOT
                                    + " is false.");

    public static final ConfigOption<Boolean> LAKE_TIERING_PARTITION_MARK_DONE_ENABLED =
            key("lake.tiering.partition.mark-done.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether the tiering service marks idle partitions of tiered partitioned tables as done. "
                                    + "Disabled by default. When enabled, mark-done uses the actual lake table's options "
                                    + "(e.g. 'partition.idle-time-to-done' on the Paimon table).");

    public static final ConfigOption<String> LAKE_TIERING_IO_TMP_DIRS =
            key("lake.tiering.io.tmp.dirs")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Local directory or directories that are used by the lake tiering service for temporary IO files. "
                                    + "Multiple directories can be separated by comma or the system path separator. "
                                    + "If not configured and the tiering service runs in a Flink job, Fluss uses "
                                    + "Flink's IO temporary directories with a 'fluss' child directory.");

    public static final ConfigOption<Integer> LAKE_TIERING_COMMIT_THREAD_NUM =
            key("lake.tiering.commit-thread-num")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "The number of threads the tiering service uses to commit tables concurrently. Must be positive.");

    // ------------------------------------------------------------------------
    //  ConfigOptions for fluss kafka
    // ------------------------------------------------------------------------
    public static final ConfigOption<Boolean> KAFKA_ENABLED =
            key("kafka.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether enable fluss kafka. Disabled by default. "
                                    + "When this option is set to true, the fluss kafka will be enabled.");

    public static final ConfigOption<List<String>> KAFKA_LISTENER_NAMES =
            key("kafka.listener.names")
                    .stringType()
                    .asList()
                    .defaultValues("KAFKA")
                    .withDescription(
                            "The listener names for Kafka wire protocol communication. Support multiple listener names, separated by comma.");

    public static final ConfigOption<String> KAFKA_DEFAULT_DATABASE =
            key("kafka.default.database")
                    .stringType()
                    .defaultValue("fluss")
                    .withDescription(
                            "Default database for unqualified Kafka topic names. Fully qualified names may "
                                    + "access other databases. When Kafka is enabled, the coordinator creates "
                                    + "the configured database if missing, including 'fluss'. With Kafka disabled, "
                                    + "native initialization creates 'fluss' only when the cluster has no databases.");

    /**
     * Compaction style for Fluss's kv, which is same to rocksdb's, but help use avoid including
     * rocksdb dependency when only need include this common module.
     */
    public enum CompactionStyle {
        LEVEL,
        UNIVERSAL,
        FIFO,
        NONE,
    }

    /**
     * Compaction style for Fluss's kv, which is same to rocksdb's, but help use avoid including
     * rocksdb dependency when only need include this common module.
     */
    public enum InfoLogLevel {
        DEBUG_LEVEL,
        INFO_LEVEL,
        WARN_LEVEL,
        ERROR_LEVEL,
        FATAL_LEVEL,
        HEADER_LEVEL,
        NUM_INFO_LOG_LEVELS,
    }

    /** Append only row bucket assigner for Fluss writer. */
    public enum NoKeyAssigner {
        ROUND_ROBIN,
        STICKY
    }

    /** Compression type for Fluss's kv. Currently only exposes the following compression type. */
    public enum KvCompressionType {
        NO,
        SNAPPY,
        LZ4,
        ZSTD
    }

    // ------------------------------------------------------------------------
    //  ConfigOptions Registry and Utilities
    // ------------------------------------------------------------------------

    /**
     * Holder class for lazy initialization of ConfigOptions registry. This ensures that the
     * registry is initialized only when first accessed, and guarantees that all ConfigOption fields
     * are already initialized (since static initialization happens in declaration order).
     */
    private static class ConfigOptionsHolder {
        private static final Map<String, ConfigOption<?>> CONFIG_OPTIONS_BY_KEY;

        static {
            Map<String, ConfigOption<?>> options = new HashMap<>();
            Field[] fields = ConfigOptions.class.getFields();
            for (Field field : fields) {
                if (!ConfigOption.class.isAssignableFrom(field.getType())) {
                    continue;
                }
                try {
                    ConfigOption<?> configOption = (ConfigOption<?>) field.get(null);
                    options.put(configOption.key(), configOption);
                } catch (IllegalAccessException e) {
                    // Ignore fields that cannot be accessed
                }
            }
            CONFIG_OPTIONS_BY_KEY = Collections.unmodifiableMap(options);
        }
    }

    /**
     * Gets the ConfigOption for a given key.
     *
     * @param key the configuration key
     * @return the ConfigOption if found, null otherwise
     */
    @Internal
    public static ConfigOption<?> getConfigOption(String key) {
        return ConfigOptionsHolder.CONFIG_OPTIONS_BY_KEY.get(key);
    }

    /** Remote data dir select strategy for Fluss. */
    public enum RemoteDataDirStrategy {
        ROUND_ROBIN,
        WEIGHTED_ROUND_ROBIN
    }
}
