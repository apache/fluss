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

package org.apache.fluss.rpc.protocol;

import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.fluss.rpc.protocol.ApiKeys.ApiVisibility.PRIVATE;
import static org.apache.fluss.rpc.protocol.ApiKeys.ApiVisibility.PUBLIC;

/** Identifiers for all the Fluss wire protocol APIs. */
public enum ApiKeys {
    // reserve 0~999 for kafka protocol compatibility
    API_VERSIONS(1000, 0, 0, PUBLIC),
    CREATE_DATABASE(1001, 0, 0, PUBLIC),
    DROP_DATABASE(1002, 0, 0, PUBLIC),
    LIST_DATABASES(1003, 0, 0, PUBLIC),
    DATABASE_EXISTS(1004, 0, 0, PUBLIC),
    // Version 1: supports secondary index declarations.
    // Version 2: the coordinator preserves sequence groups in the table schema.
    CREATE_TABLE(1005, 0, 2, PUBLIC),
    DROP_TABLE(1006, 0, 0, PUBLIC),
    GET_TABLE_INFO(1007, 0, 0, PUBLIC),
    LIST_TABLES(1008, 0, 0, PUBLIC),
    LIST_PARTITION_INFOS(1009, 0, 0, PUBLIC),
    TABLE_EXISTS(1010, 0, 0, PUBLIC),
    GET_TABLE_SCHEMA(1011, 0, 0, PUBLIC),
    GET_METADATA(1012, 0, 0, PUBLIC),
    // Version 1: table deletions carry the actual table ID and an explicit deletion flag.
    UPDATE_METADATA(1013, 0, 1, PRIVATE),
    // Version 1: Supports original_partition_name in requests and responses for historical writes.
    PRODUCE_LOG(1014, 0, 1, PUBLIC),
    // Version 1: Supports Variant field projection hints in fetch requests.
    // Version 2: Supports read_mode for synchronous secondary index watermark reads.
    FETCH_LOG(1015, 0, 2, PUBLIC),

    // Version 0: Uses lake's encoder for primary key encoding (legacy behavior).
    // Version 1: Uses CompactedKeyEncoder for primary key encoding when bucket key differs from
    //            primary key, enabling prefix lookup support.
    // Version 2: Understands the STORAGE_BACKPRESSURE_EXCEPTION error code (72) returned when the
    //            KV storage engine rejects a write under pressure; older versions receive the
    //            retriable KV_STORAGE_EXCEPTION instead.
    // Version 3: Supports original_partition_name in requests and responses for historical writes.
    // Version 4: Adds optional per-record MutationType byte (enabled by batch attributes bit 0)
    //            to KvRecord format, enabling UPSERT/DELETE/RETRACT identification per record.
    // Version 5: Supports ordered primary keys.
    PUT_KV(1016, 0, 5, PUBLIC),

    // Version 0: Uses lake's encoder for primary key encoding (legacy behavior).
    // Version 1: Uses CompactedKeyEncoder for primary key encoding when bucket key differs from
    //            primary key, enabling prefix lookup support.
    // Version 2: Supports ordered primary keys.
    LOOKUP(1017, 0, 2, PUBLIC),

    NOTIFY_LEADER_AND_ISR(1018, 0, 0, PRIVATE),
    STOP_REPLICA(1019, 0, 0, PRIVATE),
    ADJUST_ISR(1020, 0, 0, PRIVATE),
    LIST_OFFSETS(1021, 0, 0, PUBLIC),
    // Version 1: Carries the recovery identity of the KV context producing the snapshot.
    COMMIT_KV_SNAPSHOT(1022, 0, 1, PRIVATE),
    // Version 1: Supports read_mode for synchronous secondary index watermark snapshot discovery.
    GET_LATEST_KV_SNAPSHOTS(1023, 0, 1, PUBLIC),
    GET_KV_SNAPSHOT_METADATA(1024, 0, 1, PUBLIC),
    GET_FILESYSTEM_SECURITY_TOKEN(1025, 0, 0, PUBLIC),
    INIT_WRITER(1026, 0, 0, PUBLIC),
    COMMIT_REMOTE_LOG_MANIFEST(1027, 0, 0, PRIVATE),
    NOTIFY_REMOTE_LOG_OFFSETS(1028, 0, 0, PRIVATE),
    NOTIFY_KV_SNAPSHOT_OFFSET(1029, 0, 0, PRIVATE),
    COMMIT_LAKE_TABLE_SNAPSHOT(1030, 0, 0, PRIVATE),
    NOTIFY_LAKE_TABLE_OFFSET(1031, 0, 0, PRIVATE),
    GET_LAKE_SNAPSHOT(1032, 0, 0, PUBLIC),
    LIMIT_SCAN(1033, 0, 0, PUBLIC),

    // Version 0: Uses lake's encoder for prefix key encoding (legacy behavior).
    // Version 1: Uses CompactedKeyEncoder for prefix key encoding when bucket key differs from
    //            primary key, ensuring encoded bucket key bytes are a prefix of primary key bytes.
    // Version 2: Supports an optional per-prefix max_candidates limit.
    // Version 3: Supports ordered primary-key prefixes and per-lookup range bounds and direction.
    PREFIX_LOOKUP(1034, 0, 3, PUBLIC),

    GET_DATABASE_INFO(1035, 0, 0, PUBLIC),
    CREATE_PARTITION(1036, 0, 0, PUBLIC),
    DROP_PARTITION(1037, 0, 0, PUBLIC),
    AUTHENTICATE(1038, 0, 0, PUBLIC),
    CREATE_ACLS(1039, 0, 0, PUBLIC),
    // Version 1: returns GROUP ACLs. Version 0 omits them so older clients can decode the
    // response without encountering the unknown GROUP resource type.
    LIST_ACLS(1040, 0, 1, PUBLIC),
    // Version 1: returns GROUP ACLs in matching results. Version 0 omits them so older
    // clients can decode the response without encountering the unknown GROUP resource type.
    DROP_ACLS(1041, 0, 1, PUBLIC),
    LAKE_TIERING_HEARTBEAT(1042, 0, 0, PRIVATE),
    CONTROLLED_SHUTDOWN(1043, 0, 0, PRIVATE),
    // Version 1: supports modifying the table distribution's bucket count.
    ALTER_TABLE(1044, 0, 1, PUBLIC),
    DESCRIBE_CLUSTER_CONFIGS(1045, 0, 0, PUBLIC),
    ALTER_CLUSTER_CONFIGS(1046, 0, 0, PUBLIC),
    ADD_SERVER_TAG(1047, 0, 0, PUBLIC),
    REMOVE_SERVER_TAG(1048, 0, 0, PUBLIC),
    REBALANCE(1049, 0, 0, PUBLIC),
    LIST_REBALANCE_PROGRESS(1050, 0, 0, PUBLIC),
    CANCEL_REBALANCE(1051, 0, 0, PUBLIC),
    PREPARE_LAKE_TABLE_SNAPSHOT(1052, 0, 0, PRIVATE),
    REGISTER_PRODUCER_OFFSETS(1053, 0, 0, PUBLIC),
    GET_PRODUCER_OFFSETS(1054, 0, 0, PUBLIC),
    DELETE_PRODUCER_OFFSETS(1055, 0, 0, PUBLIC),
    ACQUIRE_KV_SNAPSHOT_LEASE(1056, 0, 0, PUBLIC),
    RELEASE_KV_SNAPSHOT_LEASE(1057, 0, 0, PUBLIC),
    DROP_KV_SNAPSHOT_LEASE(1058, 0, 0, PUBLIC),
    GET_TABLE_STATS(1059, 0, 0, PUBLIC),
    ALTER_DATABASE(1060, 0, 0, PUBLIC),
    // Version 1: Supports ordered reads with bounds and direction in new scan requests.
    SCAN_KV(1061, 0, 1, PUBLIC),
    GET_CLUSTER_HEALTH(1062, 0, 0, PUBLIC),
    LIST_REMOTE_LOG_MANIFESTS(1063, 0, 0, PUBLIC),
    LIST_KV_SNAPSHOTS(1064, 0, 0, PUBLIC),
    ADD_SERVER_TAG_BY_RACK(1065, 0, 0, PUBLIC),
    REMOVE_SERVER_TAG_BY_RACK(1066, 0, 0, PUBLIC),
    DESCRIBE_BUCKETS(1067, 0, 0, PUBLIC),

    // Consumer offset management.
    FIND_CONSUMER_GROUP_OWNER(1068, 0, 0, PUBLIC),
    COMMIT_CONSUMER_OFFSETS(1069, 0, 0, PUBLIC),
    GET_CONSUMER_OFFSETS(1070, 0, 0, PUBLIC),
    DELETE_CONSUMER_OFFSETS(1071, 0, 0, PUBLIC),
    LIST_CONSUMER_GROUPS(1072, 0, 0, PUBLIC),
    DELETE_CONSUMER_GROUPS(1073, 0, 0, PUBLIC),
    CREATE_TABLE_FROM_LAKE(1074, 0, 0, PUBLIC),
    DESCRIBE_CLUSTER(1075, 0, 0, PUBLIC),
    ALLOCATE_BULK_LOAD_BUCKET_SNAPSHOT(1076, 0, 0, PUBLIC),
    COMMIT_BULK_LOAD_BUCKET_SNAPSHOT(1077, 0, 0, PUBLIC),
    BEGIN_BULK_LOAD(1078, 0, 0, PUBLIC),
    COMMIT_BULK_LOAD(1079, 0, 0, PUBLIC),
    ABORT_BULK_LOAD(1080, 0, 0, PUBLIC),
    GET_BULK_LOAD_INFO(1081, 0, 0, PUBLIC),
    LIST_IN_PROGRESS_BULK_LOADS(1082, 0, 0, PUBLIC),
    PUT_INDEX(1083, 0, 0, PRIVATE),
    GET_DELETION_VECTORS(1084, 0, 0, PRIVATE),
    LIST_POSITION_INDEX_DELTA_MANIFESTS(1085, 0, 0, PRIVATE);

    /** First PUT_KV version supporting batches with per-record mutation types. */
    public static final short PUT_KV_MUTATION_TYPE_VERSION = 4;

    /** First CREATE_TABLE version supporting secondary indexes. */
    public static final short CREATE_TABLE_INDEXES_MIN_VERSION = 1;

    /** First CREATE_TABLE version supporting sequence groups. */
    public static final short CREATE_TABLE_SEQUENCE_GROUPS_MIN_VERSION = 2;

    /** First FETCH_LOG version supporting explicit read_mode. */
    public static final short FETCH_LOG_READ_MODE_VERSION = 2;

    /** First GET_LATEST_KV_SNAPSHOTS version supporting explicit read_mode. */
    public static final short GET_LATEST_KV_SNAPSHOTS_READ_MODE_VERSION = 1;

    private static final Map<Integer, ApiKeys> ID_TO_TYPE =
            Arrays.stream(ApiKeys.values())
                    .collect(Collectors.toMap(key -> (int) key.id, Function.identity()));

    /** First PUT_KV version that supports ordered primary keys. */
    public static final short ORDERED_KEYS_PUT_KV_MIN_VERSION = 5;

    /** First PREFIX_LOOKUP version that supports ordered primary keys. */
    public static final short ORDERED_KEYS_PREFIX_LOOKUP_MIN_VERSION = 3;

    /** First LOOKUP version that supports ordered primary keys. */
    public static final short ORDERED_KEYS_LOOKUP_MIN_VERSION = 2;

    /** the permanent and immutable id of an API - this can't change ever. */
    public final short id;

    public final short lowestSupportedVersion;
    public final short highestSupportedVersion;
    public final ApiVisibility visibility;

    ApiKeys(
            int apiKey,
            int lowestSupportedVersion,
            int highestSupportedVersion,
            ApiVisibility visibility) {
        this.id = (short) apiKey;
        this.lowestSupportedVersion = (short) lowestSupportedVersion;
        this.highestSupportedVersion = (short) highestSupportedVersion;
        this.visibility = visibility;
    }

    @Override
    public String toString() {
        return name() + "(" + id + ")";
    }

    public static ApiKeys forId(int id) {
        return ID_TO_TYPE.get(id);
    }

    public static boolean hasId(int id) {
        return ID_TO_TYPE.containsKey(id);
    }

    /** The API visibility describes who can access the API. */
    public enum ApiVisibility {
        // The API is visible to all the clients.
        PUBLIC,
        // The API is only used for the internal communication between servers of Fluss cluster.
        PRIVATE
    }
}
