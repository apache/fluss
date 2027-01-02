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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceType;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadBucket;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadBucketJsonSerde;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTarget;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTargetJsonSerde;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTransaction;
import org.apache.fluss.server.zk.data.bulkload.BulkLoadTransactionJsonSerde;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableJsonSerde;
import org.apache.fluss.server.zk.data.lease.KvSnapshotLeaseMetadata;
import org.apache.fluss.server.zk.data.lease.KvSnapshotLeaseMetadataJsonSerde;
import org.apache.fluss.server.zk.data.producer.ProducerOffsets;
import org.apache.fluss.server.zk.data.producer.ProducerOffsetsJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** The data and path stored in ZooKeeper nodes (znodes). */
public final class ZkData {

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/metadata/"
    // ------------------------------------------------------------------------------------------

    /**
     * The znode for databases. The znode path is:
     *
     * <p>/metadata/databases
     */
    public static final class DatabasesZNode {
        public static String path() {
            return "/metadata/databases";
        }
    }

    /**
     * The znode for a database. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]
     */
    public static final class DatabaseZNode {
        public static String path(String databaseName) {
            return DatabasesZNode.path() + "/" + databaseName;
        }

        public static byte[] encode(DatabaseRegistration databaseRegistration) {
            return JsonSerdeUtils.writeValueAsBytes(
                    databaseRegistration, DatabaseRegistrationJsonSerde.INSTANCE);
        }

        public static DatabaseRegistration decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, DatabaseRegistrationJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for tables. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables
     */
    public static final class TablesZNode {
        public static String path(String databaseName) {
            return DatabaseZNode.path(databaseName) + "/tables";
        }
    }

    /** Deleted-partition bitmap for one table generation; removed with the table directory. */
    public static final class PartitionTombstoneZNode {
        public static String path(TablePath tablePath, long tableId) {
            return TableZNode.path(tablePath) + "/partition_tombstone-" + tableId;
        }

        public static byte[] encode(PartitionTombstone tombstone) {
            return JsonSerdeUtils.writeValueAsBytes(
                    tombstone,
                    (value, out) -> {
                        out.writeStartObject();
                        out.writeBinaryField("deletedPartitionIdsBitmap", value.toBitmapBytes());
                        out.writeEndObject();
                    });
        }

        public static PartitionTombstone decode(byte[] json) {
            return JsonSerdeUtils.readValue(
                    json,
                    node -> {
                        String bitmap = node.path("deletedPartitionIdsBitmap").textValue();
                        checkArgument(bitmap != null, "Invalid deletedPartitionIdsBitmap.");
                        return PartitionTombstone.fromBitmapBytes(
                                Base64.getDecoder().decode(bitmap));
                    });
        }
    }

    /**
     * The znode for a table which stores the logical metadata of a table: schema (id), properties,
     * buckets, etc. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]
     */
    public static final class TableZNode {

        public static String path(TablePath tablePath) {
            return path(tablePath.getDatabaseName(), tablePath.getTableName());
        }

        public static String path(String databaseName, String tableName) {
            return TablesZNode.path(databaseName) + "/" + tableName;
        }

        /**
         * Extracts the database name and table name from the given zookeeper path. If the given
         * path is not a valid {@link TableZNode} path, returns null.
         */
        @Nullable
        public static TablePath parsePath(String zkPath) {
            String prefix = "/metadata/databases/";
            if (!zkPath.startsWith(prefix)) {
                return null;
            }
            String[] split = zkPath.substring(prefix.length()).split("/tables/");
            if (split.length != 2) {
                return null;
            }
            TablePath tablePath = TablePath.of(split[0], split[1]);
            return tablePath.isValid() ? tablePath : null;
        }

        public static byte[] encode(TableRegistration tableRegistration) {
            return JsonSerdeUtils.writeValueAsBytes(
                    tableRegistration, TableRegistrationJsonSerde.INSTANCE);
        }

        public static TableRegistration decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, TableRegistrationJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for schemas of a table. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/schemas
     */
    public static final class SchemasZNode {

        public static String path(TablePath tablePath) {
            return TableZNode.path(tablePath) + "/schemas";
        }
    }

    /**
     * The znode for a table which stores the schema information of a specific schema. The znode
     * path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/schemas/[schemaId]
     */
    public static final class SchemaZNode {

        @Nullable
        public static Tuple2<TablePath, Integer> parsePath(String zkPath) {
            String splitter = "/schemas/";
            if (!zkPath.contains(splitter)) {
                return null;
            }

            String[] split = zkPath.split(splitter);
            if (split.length != 2) {
                return null;
            }
            TablePath tablePath = TableZNode.parsePath(split[0]);
            if (tablePath == null) {
                return null;
            }

            int schemaId;
            try {
                schemaId = Integer.parseInt(split[1]);
                return Tuple2.of(tablePath, schemaId);
            } catch (NumberFormatException e) {
                return null;
            }
        }

        public static String path(TablePath tablePath, int schemaId) {
            return SchemasZNode.path(tablePath) + "/" + schemaId;
        }

        public static byte[] encode(Schema schema) {
            return schema.toJsonBytes();
        }

        public static Schema decode(byte[] json) {
            return Schema.fromJsonBytes(json);
        }
    }

    /** Parent znode for a table's index registrations. */
    public static final class IndexesZNode {
        /** Returns the path of the index registration directory. */
        public static String path(TablePath tablePath) {
            return TableZNode.path(tablePath) + "/indexes";
        }
    }

    /** Znode for one declared index's registration. */
    public static final class IndexZNode {
        /** Returns the path of one index registration. */
        public static String path(TablePath tablePath, String indexName) {
            return IndexesZNode.path(tablePath) + "/" + indexName;
        }

        /** Returns the table and index name for an exact index registration path, or null. */
        @Nullable
        public static Tuple2<TablePath, String> parsePath(String zkPath) {
            int separator = zkPath.lastIndexOf("/indexes/");
            if (separator < 0) {
                return null;
            }
            TablePath tablePath = TableZNode.parsePath(zkPath.substring(0, separator));
            String name = zkPath.substring(separator + "/indexes/".length());
            return tablePath != null && Schema.Index.isValidIndexName(name)
                    ? Tuple2.of(tablePath, name)
                    : null;
        }

        /** Serializes the registration for storage in ZooKeeper. */
        public static byte[] encode(IndexRegistration registration) {
            return JsonSerdeUtils.writeValueAsBytes(
                    registration, IndexRegistrationJsonSerde.INSTANCE);
        }

        /** Decodes the registration, failing on invalid data. */
        public static IndexRegistration decode(byte[] bytes) {
            return JsonSerdeUtils.readValue(bytes, IndexRegistrationJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for a table which stores the partitions information. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/partitions
     */
    public static final class PartitionsZNode {

        public static String path(TablePath tablePath) {
            return TableZNode.path(tablePath) + "/partitions";
        }
    }

    /**
     * The znode for a partition of a table. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/partitions/[partitionName]
     */
    public static final class PartitionZNode {

        /**
         * Extracts the table path and the partition name from the given zookeeper path. If the
         * given path is not a valid {@link PartitionZNode} path, returns null. The partition name
         * of the returned {@link PhysicalTablePath} is will never be null.
         */
        @Nullable
        public static PhysicalTablePath parsePath(String zkPath) {
            String[] split = zkPath.split("/partitions/");
            if (split.length != 2) {
                return null;
            }
            TablePath tablePath = TableZNode.parsePath(split[0]);
            if (tablePath == null) {
                return null;
            }
            String partitionName = split[1];
            PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tablePath, partitionName);
            if (physicalTablePath.isValid()) {
                return physicalTablePath;
            } else {
                return null;
            }
        }

        public static String path(TablePath tablePath, String partitionName) {
            return PartitionsZNode.path(tablePath) + "/" + partitionName;
        }

        public static byte[] encode(PartitionRegistration partitionRegistration) {
            return JsonSerdeUtils.writeValueAsBytes(
                    partitionRegistration, PartitionRegistrationJsonSerde.INSTANCE);
        }

        public static PartitionRegistration decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, PartitionRegistrationJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode used to generate a sequence unique id for a table. The znode path is:
     *
     * <p>/metadata/table_seqid
     */
    public static final class TableSequenceIdZNode {
        public static String path() {
            return "/metadata/table_seqid";
        }
    }

    /**
     * The znode for auto increment columns of a table. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/auto_inc
     */
    public static final class AutoIncrementColumnsZNode {
        public static String path(TablePath tablePath) {
            return TableZNode.path(tablePath) + "/auto_inc";
        }
    }

    /**
     * The znode for auto increment column. The znode path is:
     *
     * <p>/metadata/databases/[databaseName]/tables/[tableName]/auto_inc/col_[columnId]
     */
    public static final class AutoIncrementColumnZNode {
        public static String path(TablePath tablePath, int columnId) {
            return AutoIncrementColumnsZNode.path(tablePath) + String.format("/col_%d", columnId);
        }
    }

    /**
     * The znode used to generate a sequence unique id for a partition. The znode path is:
     *
     * <p>/metadata/partition_seqid
     */
    public static final class PartitionSequenceIdZNode {
        public static String path() {
            return "/metadata/partition_seqid";
        }
    }

    /**
     * The znode used to generate a unique id for writer. The znode path is:
     *
     * <p>/metadata/writer_id
     */
    public static final class WriterIdZNode {
        public static String path() {
            return "/metadata/writer_id";
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/bulk_load/"
    // ------------------------------------------------------------------------------------------

    /** The transaction and ownership directories of one physical table. */
    public static final class BulkLoadTableZNode {
        public static String root() {
            return "/bulk_load/tables";
        }

        public static String path(long tableId) {
            return root() + "/" + tableId;
        }

        public static String transactions(long tableId) {
            return path(tableId) + "/transactions";
        }
    }

    /** The transaction record written by BeginBulkLoad. */
    public static final class BulkLoadTransactionZNode {
        public static String path(long tableId, String bulkLoadId) {
            return BulkLoadTableZNode.transactions(tableId) + "/" + bulkLoadId;
        }

        public static byte[] encode(BulkLoadTransaction transaction) {
            return JsonSerdeUtils.writeValueAsBytes(
                    transaction, BulkLoadTransactionJsonSerde.INSTANCE);
        }

        public static BulkLoadTransaction decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, BulkLoadTransactionJsonSerde.INSTANCE);
        }
    }

    /** The table or physical partition targeted by a transaction. */
    public static final class BulkLoadTargetZNode {
        public static String root(long tableId, String bulkLoadId) {
            return BulkLoadTransactionZNode.path(tableId, bulkLoadId) + "/targets";
        }

        public static String partitions(long tableId, String bulkLoadId) {
            return root(tableId, bulkLoadId) + "/partitions";
        }

        public static String path(long tableId, String bulkLoadId, @Nullable Long partitionId) {
            return partitionId == null
                    ? root(tableId, bulkLoadId) + "/table"
                    : partitions(tableId, bulkLoadId) + "/" + partitionId;
        }

        public static byte[] encode(BulkLoadTarget target) {
            return JsonSerdeUtils.writeValueAsBytes(target, BulkLoadTargetJsonSerde.INSTANCE);
        }

        public static BulkLoadTarget decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, BulkLoadTargetJsonSerde.INSTANCE);
        }
    }

    /** The transaction that currently owns a table or physical partition. */
    public static final class BulkLoadOwnerZNode {
        public static String root(long tableId) {
            return BulkLoadTableZNode.path(tableId) + "/owners";
        }

        public static String partitions(long tableId) {
            return root(tableId) + "/partitions";
        }

        public static String path(long tableId, @Nullable Long partitionId) {
            return partitionId == null
                    ? root(tableId) + "/table"
                    : partitions(tableId) + "/" + partitionId;
        }

        public static byte[] encode(String bulkLoadId) {
            return JsonSerdeUtils.writeValueAsBytes(
                    bulkLoadId,
                    (id, out) -> {
                        out.writeStartObject();
                        out.writeNumberField("version", 1);
                        out.writeStringField("bulk_load_id", id);
                        out.writeEndObject();
                    });
        }

        public static String decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, node -> node.get("bulk_load_id").asText());
        }
    }

    /** The allocation and commit state of a target bucket. */
    public static final class BulkLoadBucketZNode {
        public static String root(BulkLoadTransaction transaction, @Nullable Long partitionId) {
            return BulkLoadTargetZNode.path(
                            transaction.tableId, transaction.bulkLoadId, partitionId)
                    + "/buckets";
        }

        public static String path(BulkLoadTransaction transaction, TableBucket bucket) {
            return root(transaction, bucket.getPartitionId()) + "/" + bucket.getBucket();
        }

        public static byte[] encode(BulkLoadBucket bucket) {
            return JsonSerdeUtils.writeValueAsBytes(bucket, BulkLoadBucketJsonSerde.INSTANCE);
        }

        public static BulkLoadBucket decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, BulkLoadBucketJsonSerde.INSTANCE);
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/coordinators/"
    // ------------------------------------------------------------------------------------------

    /**
     * The znode for alive coordinators. The znode path is:
     *
     * <p>/coordinators/ids
     */
    public static final class CoordinatorIdsZNode {
        public static String path() {
            return "/coordinators/ids";
        }
    }

    /**
     * The znode for a registered Coordinator information. The znode path is:
     *
     * <p>/coordinators/ids/[serverId]
     */
    public static final class CoordinatorIdZNode {
        public static String path(String serverId) {
            return CoordinatorIdsZNode.path() + "/" + serverId;
        }

        public static byte[] encode(CoordinatorAddress coordinatorAddress) {
            return JsonSerdeUtils.writeValueAsBytes(
                    coordinatorAddress, CoordinatorAddressJsonSerde.INSTANCE);
        }

        public static CoordinatorAddress decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, CoordinatorAddressJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for the coordinator leader election. The znode path is:
     *
     * <p>/coordinators/election
     */
    public static final class CoordinatorElectionZNode {
        public static String path() {
            return "/coordinators/election";
        }
    }

    /**
     * The znode for the active coordinator leader. The znode path is:
     *
     * <p>/coordinators/active
     */
    public static final class CoordinatorLeaderZNode {
        public static String path() {
            return "/coordinators/active";
        }

        public static byte[] encode(CoordinatorAddress coordinatorAddress) {
            return JsonSerdeUtils.writeValueAsBytes(
                    coordinatorAddress, CoordinatorAddressJsonSerde.INSTANCE);
        }

        public static CoordinatorAddress decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, CoordinatorAddressJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for the coordinator epoch. The znode path is:
     *
     * <p>/coordinators/epoch
     */
    public static final class CoordinatorEpochZNode {
        public static String path() {
            return "/coordinators/epoch";
        }

        public static byte[] encode(int epoch) {
            return String.valueOf(epoch).getBytes(StandardCharsets.UTF_8);
        }

        public static int decode(byte[] bytes) {
            return Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/tabletservers/"
    // ------------------------------------------------------------------------------------------

    /**
     * The znode can be used to generate a sequence unique id for a TabletServer. The znode path is:
     *
     * <p>/tabletservers/seqid
     */
    public static final class ServerSequenceIdZNode {
        public static String path() {
            return "/tabletservers/seqid";
        }
    }

    /**
     * The znode for TabletServers. The znode path is:
     *
     * <p>/tabletservers/ids
     */
    public static final class ServerIdsZNode {
        public static String path() {
            return "/tabletservers/ids";
        }
    }

    /**
     * The znode for a registered TabletServer information. The znode path is:
     *
     * <p>/tabletservers/ids/[serverId]
     */
    public static final class ServerIdZNode {
        public static String path(int serverId) {
            return ServerIdsZNode.path() + "/" + serverId;
        }

        public static byte[] encode(TabletServerRegistration tsRegistration) {
            return JsonSerdeUtils.writeValueAsBytes(
                    tsRegistration, TabletServerRegistrationJsonSerde.INSTANCE);
        }

        public static TabletServerRegistration decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, TabletServerRegistrationJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for table ids which list all the registered table ids. The znode path is:
     *
     * <p>/tabletservers/tables
     */
    public static final class TableIdsZNode {
        public static String path() {
            return "/tabletservers/tables";
        }
    }

    /**
     * The znode for table ids which list all the registered table ids. The znode path is:
     *
     * <p>/tabletservers/partitions
     */
    public static final class PartitionIdsZNode {
        public static String path() {
            return "/tabletservers/partitions";
        }
    }

    /**
     * The znode for a table id which stores the assignment and location of a table. The table id is
     * generated by {@link TableSequenceIdZNode} and is guaranteed to be unique in the cluster. The
     * znode path is:
     *
     * <p>/tabletservers/tables/[tableId]
     */
    public static final class TableIdZNode {
        public static String path(long tableId) {
            return TableIdsZNode.path() + "/" + tableId;
        }

        public static byte[] encode(TableAssignment tableAssignment) {
            return JsonSerdeUtils.writeValueAsBytes(
                    tableAssignment, TableAssignmentJsonSerde.INSTANCE);
        }

        public static TableAssignment decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, TableAssignmentJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for a partition id which stores the assignment and location of the partition. The
     * partition id is generated by {@link TableSequenceIdZNode} and is guaranteed to be unique in
     * the cluster. The znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]
     */
    public static final class PartitionIdZNode {
        public static String path(long partitionId) {
            return PartitionIdsZNode.path() + "/" + partitionId;
        }

        public static byte[] encode(PartitionAssignment tableAssignment) {
            return JsonSerdeUtils.writeValueAsBytes(
                    tableAssignment, PartitionAssignmentJsonSerde.INSTANCE);
        }

        public static PartitionAssignment decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, PartitionAssignmentJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for buckets of a table/partition.
     *
     * <p>For a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets
     *
     * <p>For a partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets
     */
    public static final class BucketIdsZNode {
        public static String pathOfTable(long tableId) {
            return TableIdZNode.path(tableId) + "/buckets";
        }

        public static String pathOfPartition(long partitionId) {
            return PartitionIdZNode.path(partitionId) + "/buckets";
        }

        public static String path(TableBucket tableBucket) {
            if (tableBucket.getPartitionId() != null) {
                return PartitionIdZNode.path(tableBucket.getPartitionId()) + "/buckets";
            } else {
                return TableIdZNode.path(tableBucket.getTableId()) + "/buckets";
            }
        }
    }

    /**
     * The znode for the leadership and isr information of a bucket of a table or partition.
     *
     * <p>For a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]/leader_isr
     *
     * <p>For a partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets/[bucketId]/leader_isr
     */
    public static final class LeaderAndIsrZNode {
        public static String path(TableBucket tableBucket) {
            return BucketIdZNode.path(tableBucket) + "/leader_isr";
        }

        public static byte[] encode(LeaderAndIsr leaderAndIsr) {
            return JsonSerdeUtils.writeValueAsBytes(leaderAndIsr, LeaderAndIsrJsonSerde.INSTANCE);
        }

        public static LeaderAndIsr decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, LeaderAndIsrJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for a bucket of a table or partition.
     *
     * <p>For a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]
     *
     * <p>For a partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets/[bucketId]
     */
    public static final class BucketIdZNode {
        public static String path(TableBucket tableBucket) {
            return BucketIdsZNode.path(tableBucket) + "/" + tableBucket.getBucket();
        }
    }

    /**
     * The znode for the snapshots of a bucket of a table or partition.
     *
     * <p>For a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]/snapshots
     *
     * <p>For a partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets/[bucketId]/snapshots
     */
    public static final class BucketSnapshotsZNode {
        public static String path(TableBucket tableBucket) {
            return BucketIdZNode.path(tableBucket) + "/snapshots";
        }
    }

    /** The persistent recovery source of a physical bucket. */
    public static final class RecoverySnapshotZNode {
        public static String path(TableBucket tableBucket) {
            return BucketIdZNode.path(tableBucket) + "/recovery_snapshot";
        }

        /** Encodes the selected snapshot ID in the persistent version 1 format. */
        public static byte[] encode(long snapshotId) {
            return encode(new RecoverySnapshot(snapshotId, null));
        }

        public static byte[] encode(RecoverySnapshot selection) {
            return JsonSerdeUtils.writeValueAsBytes(selection, RecoverySnapshotJsonSerde.INSTANCE);
        }

        /** Decodes the selected snapshot ID from a supported record. */
        public static RecoverySnapshot decode(byte[] bytes) {
            return JsonSerdeUtils.readValue(bytes, RecoverySnapshotJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for the one snapshot of a bucket of a table or partition.
     *
     * <p>For a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]/snapshots/[snapshotId]
     *
     * <p>For a partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets/[bucketId]/snapshots/[snapshotId]
     */
    public static final class BucketSnapshotIdZNode {

        public static String path(TableBucket tableBucket, long snapshotId) {
            return BucketSnapshotsZNode.path(tableBucket) + "/" + snapshotId;
        }

        public static byte[] encode(BucketSnapshot bucketSnapshot) {
            return JsonSerdeUtils.writeValueAsBytes(
                    bucketSnapshot, BucketSnapshotJsonSerde.INSTANCE);
        }

        public static BucketSnapshot decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, BucketSnapshotJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode used to generate a sequence unique id for a snapshot of a table bucket.
     *
     * <p>For bucket belongs to a table, the znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]/snapshot_seqid
     *
     * <p>For bucket belongs to a table partition, the znode path is:
     *
     * <p>/tabletservers/partitions/[partitionId]/buckets/[bucketId]/snapshot_seqid
     */
    public static final class BucketSnapshotSequenceIdZNode {

        public static String path(TableBucket tableBucket) {
            return BucketIdZNode.path(tableBucket) + "/snapshot_seqid";
        }
    }

    /**
     * The znode for the remote logs' path of a table bucket. The znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/buckets/[bucketId]/remote_logs
     */
    public static final class BucketRemoteLogsZNode {
        public static String path(TableBucket tableBucket) {
            return BucketIdZNode.path(tableBucket) + "/remote_logs";
        }

        public static byte[] encode(RemoteLogManifestHandle remoteLogManifestHandle) {
            return JsonSerdeUtils.writeValueAsBytes(
                    remoteLogManifestHandle, RemoteLogManifestHandleJsonSerde.INSTANCE);
        }

        public static RemoteLogManifestHandle decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, RemoteLogManifestHandleJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for lake table snapshot information. The znode path is:
     *
     * <p>/tabletservers/tables/[tableId]/laketable
     *
     * <p>This znode stores {@link LakeTable} in:
     *
     * <ul>
     *   <li>Version 1 (legacy): Full snapshot data stored directly in ZK
     *   <li>Version 2 (current): A list of snapshot metadata, with metadata file path stored in ZK,
     *       actual data in remote file
     * </ul>
     */
    public static final class LakeTableZNode {
        /**
         * Returns the ZK path for the lake table znode of the given table.
         *
         * @param tableId the table ID
         * @return the ZK path
         */
        public static String path(long tableId) {
            return TableIdZNode.path(tableId) + "/laketable";
        }

        /**
         * Encodes a LakeTable to JSON bytes for storage in ZK.
         *
         * @param lakeTable the LakeTable to encode
         * @return the encoded bytes
         */
        public static byte[] encode(LakeTable lakeTable) {
            return JsonSerdeUtils.writeValueAsBytes(lakeTable, LakeTableJsonSerde.INSTANCE);
        }

        /**
         * Decodes JSON bytes from ZK to a LakeTable.
         *
         * <p>This method handles both version 1 (legacy) and version 2 (current) formats
         * automatically through {@link LakeTableJsonSerde}.
         *
         * @param json the JSON bytes from ZK
         * @return the decoded LakeTable
         */
        public static LakeTable decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, LakeTableJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for server tags. The znode path is:
     *
     * <p>/tabletServers/server_tags
     */
    public static final class ServerTagsZNode {
        public static String path() {
            return "/tabletservers/server_tags";
        }

        public static byte[] encode(ServerTags serverTag) {
            return JsonSerdeUtils.writeValueAsBytes(serverTag, ServerTagsJsonSerde.INSTANCE);
        }

        public static ServerTags decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, ServerTagsJsonSerde.INSTANCE);
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes for ACL(Access Control List).
    // ------------------------------------------------------------------------------------------
    /**
     * The root znode for ACLs. This is the top-level node under which all resource-specific ACLs
     * are stored. The znode path is:
     *
     * <p>/fluss-acls
     */
    public static final class AclRootNode {
        public static String path() {
            return "/fluss-acls";
        }
    }

    /**
     * The znode for a specific resource's ACL. Each resource type and name maps to a unique ACL
     * znode under the root ACL node.
     *
     * <p>The znode path follows this structure:
     *
     * <p>/fluss-acls/[resourceType]/[resourceName]
     */
    public static final class ResourceAclNode {

        public static String path(ResourceType resourceType) {
            return AclRootNode.path() + "/" + resourceType;
        }

        /**
         * Returns the path of the ACL znode for a specific resource. The znode path is:
         *
         * <p>/fluss-acls/[resourceType]/[resourceName]
         */
        public static String path(Resource resource) {
            return AclRootNode.path() + "/" + resource.getType() + "/" + resource.getName();
        }

        public static byte[] encode(ResourceAcl resourceAcl) {
            return JsonSerdeUtils.writeValueAsBytes(resourceAcl, ResourceAclJsonSerde.INSTANCE);
        }

        public static ResourceAcl decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, ResourceAclJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for tracking ACL changes in the system. This znode serves as a root node for all
     * ACL change notifications. The znode path is:
     *
     * <p>/fluss-acl-changes
     */
    public static final class AclChangesNode {
        public static String path() {
            return "/fluss-acl-changes";
        }
    }

    /**
     * The znode for individual ACL change notifications. Each notification is stored as a
     * sequential child node under the {@link AclChangesNode} with a prefix. The znode path follows
     * this structure:
     *
     * <p>/fluss-acl-changes/acl_changes_[sequenceNumber]
     */
    public static final class AclChangeNotificationNode {
        private static final String SEQUENT_NUMBER_PREFIX = "acl_changes_";
        private static final String RESOURCE_SEPARATOR = ":";

        public static String pathPrefix() {
            return AclChangesNode.path() + "/" + SEQUENT_NUMBER_PREFIX;
        }

        public static String prefix() {
            return SEQUENT_NUMBER_PREFIX;
        }

        public static byte[] encode(Resource resource) {
            return (resource.getType() + RESOURCE_SEPARATOR + resource.getName())
                    .getBytes(StandardCharsets.UTF_8);
        }

        public static Resource decode(byte[] json) {
            String resourceStr = new String(json, StandardCharsets.UTF_8);
            String[] split = resourceStr.split(RESOURCE_SEPARATOR);
            if (split.length == 2) {
                return Resource.of(split[0], split[1]);
            } else {
                throw new IllegalArgumentException(
                        "expected a string in format ResourceType:ResourceName but got "
                                + resourceStr);
            }
        }
    }

    /**
     * The znode for the dynamic configs. The znode path is:
     *
     * <p>/config
     */
    public static final class ConfigZNode {
        public static String path() {
            return "/config";
        }
    }

    /**
     * The znode for a specific config entity. The znode path is:
     *
     * <p>/config/[entityType]/[entityName]
     */
    public static final class ConfigEntityZNode {
        public static final String ENTITY_TYPE = "server";
        public static final String ENTITY_NAME = "global";

        public static String path() {
            return ConfigZNode.path() + "/" + ENTITY_TYPE + "/" + ENTITY_NAME;
        }

        public static byte[] encode(Map<String, String> properties) {
            return JsonSerdeUtils.writeValueAsBytes(properties, ConfigJsonSerde.INSTANCE);
        }

        public static Map<String, String> decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, ConfigJsonSerde.INSTANCE);
        }
    }

    /**
     * The znode for tracking dynamic config entity changes. This znode serves as a root node for
     * all config entity change notifications. The znode path is:
     *
     * <p>/config/changes
     */
    public static final class ConfigEntityChangeNotificationZNode {
        public static String path() {
            return ConfigZNode.path() + "/changes";
        }
    }

    /**
     * The znode for individual entity changes change notifications. Each notification is stored as
     * a sequential child node under the {@link ConfigEntityChangeNotificationZNode} with a prefix.
     * The znode path follows this structure:
     *
     * <p>/config/changes/config_changes_[sequenceNumber]
     */
    public static final class ConfigEntityChangeNotificationSequenceZNode {
        private static final String SEQUENT_NUMBER_PREFIX = "config_change_";

        public static String pathPrefix() {
            return ConfigEntityChangeNotificationZNode.path() + "/" + SEQUENT_NUMBER_PREFIX;
        }

        public static String prefix() {
            return SEQUENT_NUMBER_PREFIX;
        }

        public static byte[] encode() {
            return new byte[0];
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/cluster/"
    // ------------------------------------------------------------------------------------------

    /**
     * The znode for rebalance. The znode path is:
     *
     * <p>/cluster/rebalance
     */
    public static final class RebalanceZNode {
        public static String path() {
            return "/cluster/rebalance";
        }

        public static byte[] encode(RebalanceTask rebalanceTask) {
            return encode(RebalanceTaskZNodeData.inline(rebalanceTask));
        }

        public static byte[] encode(RebalanceTaskZNodeData data) {
            return JsonSerdeUtils.writeValueAsBytes(data, RebalanceTaskZNodeJsonSerde.INSTANCE);
        }

        /** Decodes a legacy inline task. Use {@link #decodeData(byte[])} for both formats. */
        public static RebalanceTask decode(byte[] json) {
            return decodeData(json).getInlineTask();
        }

        public static RebalanceTaskZNodeData decodeData(byte[] json) {
            return JsonSerdeUtils.readValue(json, RebalanceTaskZNodeJsonSerde.INSTANCE);
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes under "/producers/"
    // ------------------------------------------------------------------------------------------

    /**
     * The znode for producers. This is the root node for all producer offset snapshots. The znode
     * path is:
     *
     * <p>/producers
     */
    public static final class ProducersZNode {
        public static String path() {
            return "/producers";
        }
    }

    /**
     * The znode for a specific producer's offset snapshot. The znode path is:
     *
     * <p>/producers/[producerId]
     *
     * <p>This znode stores {@link ProducerOffsets} which contains:
     *
     * <ul>
     *   <li>expiration_time: TTL for automatic cleanup
     *   <li>tables: List of table offset metadata with paths to remote offset files
     * </ul>
     *
     * <p>The actual offset data is stored in remote storage (e.g., OSS/S3) and referenced by the
     * file paths in the metadata.
     */
    public static final class ProducerIdZNode {
        /**
         * Returns the ZK path for the producer snapshot znode.
         *
         * @param producerId the producer ID (typically Flink job ID)
         * @return the ZK path
         */
        public static String path(String producerId) {
            return ProducersZNode.path() + "/" + producerId;
        }

        /**
         * Encodes a ProducerOffsets to JSON bytes for storage in ZK.
         *
         * @param producerOffsets the ProducerOffsets to encode
         * @return the encoded bytes
         */
        public static byte[] encode(ProducerOffsets producerOffsets) {
            return JsonSerdeUtils.writeValueAsBytes(
                    producerOffsets, ProducerOffsetsJsonSerde.INSTANCE);
        }

        /**
         * Decodes JSON bytes from ZK to a ProducerOffsets.
         *
         * @param json the JSON bytes from ZK
         * @return the decoded ProducerOffsets
         */
        public static ProducerOffsets decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, ProducerOffsetsJsonSerde.INSTANCE);
        }
    }

    // ------------------------------------------------------------------------------------------
    // ZNodes for Consumers.
    // ------------------------------------------------------------------------------------------

    /** The root znode for leases. It will record all the info of fluss leases. */
    public static final class LeasesNode {
        public static String path() {
            return "/leases";
        }
    }

    /** The root znode for kv snapshot leases. */
    public static final class KvSnapshotLeasesZNode {
        public static String path() {
            return LeasesNode.path() + "/kv_snapshot";
        }
    }

    /** The znode for kv snapshot lease zk data. */
    public static final class KvSnapshotLeaseZNode {
        public static String path(String leaseId) {
            return KvSnapshotLeasesZNode.path() + "/" + leaseId;
        }

        public static byte[] encode(KvSnapshotLeaseMetadata kvSnapshotLeaseMetadata) {
            return JsonSerdeUtils.writeValueAsBytes(
                    kvSnapshotLeaseMetadata, KvSnapshotLeaseMetadataJsonSerde.INSTANCE);
        }

        public static KvSnapshotLeaseMetadata decode(byte[] json) {
            return JsonSerdeUtils.readValue(json, KvSnapshotLeaseMetadataJsonSerde.INSTANCE);
        }
    }
}
