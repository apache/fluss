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

package org.apache.fluss.client.admin;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.metadata.ActiveKvSnapshots;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.metadata.KvSnapshotMetadata;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.metadata.RemoteLogManifestInfo;
import org.apache.fluss.client.utils.ClientUtils;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.rebalance.GoalType;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.cluster.AlterConfig;
import org.apache.fluss.config.cluster.ConfigEntry;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.InvalidDatabaseException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidReplicationFactorException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.KvSnapshotNotExistException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NoRebalanceInProgressException;
import org.apache.fluss.exception.NonPrimaryKeyTableException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RebalanceFailureException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.exception.ServerNotExistException;
import org.apache.fluss.exception.ServerTagAlreadyExistException;
import org.apache.fluss.exception.ServerTagNotExistException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.fluss.exception.TooManyBucketsException;
import org.apache.fluss.exception.TooManyPartitionsException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.BucketInfo;
import org.apache.fluss.metadata.DatabaseChange;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metadata.TableStats;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.utils.PartitionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * The administrative client for Fluss, which supports managing and inspecting tables, servers,
 * configurations and ACLs.
 *
 * @since 0.1
 */
@PublicEvolving
public interface Admin extends AutoCloseable {

    /**
     * Get the current server node information asynchronously: the coordinator server, followed by
     * the alive tablet servers.
     */
    CompletableFuture<List<ServerNode>> getServerNodes();

    /**
     * Get the latest table schema of the given table asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     * </ul>
     *
     * @param tablePath the table path of the table.
     */
    CompletableFuture<SchemaInfo> getTableSchema(TablePath tablePath);

    /**
     * Get the specific table schema of the given table by schema id asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link SchemaNotExistException} if the schema does not exist.
     * </ul>
     *
     * @param tablePath the table path of the table.
     */
    CompletableFuture<SchemaInfo> getTableSchema(TablePath tablePath, int schemaId);

    /**
     * Gets a schema belonging to the specified physical table instance.
     *
     * <p>A same-name replacement is never used. This operation requires server support for
     * GET_TABLE_SCHEMA version 1; older servers cause the returned future to fail.
     *
     * @param tablePath the table path
     * @param tableId the expected physical table ID
     * @param schemaId the schema ID
     * @return the schema, or an exceptional future if its identity cannot be verified
     */
    default CompletableFuture<SchemaInfo> getTableSchema(
            TablePath tablePath, long tableId, int schemaId) {
        return FutureUtils.completedExceptionally(
                new UnsupportedOperationException(
                        "Physical table schema queries are not supported."));
    }

    /**
     * Create a new database asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseAlreadyExistException} if the database already exists and {@code
     *       ignoreIfExists} is false.
     * </ul>
     *
     * @param databaseName The name of the database to create.
     * @param databaseDescriptor The descriptor of the database to create.
     * @param ignoreIfExists Flag to specify behavior when a database with the given name already
     *     exists: if set to false, throw a DatabaseAlreadyExistException, if set to true, do
     *     nothing.
     * @throws InvalidDatabaseException if the database name is invalid, e.g., contains illegal
     *     characters, or exceeds the maximum length.
     */
    CompletableFuture<Void> createDatabase(
            String databaseName, DatabaseDescriptor databaseDescriptor, boolean ignoreIfExists);

    /**
     * Alter a database with the given {@code databaseChanges}.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} when the database does not exist and {@code
     *       ignoreIfNotExists} is false.
     * </ul>
     *
     * @param databaseName The name of the database.
     * @param databaseChanges The database changes.
     * @param ignoreIfNotExists if it is true, do nothing if database does not exist. If false,
     *     throw a {@link DatabaseNotExistException}.
     */
    CompletableFuture<Void> alterDatabase(
            String databaseName, List<DatabaseChange> databaseChanges, boolean ignoreIfNotExists);

    /**
     * Get the database with the given database name asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} if the database does not exist.
     * </ul>
     *
     * @param databaseName The database name of the database.
     */
    CompletableFuture<DatabaseInfo> getDatabaseInfo(String databaseName);

    /**
     * Drop the database with the given name asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} if the database does not exist and {@code
     *       ignoreIfNotExists} is false.
     *   <li>{@link DatabaseNotEmptyException} if the database is not empty and {@code cascade} is
     *       false.
     * </ul>
     *
     * @param databaseName The name of the database to delete.
     * @param ignoreIfNotExists Flag to specify behavior when a database with the given name does
     *     not exist: if set to false, throw a DatabaseNotExistException, if set to true, do
     *     nothing.
     * @param cascade Flag to specify whether to delete all tables in the database.
     */
    CompletableFuture<Void> dropDatabase(
            String databaseName, boolean ignoreIfNotExists, boolean cascade);

    /**
     * Get whether database exists asynchronously.
     *
     * @param databaseName The name of the database to check.
     */
    CompletableFuture<Boolean> databaseExists(String databaseName);

    /** List all databases in fluss cluster asynchronously. */
    CompletableFuture<List<String>> listDatabases();

    /**
     * List all databases' summary information in fluss cluster asynchronously. The difference
     * between this method and {@link #listDatabases()} is that this method also include some
     * summaries for the database, like {@link DatabaseSummary#getCreatedTime()} and {@link
     * DatabaseSummary#getTableCount()}.
     *
     * <p>When interacting older version of fluss cluster which does not support this API, it will
     * fall back to {@link #listDatabases()} with {@code -1} value for {@link
     * DatabaseSummary#getCreatedTime()} and {@link DatabaseSummary#getTableCount()}.
     *
     * @since 0.9
     */
    CompletableFuture<List<DatabaseSummary>> listDatabaseSummaries();

    /**
     * Create a new table asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} if the database in the table path does not exist.
     *   <li>{@link TableAlreadyExistException} if the table already exists and {@code
     *       ignoreIfExists} is false.
     *   <li>{@link InvalidReplicationFactorException} if the table's replication factor is larger
     *       than the number of available tablet servers.
     * </ul>
     *
     * @param tablePath The tablePath of the table.
     * @param tableDescriptor The table to create.
     * @throws InvalidTableException if the table name is invalid, e.g., contains illegal
     *     characters, or exceeds the maximum length.
     * @throws InvalidDatabaseException if the database name is invalid, e.g., contains illegal
     *     characters, or exceeds the maximum length.
     */
    CompletableFuture<Void> createTable(
            TablePath tablePath, TableDescriptor tableDescriptor, boolean ignoreIfExists)
            throws InvalidTableException, InvalidDatabaseException;

    /**
     * Creates a Fluss table from an existing lake table asynchronously.
     *
     * <p>The returned future completes after the Fluss metadata has been created. The operation
     * does not enable datalake or initialize historical data. If the target Fluss database does not
     * exist, it is created with the default database descriptor.
     *
     * <p>If a Fluss table already exists, its definition is checked against the lake table and
     * requested options.
     *
     * @param tablePath path of the existing lake table
     * @param options Fluss table options to apply to the derived table definition
     * @return a future containing the created Fluss table metadata
     * @throws InvalidTableException if the table definition or options are invalid, or an existing
     *     Fluss table is incompatible with the lake table and requested options
     * @throws TableAlreadyExistException if a compatible Fluss table already exists
     * @throws InvalidDatabaseException if the database name is invalid
     */
    CompletableFuture<TableInfo> createTableFromLake(
            TablePath tablePath, Map<String, String> options)
            throws InvalidTableException, InvalidDatabaseException;

    /**
     * Get the table with the given table path asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     * </ul>
     *
     * @param tablePath The table path of the table.
     */
    CompletableFuture<TableInfo> getTableInfo(TablePath tablePath);

    /**
     * Describes the buckets of the given table asynchronously.
     *
     * <p>For a non-partitioned table, this returns the table buckets. For a partitioned table, this
     * returns the buckets of all partitions. For a partitioned table with many partitions, prefer
     * {@link #describeBuckets(TablePath, PartitionSpec)} to limit the result.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on the returned
     * future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @since 1.0
     */
    CompletableFuture<List<BucketInfo>> describeBuckets(TablePath tablePath);

    /**
     * Describes the buckets matching the given partition spec asynchronously.
     *
     * <p>The partition spec may contain all partition keys or a subset of them.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on the returned
     * future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     *   <li>{@link InvalidPartitionException} if the partition spec is invalid.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @param partitionSpec The complete or partial partition spec.
     * @since 1.0
     */
    CompletableFuture<List<BucketInfo>> describeBuckets(
            TablePath tablePath, PartitionSpec partitionSpec);

    /**
     * Drop the table with the given table path asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist and {@code
     *       ignoreIfNotExists} is false.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @param ignoreIfNotExists Flag to specify behavior when a table with the given name does not
     *     exist: if set to false, throw a TableNotExistException, if set to true, do nothing.
     */
    CompletableFuture<Void> dropTable(TablePath tablePath, boolean ignoreIfNotExists);

    /**
     * Get whether table exists asynchronously.
     *
     * @param tablePath The table path of the table.
     */
    CompletableFuture<Boolean> tableExists(TablePath tablePath);

    /**
     * List all tables in the given database in fluss cluster asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} if the database does not exist.
     * </ul>
     *
     * @param databaseName The name of the database.
     */
    CompletableFuture<List<String>> listTables(String databaseName);

    /**
     * Alter a table with the given {@code tableChanges}.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link DatabaseNotExistException} when the database does not exist.
     *   <li>{@link TableNotExistException} when the table does not exist, and ignoreIfNotExists is
     *       false.
     *   <li>{@link InvalidAlterTableException} if the alter operation is invalid, such as alter set
     *       a table option which is not supported to modify currently.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @param tableChanges The table changes.
     * @param ignoreIfNotExists if it is true, do nothing if table does not exist. If false, throw a
     *     TableNotExistException.
     */
    CompletableFuture<Void> alterTable(
            TablePath tablePath, List<TableChange> tableChanges, boolean ignoreIfNotExists);

    /**
     * List all partitions in the given table in fluss cluster asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     * </ul>
     *
     * @param tablePath The path of the table.
     */
    CompletableFuture<List<PartitionInfo>> listPartitionInfos(TablePath tablePath);

    /**
     * List partitions in the given table asynchronously, optionally including coordinator-managed
     * system partitions.
     *
     * <p>System partitions are created and managed by the coordinator to support internal table
     * functionality. For example, the {@code __historical__} partition is created when {@link
     * ConfigOptions#TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED} is enabled. It provides a shared
     * routing target for writes to expired partitions and, for primary-key tables, lookups of
     * expired partition data in lake storage.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     * </ul>
     *
     * @param tablePath The path of the table.
     * @param includeSystemPartitions If true, also include system partitions such as {@code
     *     __historical__}; otherwise, return only regular partitions.
     */
    CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath, boolean includeSystemPartitions);

    /**
     * List all partitions in fluss cluster that are under the given table and the given partial
     * PartitionSpec asynchronously.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     *   <li>{@link InvalidPartitionException} if the input partition spec is invalid.
     * </ul>
     *
     * @param tablePath The path of the table.
     * @param partialPartitionSpec Part of table partition spec
     */
    CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath, PartitionSpec partialPartitionSpec);

    /**
     * Lists regular partitions that match a predicate asynchronously, optionally including system
     * partitions.
     *
     * <p>The predicate fields must correspond to the table's partition keys, in the order returned
     * by {@link TableInfo#getPartitionKeys()}, with their types defined by the table schema. System
     * partitions are included regardless of the predicate when requested.
     *
     * @param tablePath The path of the partitioned table.
     * @param predicate The predicate on partition keys.
     * @param includeSystemPartitions Whether to include system partitions.
     */
    default CompletableFuture<List<PartitionInfo>> listPartitionInfosByPredicate(
            TablePath tablePath, Predicate predicate, boolean includeSystemPartitions) {
        return getTableInfo(tablePath)
                .thenCompose(
                        tableInfo ->
                                listPartitionInfosByPredicate(
                                        tableInfo, predicate, includeSystemPartitions));
    }

    /**
     * Lists regular partitions that match a predicate using already resolved table metadata,
     * optionally including system partitions.
     *
     * @param tableInfo Current metadata for the partitioned table.
     * @param predicate The predicate on the partition row type of the table.
     * @param includeSystemPartitions Whether to include system partitions.
     * @see #listPartitionInfosByPredicate(TablePath, Predicate, boolean)
     */
    default CompletableFuture<List<PartitionInfo>> listPartitionInfosByPredicate(
            TableInfo tableInfo, Predicate predicate, boolean includeSystemPartitions) {
        return listPartitionInfos(tableInfo.getTablePath(), includeSystemPartitions)
                .thenApply(
                        partitions ->
                                ClientUtils.filterPartitionInfos(
                                        partitions,
                                        PartitionUtils.partitionRowType(tableInfo),
                                        predicate,
                                        includeSystemPartitions));
    }

    /**
     * Create a new partition for a partitioned table.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     *   <li>{@link PartitionAlreadyExistsException} if the partition already exists and {@code
     *       ignoreIfExists} is false.
     *   <li>{@link InvalidPartitionException} if the input partition spec is invalid.
     *   <li>{@link TooManyPartitionsException} if the number of partitions is larger than the
     *       maximum number of partitions of one table, see {@link ConfigOptions#MAX_PARTITION_NUM}.
     *   <li>{@link TooManyBucketsException} if the number of buckets is larger than the maximum
     *       number of buckets of one partition, see {@link ConfigOptions#MAX_BUCKET_NUM}.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @param partitionSpec The partition spec to add.
     * @param ignoreIfExists Flag to specify behavior when a partition with the given name already
     *     exists: if set to false, throw a PartitionAlreadyExistsException, if set to true, do
     *     nothing.
     */
    CompletableFuture<Void> createPartition(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfExists);

    /**
     * Drop a partition from a partitioned table.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned.
     *   <li>{@link PartitionNotExistException} if the partition not exists and {@code
     *       ignoreIfExists} is false.
     *   <li>{@link InvalidPartitionException} if the input partition spec is invalid.
     * </ul>
     *
     * @param tablePath The table path of the table.
     * @param partitionSpec The partition spec to drop.
     * @param ignoreIfNotExists Flag to specify behavior when a partition with the given name does
     *     not exist: if set to false, throw a PartitionNotExistException, if set to true, do
     *     nothing.
     */
    CompletableFuture<Void> dropPartition(
            TablePath tablePath, PartitionSpec partitionSpec, boolean ignoreIfNotExists);

    /**
     * Get the latest kv snapshots of the given table asynchronously. A kv snapshot is a snapshot of
     * a bucket of a primary key table at a certain point in time. Therefore, there are at-most
     * {@code N} snapshots for a primary key table, {@code N} is the number of buckets.
     *
     * <p>Each bucket uses its designated recovery snapshot when present. Its ID need not be the
     * largest retained snapshot ID. Buckets without a designation use the largest registered ID.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link NonPrimaryKeyTableException} if the table is not a primary key table.
     *   <li>{@link PartitionNotExistException} if the table is partitioned, use {@link
     *       #getLatestKvSnapshots(TablePath, String)} instead to get the latest kv snapshot of a
     *       partition of a partitioned table.
     *   <li>
     * </ul>
     *
     * @param tablePath the table path of the table.
     */
    CompletableFuture<KvSnapshots> getLatestKvSnapshots(TablePath tablePath);

    /**
     * Get the latest kv snapshots of the given table partition asynchronously. A kv snapshot is a
     * snapshot of a bucket of a primary key table at a certain point in time. Therefore, there are
     * at-most {@code N} snapshots for a partition of a primary key table, {@code N} is the number
     * of buckets.
     *
     * <p>Uses the same recovery snapshot selection as {@link #getLatestKvSnapshots(TablePath)}.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link TableNotExistException} if the table does not exist.
     *   <li>{@link NonPrimaryKeyTableException} if the table is not a primary key table.
     *   <li>{@link PartitionNotExistException} if the partition does not exist
     *   <li>{@link TableNotPartitionedException} if the table is not partitioned, use {@link
     *       #getLatestKvSnapshots(TablePath)} instead to get the latest kv snapshots for a
     *       non-partitioned table.
     * </ul>
     *
     * @param tablePath the table path of the table.
     * @param partitionName the partition name, see {@link ResolvedPartitionSpec#getPartitionName}
     *     for the format of the partition name.
     */
    CompletableFuture<KvSnapshots> getLatestKvSnapshots(TablePath tablePath, String partitionName);

    /**
     * Returns startup snapshots for the log scanner's read mode. Pass {@code null} as the partition
     * name for a non-partitioned table.
     */
    CompletableFuture<KvSnapshots> getLatestKvSnapshots(
            TablePath tablePath, @Nullable String partitionName, ReadMode readMode);

    /**
     * Get the kv snapshot metadata of the given kv snapshot asynchronously. The kv snapshot
     * metadata including the snapshot files for the kv tablet and the log offset for the changelog
     * at the snapshot time.
     *
     * <p>The following exceptions can be anticipated when calling {@code get()} on returned future.
     *
     * <ul>
     *   <li>{@link KvSnapshotNotExistException} if the snapshot does not exist.
     * </ul>
     *
     * @param bucket the table bucket of the kv snapshot.
     * @param snapshotId the snapshot id.
     */
    CompletableFuture<KvSnapshotMetadata> getKvSnapshotMetadata(
            TableBucket bucket, long snapshotId);

    /**
     * Creates a new KV snapshot lease with the given ID and duration.
     *
     * @param leaseId the unique identifier for the lease
     * @param leaseDurationMs the lease duration in milliseconds
     * @return a {@link KvSnapshotLease} instance representing the created lease
     */
    KvSnapshotLease createKvSnapshotLease(String leaseId, long leaseDurationMs);

    /**
     * Retrieves the absolute latest lake snapshot metadata for a table asynchronously.
     *
     * <p>This returns the most recent snapshot regardless of its visibility or compaction status.
     * It includes the latest tiered offsets for all buckets.
     *
     * <p><b>NOTE: This API is not intended for union reads and should be considered internal.</b>
     * For union read operations (e.g. Flink/Spark reading from Fluss + lake), use {@link
     * #getReadableLakeSnapshot(TablePath)} instead. Using this method for union reads can lead to
     * data loss when the latest tiered snapshot is not yet readable (e.g. Paimon DV tables with
     * un-compacted L0 data). This method remains for internal use cases such as tiering commit and
     * readable-offset resolution.
     *
     * <p>Exceptions expected when calling {@code get()} on the returned future:
     *
     * <ul>
     *   <li>{@link TableNotExistException}: If the table does not exist.
     *   <li>{@link LakeTableSnapshotNotExistException}: If no any snapshots.
     * </ul>
     *
     * @param tablePath The path of the target table.
     * @return A future returning the latest tiered snapshot.
     */
    CompletableFuture<LakeSnapshot> getLatestLakeSnapshot(TablePath tablePath);

    /**
     * Retrieves a specific historical lake snapshot by its ID asynchronously.
     *
     * <p>It provides the tiered bucket offsets as they existed at the moment the specified snapshot
     * was committed.
     *
     * <p>Exceptions expected when calling {@code get()} on the returned future:
     *
     * <ul>
     *   <li>{@link TableNotExistException}: If the table does not exist.
     *   <li>{@link LakeTableSnapshotNotExistException}: If the specified snapshot ID is missing in
     *       Fluss
     * </ul>
     *
     * @param tablePath The path of the target table.
     * @param snapshotId The unique identifier of the snapshot.
     * @return A future returning the specific lake snapshot.
     */
    CompletableFuture<LakeSnapshot> getLakeSnapshot(TablePath tablePath, long snapshotId);

    /**
     * Retrieves the latest readable lake snapshot and its corresponding readable log offsets.
     *
     * <p>For Paimon DV tables, the tiered log offset may not be readable because the corresponding
     * data might be in the L0 layer. Using tiered offset directly can lead to data loss. This
     * method returns a readable snapshot (where L0 data has been compacted) and its corresponding
     * readable offsets, which represent safe log offsets that can be read without data loss.
     *
     * <p>For union read operations, use this method instead of {@link
     * #getLatestLakeSnapshot(TablePath)} to ensure data safety and avoid data loss.
     *
     * <p>Exceptions expected when calling {@code get()} on the returned future:
     *
     * <ul>
     *   <li>{@link TableNotExistException}: If the table does not exist.
     *   <li>{@link LakeTableSnapshotNotExistException}: If no readable snapshot exists yet.
     * </ul>
     *
     * @param tablePath The path of the target table.
     * @return A future returning a {@link LakeSnapshot} containing the readable snapshot ID and
     *     readable log offsets for each bucket.
     */
    CompletableFuture<LakeSnapshot> getReadableLakeSnapshot(TablePath tablePath);

    /**
     * Gets the deletion vectors of a bucket of a primary key table with deletion vectors from the
     * bucket's leader: the log deletion vector, and the lake deletion vectors of the data files of
     * a lake snapshot (see {@link DeletionVectors}).
     *
     * <p>Exceptions expected when calling {@code get()} on the returned future:
     *
     * <ul>
     *   <li>{@link DeletionVectorsNotReadyException}: If the leader cannot serve them yet, for
     *       example while it rebuilds its position index.
     *   <li>{@link StaleSnapshotException}: If the leader is on a newer lake snapshot.
     *   <li>{@link InvalidTableException}: If the table has no deletion vectors.
     *   <li>{@link LeaderNotAvailableException}: If the bucket's leader is unknown.
     * </ul>
     *
     * @param tablePath the path of the table
     * @param tableBucket the bucket
     * @param snapshotId the lake snapshot the deletion vectors are on, -1 for the empty lake, or
     *     null for the snapshot the leader serves
     * @return a future returning the bucket's deletion vectors
     * @since 1.1
     */
    CompletableFuture<DeletionVectors> getDeletionVectors(
            TablePath tablePath, TableBucket tableBucket, @Nullable Long snapshotId);

    /**
     * List offset for the specified buckets. This operation enables to find the beginning offset,
     * end offset as well as the offset matching a timestamp in buckets.
     *
     * @param tablePath the table path of the table.
     * @param buckets the buckets to fetch offset.
     * @param offsetSpec the offset spec to fetch.
     */
    ListOffsetsResult listOffsets(
            TablePath tablePath, Collection<Integer> buckets, OffsetSpec offsetSpec);

    /**
     * List offset for the specified buckets. This operation enables to find the beginning offset,
     * end offset as well as the offset matching a timestamp in buckets.
     *
     * @param tablePath the table path of the table.
     * @param partitionName the partition name of the partition,see {@link
     *     ResolvedPartitionSpec#getPartitionName} * for the format of the partition name.
     * @param buckets the buckets to fetch offset.
     * @param offsetSpec the offset spec to fetch.
     */
    ListOffsetsResult listOffsets(
            TablePath tablePath,
            String partitionName,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec);

    /**
     * Lists offsets for the specified buckets of a physical table or partition.
     *
     * <p>The supplied table and partition IDs are used for metadata routing and offset requests. If
     * a table or partition is dropped and recreated with the same name, the new physical IDs are
     * never substituted for the supplied IDs.
     *
     * <p>This method does not provide an atomic snapshot across multiple calls. Concurrent deletion
     * may cause the lookup to fail, or an existing replica may still serve offsets for the original
     * physical IDs while deletion propagates.
     *
     * @param tablePath the table path corresponding to the table ID
     * @param tableId the physical table ID
     * @param partitionId the physical partition ID, or null for a non-partitioned table
     * @param buckets the buckets to fetch offsets for
     * @param offsetSpec the offset specification
     */
    default ListOffsetsResult listOffsets(
            TablePath tablePath,
            long tableId,
            @Nullable Long partitionId,
            Collection<Integer> buckets,
            OffsetSpec offsetSpec) {
        throw new UnsupportedOperationException("Physical offset queries are not supported.");
    }

    /**
     * Alters the committed offsets of a consumer group for the given table buckets.
     *
     * <p>This method is useful for resetting offsets, e.g. re-playing or skipping records. The
     * first successful offset commit for a new group ID also creates its group metadata. If the
     * group owner is unavailable, the returned futures can complete exceptionally.
     *
     * @param groupId the consumer group id
     * @param newOffsets the non-negative offsets (and optional metadata) to commit, keyed by table
     *     bucket
     * @return a result exposing per-bucket futures and an aggregate future
     */
    AlterConsumerGroupOffsetsResult alterConsumerGroupOffsets(
            String groupId, Map<TableBucket, OffsetMetadata> newOffsets);

    /**
     * Lists all committed offsets of a consumer group.
     *
     * @param groupId the consumer group id
     * @return a future completed with the committed offsets keyed by table bucket
     */
    CompletableFuture<Map<TableBucket, OffsetMetadata>> listConsumerGroupOffsets(String groupId);

    /**
     * Lists the committed offsets of a consumer group for the given table buckets.
     *
     * <p>An empty set selects no buckets and returns a completed future containing an empty map.
     *
     * @param groupId the consumer group id
     * @param buckets the table buckets whose committed offsets are listed
     * @return a future completed with the committed offsets keyed by table bucket
     */
    CompletableFuture<Map<TableBucket, OffsetMetadata>> listConsumerGroupOffsets(
            String groupId, Set<TableBucket> buckets);

    /**
     * Lists all consumer groups hosted across the tablet servers of the cluster.
     *
     * <p>The result aggregates groups from every alive tablet server and de-duplicates them by
     * group id. If any tablet server request fails, the returned future completes exceptionally.
     *
     * @return a future completed with the ids of the consumer groups
     */
    CompletableFuture<Collection<String>> listConsumerGroups();

    /**
     * Deletes the given consumer groups.
     *
     * <p>All group IDs are validated before any deletion starts. Deleting a group removes its
     * committed offsets. Each distinct group ID is deleted once and has its own result future.
     *
     * @param groupIds the consumer group ids to delete
     * @return a result exposing per-group futures and an aggregate future
     * @throws InvalidConsumerGroupIdException if any group ID is null or invalid
     */
    DeleteConsumerGroupsResult deleteConsumerGroups(Collection<String> groupIds);

    /**
     * Deletes the committed offsets of the selected table buckets for a consumer group.
     *
     * <p>The returned result exposes a future per bucket, so callers can inspect which deletions
     * succeeded and which failed.
     *
     * @param groupId the consumer group id
     * @param buckets the table buckets whose committed offsets should be deleted
     * @return a result exposing per-bucket futures and an aggregate future
     */
    DeleteConsumerGroupOffsetsResult deleteConsumerGroupOffsets(
            String groupId, Set<TableBucket> buckets);

    /**
     * Asynchronously gets the statistics of this table.
     *
     * @return A future TableStats
     */
    CompletableFuture<TableStats> getTableStats(TablePath tablePath);

    /**
     * Retrieves ACL entries filtered by principal for the specified resource.
     *
     * <p>1. Validates the user has 'describe' permission on the resource. 2. Returns entries
     * matching the principal if permitted; throws an exception otherwise.
     *
     * @return A CompletableFuture containing the filtered ACL entries.
     */
    CompletableFuture<Collection<AclBinding>> listAcls(AclBindingFilter aclBindingFilter);

    /**
     * Creates multiple ACL entries in a single atomic operation.
     *
     * <p>1. Validates the user has 'ALL' permission on the resource. 2. Creates the ACL entries if
     * valid and permitted.
     *
     * <p>Each entry in {@code aclBindings} must have a valid principal, operation and permission.
     *
     * @param aclBindings List of ACL entries to create.
     * @return A CompletableFuture indicating completion of the operation.
     */
    CreateAclsResult createAcls(Collection<AclBinding> aclBindings);

    /**
     * Removes multiple ACL entries in a single atomic operation.
     *
     * <p>1. Validates the user has 'ALL' permission on the resource. 2. Removes entries only if
     * they exactly match the provided entries (principal, operation, permission). 3. Does not
     * remove entries if any of the ACL entries do not exist.
     *
     * @param filters List of ACL entries to remove.
     * @return A CompletableFuture indicating completion of the operation.
     */
    DropAclsResult dropAcls(Collection<AclBindingFilter> filters);

    /**
     * Describe the configs of the cluster.
     *
     * @return A CompletableFuture containing the configs of the cluster.
     */
    CompletableFuture<Collection<ConfigEntry>> describeClusterConfigs();

    /**
     * Alter the configs of the cluster.
     *
     * @param configs List of configs to alter.
     * @return A CompletableFuture indicating completion of the operation.
     */
    CompletableFuture<Void> alterClusterConfigs(Collection<AlterConfig> configs);

    /**
     * Add server tag to the specified tabletServers, one tabletServer can only have one serverTag.
     *
     * <p>If one tabletServer failed adding tag, none of the tags will take effect.
     *
     * <p>If one tabletServer already has a serverTag, and the serverTag is same with the existing
     * one, this operation will be ignored.
     *
     * <ul>
     *   <li>{@link AuthorizationException} If the authenticated user doesn't have cluster
     *       permissions.
     *   <li>{@link ServerNotExistException} If the tabletServer in {@code tabletServers} does not
     *       exist.
     *   <li>{@link ServerTagAlreadyExistException} If the server tag already exists for any one of
     *       the tabletServers, and the server tag is different from the existing one.
     * </ul>
     *
     * @param tabletServers the tabletServers we want to add server tags.
     * @param serverTag the server tag to be added.
     */
    CompletableFuture<Void> addServerTag(List<Integer> tabletServers, ServerTag serverTag);

    /**
     * Remove server tag from the specified tabletServers.
     *
     * <p>If one tabletServer failed removing tag, none of the tags will be removed.
     *
     * <p>No exception will be thrown if the server already has no any server tag now.
     *
     * <ul>
     *   <li>{@link AuthorizationException} If the authenticated user doesn't have cluster
     *       permissions.
     *   <li>{@link ServerNotExistException} If the tabletServer in {@code tabletServers} does not
     *       exist.
     *   <li>{@link ServerTagNotExistException} If the server tag does not exist for any one of the
     *       tabletServers.
     * </ul>
     *
     * @param tabletServers the tabletServers we want to remove server tags.
     */
    CompletableFuture<Void> removeServerTag(List<Integer> tabletServers, ServerTag serverTag);

    /**
     * Add a server tag to all currently registered tabletServers in the specified racks.
     *
     * <p>Rack membership is resolved once to a snapshot of server IDs. TabletServers registered in
     * those racks later do not inherit the tag. Callers must cordon the racks before invoking this
     * method if new tabletServers must not enter them.
     *
     * <p>If no registered tabletServer matches, authorization is still checked and the operation
     * completes successfully without making changes.
     *
     * @param racks the rack identifiers to match. Must not be null or empty and must not contain
     *     null, empty, or whitespace-only elements.
     * @param serverTag the server tag to add. Must not be null.
     * @throws IllegalArgumentException if {@code racks} is empty or contains a null, empty, or
     *     whitespace-only element.
     */
    CompletableFuture<Void> addServerTagByRack(List<String> racks, ServerTag serverTag);

    /**
     * Remove a server tag from all currently registered tabletServers in the specified racks.
     *
     * <p>Only current rack membership is considered. Tags on offline tabletServers or tabletServers
     * that moved to another rack must be removed by ID with {@link #removeServerTag}.
     *
     * <p>If no registered tabletServer matches, authorization is still checked and the operation
     * completes successfully without making changes.
     *
     * @param racks the rack identifiers to match. Must not be null or empty and must not contain
     *     null, empty, or whitespace-only elements.
     * @param serverTag the server tag to remove. Must not be null.
     * @throws IllegalArgumentException if {@code racks} is empty or contains a null, empty, or
     *     whitespace-only element.
     */
    CompletableFuture<Void> removeServerTagByRack(List<String> racks, ServerTag serverTag);

    /**
     * Based on the provided {@code priorityGoals}, Fluss performs load balancing on the cluster's
     * bucket load.
     *
     * <p>More details, Fluss collects the cluster's load information and optimizes to perform load
     * balancing according to the user-defined {@code priorityGoals}.
     *
     * <p>Currently, Fluss only supports one active rebalance task in the cluster. If an uncompleted
     * rebalance task exists, Fluss will return the uncompleted rebalance task's progress.
     *
     * <p>If you want to cancel the rebalance task, you can use {@link #cancelRebalance(String)}
     *
     * <ul>
     *   <li>{@link AuthorizationException} If the authenticated user doesn't have cluster
     *       permissions.
     *   <li>{@link RebalanceFailureException} If the rebalance failed. Such as there is an
     *       inProgress execution.
     * </ul>
     *
     * @param priorityGoals the goals to be optimized.
     * @return the rebalance id. If there is no rebalance task in progress, it will trigger a new
     *     rebalance task and return the rebalance id.
     */
    CompletableFuture<String> rebalance(List<GoalType> priorityGoals);

    /**
     * List the rebalance progress.
     *
     * <ul>
     *   <li>{@link AuthorizationException} If the authenticated user doesn't have cluster
     *       permissions.
     *   <li>{@link NoRebalanceInProgressException} If there are no rebalance tasks in progress for
     *       the input rebalanceId.
     * </ul>
     *
     * @param rebalanceId the rebalance id to list progress, if it is null means list the in
     *     progress rebalance task's.
     * @return the rebalance process.
     */
    CompletableFuture<Optional<RebalanceProgress>> listRebalanceProgress(
            @Nullable String rebalanceId);

    /**
     * Cannel the rebalance task.
     *
     * <ul>
     *   <li>{@link AuthorizationException} If the authenticated user doesn't have cluster
     *       permissions.
     *   <li>{@link NoRebalanceInProgressException} If there are no rebalance tasks in progress or
     *       the rebalance id is not exists.
     * </ul>
     *
     * @param rebalanceId the rebalance id to cancel, if it is null means cancel the exists
     *     rebalance task. If rebalanceId is not exists in server, {@link
     *     NoRebalanceInProgressException} will be thrown.
     */
    CompletableFuture<Void> cancelRebalance(@Nullable String rebalanceId);

    // ==================================================================================
    // Producer Offset Management APIs (for Exactly-Once Semantics)
    // ==================================================================================

    /**
     * Register producer offset snapshot.
     *
     * <p>This method provides atomic "check and register" semantics:
     *
     * <ul>
     *   <li>If snapshot does not exist: create new snapshot and return {@link
     *       RegisterResult#CREATED}
     *   <li>If snapshot already exists: do NOT overwrite and return {@link
     *       RegisterResult#ALREADY_EXISTS}
     * </ul>
     *
     * <p>The atomicity is guaranteed by the server implementation. This enables the caller to
     * determine whether undo recovery is needed based on the return value.
     *
     * <p>The snapshot will be automatically cleaned up after the configured TTL expires.
     *
     * <p>This API is typically used by Flink Operator Coordinator at job startup to register the
     * initial offset snapshot before any data is written.
     *
     * @param producerId the ID of the producer (typically Flink job ID)
     * @param offsets map of TableBucket to offset for all tables
     * @return a CompletableFuture containing the registration result indicating whether the
     *     snapshot was newly created or already existed
     * @since 0.9
     */
    CompletableFuture<RegisterResult> registerProducerOffsets(
            String producerId, Map<TableBucket, Long> offsets);

    /**
     * Get producer offset snapshot.
     *
     * <p>This method retrieves the registered offset snapshot for a producer. Returns null if no
     * snapshot exists for the given producer ID.
     *
     * <p>This API is typically used by Flink Operator Coordinator at job startup to check if a
     * previous snapshot exists (indicating a failover before first checkpoint).
     *
     * @param producerId the ID of the producer
     * @return a CompletableFuture containing the producer offsets, or null if not found
     * @since 0.9
     */
    CompletableFuture<ProducerOffsetsResult> getProducerOffsets(String producerId);

    /**
     * Delete producer offset snapshot.
     *
     * <p>This method deletes the registered offset snapshot for a producer. This is typically
     * called after the first checkpoint completes successfully, as the checkpoint state will be
     * used for recovery instead of the initial snapshot.
     *
     * @param producerId the ID of the producer
     * @return a CompletableFuture that completes when deletion succeeds
     * @since 0.9
     */
    CompletableFuture<Void> deleteProducerOffsets(String producerId);

    /**
     * Get the health status of the cluster asynchronously.
     *
     * <p>The returned {@link ClusterHealth} contains replica statistics and an overall {@link
     * ClusterHealthStatus}:
     *
     * <ul>
     *   <li>{@link ClusterHealthStatus#GREEN} — all replicas are in-sync and all leaders are
     *       active. The cluster is fully healthy.
     *   <li>{@link ClusterHealthStatus#YELLOW} — all leaders are active, but some replicas have not
     *       yet rejoined the in-sync replica set (ISR).
     *   <li>{@link ClusterHealthStatus#RED} — one or more leader replicas have not yet been
     *       confirmed active (e.g., leader election or KV snapshot recovery is still in progress).
     *   <li>{@link ClusterHealthStatus#UNKNOWN} — the Coordinator was unable to determine cluster
     *       health (e.g., the server does not support this API).
     * </ul>
     *
     * <p>This API is designed for the situation like a Kubernetes readiness-probe gate during
     * rolling upgrades: only proceed to the next pod when the status is {@code GREEN}, ensuring all
     * replicas have fully recovered before the next server is restarted.
     *
     * @return a {@link CompletableFuture} that completes with the cluster health information.
     * @since 1.0
     */
    CompletableFuture<ClusterHealth> getClusterHealth();

    /**
     * Describe the coordinators, live tablet servers and per-server replica loads asynchronously.
     *
     * <p>The returned {@link ClusterDescription} provides node addresses, racks, server tags and
     * reported software versions, together with replica loads keyed by server ID. Besides the
     * active coordinator, it lists the currently live standby coordinators of a high-availability
     * deployment. Live servers have explicit loads even when they host no replicas. Loads also
     * include offline servers with assigned replicas. A missing load means statistics are
     * unavailable and must never be interpreted as zero replicas.
     *
     * <p>This API requires DESCRIBE permission on the cluster resource. Retriable failures trigger
     * a metadata refresh and one retry to handle coordinator address changes. Servers that do not
     * support this API fail with {@link UnsupportedVersionException}.
     *
     * <p>Requests currently go directly to the coordinator, which aggregates replica loads on its
     * event thread. Avoid high request volumes or frequent polling, as these can delay other
     * coordinator work. A future implementation may route requests to a randomly selected tablet
     * server to reduce coordinator load.
     *
     * <p>This API is designed for operational tooling (e.g., a Kubernetes operator):
     *
     * <ul>
     *   <li>scale-in safety gate - a tablet server may only be removed once its {@code numReplicas}
     *       is {@code 0}, since terminating a non-empty server causes under-replication or data
     *       unavailability;
     *   <li>rolling-upgrade gate - only proceed to the next server when the previous one is green
     *       again ({@code inSyncReplicas == numReplicas && activeLeaderReplicas ==
     *       numLeaderReplicas && leaderlessReplicas == 0}, see {@link TabletServerDescription});
     *   <li>reporting per-server tablet load in cluster status.
     * </ul>
     *
     * @return a {@link CompletableFuture} that completes with the cluster description.
     * @since 1.1
     */
    CompletableFuture<ClusterDescription> describeCluster();

    /**
     * List per-bucket remote log manifest entries for a table or partition scope.
     *
     * @param tableId the table to query
     * @param partitionId optional partition id (null for non-partitioned tables)
     * @return per-bucket manifest paths and end offsets
     */
    CompletableFuture<List<RemoteLogManifestInfo>> listRemoteLogManifests(
            long tableId, @Nullable Long partitionId);

    /**
     * List per-bucket active KV snapshot ids for a table or partition scope.
     *
     * @param tableId the table to query
     * @param partitionId optional partition id (null for non-partitioned tables)
     * @return per-bucket active snapshot ids grouped by bucket
     */
    CompletableFuture<ActiveKvSnapshots> listKvSnapshots(long tableId, @Nullable Long partitionId);

    /**
     * Returns the position index delta manifest registered for the given lake snapshot.
     *
     * @throws LakeTableSnapshotNotExistException through the future if the snapshot has no
     *     registered position index delta
     * @since 1.1
     */
    CompletableFuture<String> getPositionIndexDeltaManifestPath(long tableId, long snapshotId);
}
