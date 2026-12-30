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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DatabaseAlreadyExistException;
import org.apache.fluss.exception.DatabaseNotEmptyException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.LakeTableAlreadyExistException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.fluss.exception.TooManyBucketsException;
import org.apache.fluss.exception.TooManyPartitionsException;
import org.apache.fluss.lake.lakestorage.LakeCatalog;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.DatabaseInfo;
import org.apache.fluss.metadata.DatabaseSummary;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.LakeTableUtil;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.entity.DatabasePropertyChanges;
import org.apache.fluss.server.entity.TablePropertyChanges;
import org.apache.fluss.server.utils.TableDescriptorValidation;
import org.apache.fluss.server.zk.ZkIndexOperations;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.DatabaseRegistration;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;
import org.apache.fluss.utils.function.RunnableWithException;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

import static org.apache.fluss.config.FlussConfigUtils.isLegacySequenceGroupOption;
import static org.apache.fluss.config.FlussConfigUtils.isSequenceGroupOption;
import static org.apache.fluss.server.utils.TableDescriptorValidation.validateAlterTableProperties;
import static org.apache.fluss.server.utils.TableDescriptorValidation.validateAlterTableSchema;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/** A manager for metadata. */
public class MetadataManager {

    private static final Logger LOG = LoggerFactory.getLogger(MetadataManager.class);

    /**
     * Max internal retries for the side-effect-free ALTER read-modify-write when a CAS/epoch
     * conflict (BadVersionException) indicates a concurrent metadata change.
     */
    private static final int MAX_ALTER_TABLE_RETRIES = 3;

    private final ZooKeeperClient zookeeperClient;
    private final int maxPartitionNum;
    private final int maxBucketNum;
    private final LakeCatalogDynamicLoader lakeCatalogDynamicLoader;

    // Auto partitioning and DDL share this manager. Keep table identity validation and
    // partition registration atomic with table deletion, including cascading database drops.
    private final Lock partitionRegistrationLock = new ReentrantLock();

    public static final Set<String> SENSITIVE_TABLE_OPTIONS = new HashSet<>();

    static {
        SENSITIVE_TABLE_OPTIONS.add("password");
        SENSITIVE_TABLE_OPTIONS.add("secret");
        SENSITIVE_TABLE_OPTIONS.add("key");
    }

    /**
     * Creates a new metadata manager.
     *
     * @param zookeeperClient the zookeeper client
     * @param conf the cluster configuration
     */
    public MetadataManager(
            ZooKeeperClient zookeeperClient,
            Configuration conf,
            LakeCatalogDynamicLoader lakeCatalogDynamicLoader) {
        this.zookeeperClient = zookeeperClient;
        this.maxPartitionNum = conf.get(ConfigOptions.MAX_PARTITION_NUM);
        this.maxBucketNum = conf.get(ConfigOptions.MAX_BUCKET_NUM);
        this.lakeCatalogDynamicLoader = lakeCatalogDynamicLoader;
    }

    /** Validates a descriptor and its Kafka topic identity before persistence. */
    public void validateTableDescriptor(TablePath tablePath, TableDescriptor tableDescriptor) {
        TableDescriptorValidation.validateTableDescriptor(
                tableDescriptor,
                maxBucketNum,
                lakeCatalogDynamicLoader.getLakeCatalogContainer().getDataLakeFormat());
        KafkaTableSchema.validateTablePath(tablePath, tableDescriptor);
    }

    public void createDatabase(
            String databaseName, DatabaseDescriptor databaseDescriptor, boolean ignoreIfExists)
            throws DatabaseAlreadyExistException {
        if (databaseExists(databaseName)) {
            if (ignoreIfExists) {
                return;
            }
            throw new DatabaseAlreadyExistException(
                    "Database " + databaseName + " already exists.");
        }

        DatabaseRegistration databaseRegistration = DatabaseRegistration.of(databaseDescriptor);
        try {
            zookeeperClient.registerDatabase(databaseName, databaseRegistration);
        } catch (Exception e) {
            if (e instanceof KeeperException.NodeExistsException) {
                if (ignoreIfExists) {
                    return;
                }
                throw new DatabaseAlreadyExistException(
                        "Database " + databaseName + " already exists.");
            } else {
                throw new FlussRuntimeException("Failed to create database: " + databaseName, e);
            }
        }
    }

    public void alterDatabaseProperties(
            String databaseName,
            DatabasePropertyChanges databasePropertyChanges,
            boolean ignoreIfNotExists) {
        try {
            // Check if database exists
            if (!databaseExists(databaseName)) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw new DatabaseNotExistException("Database " + databaseName + " not exists.");
            }

            DatabaseRegistration databaseRegistration = getDatabaseRegistration(databaseName);
            DatabaseDescriptor currentDescriptor = databaseRegistration.toDatabaseDescriptor();

            // Create updated descriptor
            DatabaseDescriptor newDescriptor =
                    getUpdatedDatabaseDescriptor(currentDescriptor, databasePropertyChanges);

            if (newDescriptor != null) {
                // Update the database in ZooKeeper
                DatabaseRegistration updatedRegistration =
                        databaseRegistration.newProperties(newDescriptor);
                zookeeperClient.updateDatabase(databaseName, updatedRegistration);
                LOG.info("Successfully altered database properties for database: {}", databaseName);
            } else {
                LOG.info(
                        "No properties changed when alter database {}, skip update.", databaseName);
            }
        } catch (Exception e) {
            if (e instanceof DatabaseNotExistException) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw (DatabaseNotExistException) e;
            } else if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            } else {
                throw new FlussRuntimeException("Failed to alter database: " + databaseName, e);
            }
        }
    }

    @Nullable
    private DatabaseDescriptor getUpdatedDatabaseDescriptor(
            DatabaseDescriptor currentDescriptor, DatabasePropertyChanges changes) {
        Map<String, String> newCustomProperties =
                new HashMap<>(currentDescriptor.getCustomProperties());
        // set properties
        newCustomProperties.putAll(changes.customPropertiesToSet);
        // reset properties
        newCustomProperties.keySet().removeAll(changes.customPropertiesToReset);

        if (newCustomProperties.equals(currentDescriptor.getCustomProperties())
                && changes.commentToSet == null) {
            return null;
        }

        String newComment;
        if (changes.commentToSet != null) {
            // If comment is set to empty string, it means to reset the comment
            if (changes.commentToSet.isEmpty()) {
                newComment = null;
            } else {
                newComment = changes.commentToSet;
            }
        } else {
            newComment = currentDescriptor.getComment().orElse(null);
        }

        return DatabaseDescriptor.builder()
                .customProperties(newCustomProperties)
                .comment(newComment)
                .build();
    }

    public DatabaseInfo getDatabase(String databaseName) throws DatabaseNotExistException {
        DatabaseRegistration databaseReg = getDatabaseRegistration(databaseName);
        return new DatabaseInfo(
                databaseName,
                databaseReg.toDatabaseDescriptor(),
                databaseReg.createdTime,
                databaseReg.modifiedTime);
    }

    public DatabaseRegistration getDatabaseRegistration(String databaseName) {
        Optional<DatabaseRegistration> optionalDB;
        try {
            optionalDB = zookeeperClient.getDatabase(databaseName);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format("Fail to get database '%s'.", databaseName), e);
        }

        if (!optionalDB.isPresent()) {
            throw new DatabaseNotExistException("Database '" + databaseName + "' does not exist.");
        }
        return optionalDB.get();
    }

    public boolean databaseExists(String databaseName) {
        return uncheck(
                () -> zookeeperClient.databaseExists(databaseName),
                "Fail to check database exists or not");
    }

    public List<String> listDatabases() {
        return uncheck(zookeeperClient::listDatabases, "Fail to list database");
    }

    public List<DatabaseSummary> listDatabaseSummaries(Collection<String> databaseNames) {
        return uncheck(
                () -> zookeeperClient.listDatabaseSummaries(databaseNames),
                "Fail to get database summaries for " + databaseNames);
    }

    public List<String> listTables(String databaseName) throws DatabaseNotExistException {
        if (!databaseExists(databaseName)) {
            throw new DatabaseNotExistException("Database " + databaseName + " does not exist.");
        }
        return uncheck(
                () -> zookeeperClient.listTables(databaseName),
                "Fail to list tables for database:" + databaseName);
    }

    /**
     * List the partitions of the given table.
     *
     * @return a map from partition name to partition registration.
     */
    public Map<String, PartitionRegistration> listPartitions(TablePath tablePath)
            throws TableNotExistException, TableNotPartitionedException {
        return listPartitions(tablePath, null);
    }

    /**
     * List the partitions of the given table and partitionSpec.
     *
     * @return a map from partition name to partition registration.
     */
    public Map<String, PartitionRegistration> listPartitions(
            TablePath tablePath, ResolvedPartitionSpec partitionFilter)
            throws TableNotExistException, TableNotPartitionedException, InvalidPartitionException {
        TableInfo tableInfo = getTable(tablePath);
        return listPartitions(tablePath, tableInfo, partitionFilter);
    }

    /**
     * List the partitions of the given table and partition spec using the provided table metadata.
     *
     * @return a map from partition name to partition registration.
     */
    public Map<String, PartitionRegistration> listPartitions(
            TablePath tablePath,
            TableInfo tableInfo,
            @Nullable ResolvedPartitionSpec partitionFilter)
            throws TableNotExistException, TableNotPartitionedException, InvalidPartitionException {
        if (!tableInfo.isPartitioned()) {
            throw new TableNotPartitionedException(
                    "Table '" + tablePath + "' is not a partitioned table.");
        }
        try {
            if (partitionFilter == null) {
                return zookeeperClient.getPartitionRegistrations(tablePath);
            } else {

                return zookeeperClient.getPartitionRegistrations(
                        tablePath, tableInfo.getPartitionKeys(), partitionFilter);
            }
        } catch (InvalidPartitionException e) {
            throw e;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Fail to list partitions for table: %s, partitionSpec: %s.",
                            tablePath, partitionFilter),
                    e);
        }
    }

    /**
     * Lists matching regular partitions and optionally system partitions, reading registrations
     * only for selected names. System partitions bypass predicate evaluation.
     */
    public Map<String, PartitionRegistration> listPartitionsByPredicate(
            TableInfo tableInfo,
            RowType partitionRowType,
            Predicate predicate,
            boolean includeSystemPartitions) {
        TablePath tablePath = tableInfo.getTablePath();
        List<String> partitionKeys = tableInfo.getPartitionKeys();
        List<String> matchingNames = new ArrayList<>();
        for (String name : getPartitions(tablePath)) {
            if (PartitionUtils.HISTORICAL_PARTITION_VALUE.equals(name)) {
                if (includeSystemPartitions) {
                    matchingNames.add(name);
                }
                continue;
            }
            GenericRow row;
            try {
                ResolvedPartitionSpec spec =
                        ResolvedPartitionSpec.fromPartitionName(partitionKeys, name);
                row = PartitionUtils.toPartitionRow(spec.getPartitionValues(), partitionRowType);
            } catch (RuntimeException e) {
                throw new FlussRuntimeException(
                        String.format(
                                "Failed to parse partition '%s' of table '%s' as %s.",
                                name, tablePath, partitionRowType),
                        e);
            }
            if (predicate.test(row)) {
                matchingNames.add(name);
            }
        }
        return getPartitionRegistrations(tablePath, matchingNames);
    }

    public void dropDatabase(String name, boolean ignoreIfNotExists, boolean cascade)
            throws DatabaseNotExistException, DatabaseNotEmptyException {
        inLock(
                partitionRegistrationLock,
                () -> dropDatabaseLocked(name, ignoreIfNotExists, cascade));
    }

    private void dropDatabaseLocked(String name, boolean ignoreIfNotExists, boolean cascade) {
        if (CoordinatorServer.DEFAULT_DATABASE.equals(name)) {
            throw new UnsupportedOperationException(
                    "Cannot drop the default database '"
                            + name
                            + "'. The default database is required for cluster operation.");
        }
        if (!databaseExists(name)) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new DatabaseNotExistException("Database " + name + " does not exist.");
        }
        if (!cascade && !listTables(name).isEmpty()) {
            throw new DatabaseNotEmptyException("Database " + name + " is not empty.");
        }

        uncheck(() -> zookeeperClient.deleteDatabase(name), "Fail to drop database: " + name);
    }

    public void dropTable(TablePath tablePath, boolean ignoreIfNotExists)
            throws TableNotExistException {
        inLock(partitionRegistrationLock, () -> dropTableLocked(tablePath, ignoreIfNotExists));
    }

    private void dropTableLocked(TablePath tablePath, boolean ignoreIfNotExists) {
        if (!tableExists(tablePath)) {
            if (ignoreIfNotExists) {
                return;
            }
            throw new TableNotExistException("Table " + tablePath + " does not exist.");
        }

        // in here, we just delete the table node in zookeeper, which will then trigger
        // the physical deletion in tablet servers and assignments in zk
        uncheck(() -> zookeeperClient.deleteTable(tablePath), "Fail to drop table: " + tablePath);
    }

    public void completeDeleteTable(long tableId) {
        // final step for delete a table.
        // delete bucket assignments node, which will also delete the bucket state node,
        // so that all the zk nodes related to this table are deleted.
        rethrowIfIsNotNoNodeException(
                () -> zookeeperClient.deleteTableAssignment(tableId),
                String.format("Delete tablet assignment meta fail for table %s.", tableId));
    }

    public void completeDeletePartition(long partitionId) {
        // final step for delete a partition.
        // delete partition assignments node, which will also delete the bucket state node,
        // so that all the zk nodes related to this partition are deleted.
        rethrowIfIsNotNoNodeException(
                () -> zookeeperClient.deletePartitionAssignment(partitionId),
                String.format("Delete tablet assignment meta fail for partition %s.", partitionId));
    }

    /**
     * Creates the necessary metadata of the given table in zookeeper and return the table id.
     * Returns -1 if the table already exists and ignoreIfExists is true.
     *
     * @param tablePath the table path
     * @param remoteDataDir the remote data directory
     * @param tableToCreate the table descriptor describing the table to create
     * @param tableAssignment the table assignment, will be null when the table is partitioned table
     * @param ignoreIfExists whether to ignore if the table already exists
     * @return the table id
     */
    public long createTable(
            TablePath tablePath,
            String remoteDataDir,
            TableDescriptor tableToCreate,
            @Nullable TableAssignment tableAssignment,
            boolean ignoreIfExists)
            throws TableAlreadyExistException, DatabaseNotExistException {
        if (!databaseExists(tablePath.getDatabaseName())) {
            throw new DatabaseNotExistException(
                    "Database " + tablePath.getDatabaseName() + " does not exist.");
        }
        if (tableExists(tablePath)) {
            if (ignoreIfExists) {
                return -1;
            } else {
                throw new TableAlreadyExistException("Table " + tablePath + " already exists.");
            }
        }

        // register schema to zk
        // first register a schema to the zk, if then register the table
        // to zk fails, there's no harm to register a new schema to zk again
        try {
            zookeeperClient.registerFirstSchema(tablePath, tableToCreate.getSchema());
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Fail to register schema when creating table " + tablePath, e);
        }

        // register the table, we have registered the schema whose path have contained the node for
        // the table, then we won't need to create the node to store the table
        return uncheck(
                () -> {
                    // generate a table id
                    long tableId = zookeeperClient.getTableIdAndIncrement();
                    if (tableAssignment != null) {
                        // register table assignment
                        zookeeperClient.registerTableAssignment(tableId, tableAssignment);
                    }
                    TableRegistration registration =
                            TableRegistration.newTable(tableId, remoteDataDir, tableToCreate);
                    if (maintainsPartitionTombstone(
                            tableToCreate.isPartitioned(), tableToCreate.getSchema())) {
                        zookeeperClient.registerTableWithPartitionTombstone(
                                tablePath, registration);
                    } else {
                        zookeeperClient.registerTable(tablePath, registration, false);
                    }
                    return tableId;
                },
                "Fail to create table " + tablePath);
    }

    /**
     * Creates a table and its physical indexes atomically against the observed database version.
     */
    public long createTableWithIndexes(
            TablePath tablePath,
            String remoteDataDir,
            TableDescriptor tableToCreate,
            @Nullable TableAssignment mainTableAssignment,
            Map<String, TableAssignment> indexAssignmentsByName,
            int coordinatorEpochVersion,
            boolean ignoreIfExists) {
        Schema schema = tableToCreate.getSchema();
        checkArgument(
                tableToCreate.isPartitioned() == (mainTableAssignment == null),
                "Main table assignment must be absent for partitioned tables and present for non-partitioned tables.");
        if (mainTableAssignment != null) {
            validateBucketAssignment(
                    mainTableAssignment,
                    tableToCreate
                            .getTableDistribution()
                            .flatMap(TableDescriptor.TableDistribution::getBucketCount)
                            .orElseThrow(
                                    () ->
                                            new IllegalArgumentException(
                                                    "Main table bucket count is unresolved.")),
                    "table " + tablePath);
        }
        validateIndexAssignments(tablePath, tableToCreate, indexAssignmentsByName);

        try {
            String database = tablePath.getDatabaseName();
            int dbVersion =
                    zookeeperClient
                            .getDatabaseWithVersion(database)
                            .orElseThrow(
                                    () ->
                                            new DatabaseNotExistException(
                                                    "Database " + database + " does not exist."))
                            .zkVersion();
            long mainTableId = zookeeperClient.getTableIdAndIncrement();
            TableRegistration mainRegistration =
                    TableRegistration.newTable(mainTableId, remoteDataDir, tableToCreate);
            Map<String, Tuple2<IndexRegistration, TableAssignment>> indexes = new HashMap<>();
            for (Schema.Index index : schema.getIndexes()) {
                String name = index.getIndexName();
                long indexTableId = zookeeperClient.getTableIdAndIncrement();
                IndexRegistration registration =
                        IndexRegistration.newIndex(
                                mainTableId, indexTableId, tableToCreate, index, remoteDataDir);
                indexes.put(name, Tuple2.of(registration, indexAssignmentsByName.get(name)));
            }
            zookeeperClient.registerTableWithIndexes(
                    tablePath,
                    dbVersion,
                    coordinatorEpochVersion,
                    schema,
                    mainRegistration,
                    mainTableAssignment,
                    indexes);
            return mainTableId;
        } catch (TableAlreadyExistException exists) {
            if (ignoreIfExists) {
                return -1L;
            }
            throw exists;
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new FlussRuntimeException(
                    "Failed to create table with indexes " + tablePath, failure);
        }
    }

    private static void validateIndexAssignments(
            TablePath tablePath,
            TableDescriptor tableToCreate,
            Map<String, TableAssignment> indexAssignmentsByName) {
        Schema schema = tableToCreate.getSchema();
        checkArgument(
                !schema.getIndexes().isEmpty(),
                "Table %s must declare at least one index.",
                tablePath);
        checkArgument(
                indexAssignmentsByName.size() == schema.getIndexes().size(),
                "Index assignments must match the declared indexes.");
        for (Schema.Index index : schema.getIndexes()) {
            String name = index.getIndexName();
            validateBucketAssignment(
                    indexAssignmentsByName.get(name),
                    IndexRegistration.resolveBucketCount(tableToCreate, index),
                    "index " + name);
        }
    }

    private static void validateBucketAssignment(
            @Nullable TableAssignment assignment, int expectedBucketCount, String target) {
        checkArgument(
                assignment != null
                        && assignment.getBuckets().size() == expectedBucketCount
                        && assignment.getBuckets().stream()
                                .allMatch(bucket -> bucket >= 0 && bucket < expectedBucketCount),
                "Invalid bucket assignment for %s.",
                target);
    }

    /** Drops the named indexes together. The ignore flag applies only to the table. */
    public void dropIndexes(
            TablePath tablePath,
            List<String> indexNames,
            boolean ignoreIfNotExists,
            int coordinatorZkVersion) {
        if (indexNames == null || indexNames.isEmpty()) {
            throw new InvalidAlterTableException("At least one index name is required.");
        }
        Set<String> names = new HashSet<>();
        for (String name : indexNames) {
            if (name == null || name.trim().isEmpty()) {
                throw new InvalidAlterTableException("Index name must not be blank.");
            }
            if (!names.add(name)) {
                throw new InvalidAlterTableException("Duplicate index name: " + name);
            }
        }
        inLock(
                partitionRegistrationLock,
                () -> dropIndexesLocked(tablePath, names, ignoreIfNotExists, coordinatorZkVersion));
    }

    private void dropIndexesLocked(
            TablePath tablePath,
            Set<String> indexNames,
            boolean ignoreIfNotExists,
            int coordinatorZkVersion) {
        int attempt = 0;
        while (true) {
            try {
                ZooKeeperClient.VersionedData<TableRegistration> table =
                        getTableRegistrationWithVersion(tablePath);
                SchemaInfo current = getLatestSchema(tablePath);
                Set<String> existing = new HashSet<>();
                current.getSchema()
                        .getIndexes()
                        .forEach(index -> existing.add(index.getIndexName()));
                for (String name : indexNames) {
                    if (!existing.contains(name)) {
                        throw new InvalidAlterTableException(
                                "Index '" + name + "' does not exist on table " + tablePath + ".");
                    }
                }
                Map<String, Integer> versions = new HashMap<>();
                for (String name : indexNames) {
                    ZooKeeperClient.VersionedData<IndexRegistration> index =
                            ZkIndexOperations.getIndexRegistrationWithVersion(
                                            zookeeperClient, tablePath, name)
                                    .orElseThrow(
                                            () ->
                                                    new KeeperException.NoNodeException(
                                                            "Index " + name + " on " + tablePath));
                    // Another coordinator may have recreated the table between reads.
                    if (index.data().getMainTableId() != table.data().tableId) {
                        throw new KeeperException.BadVersionException(
                                "Index " + name + " on " + tablePath);
                    }
                    versions.put(name, index.zkVersion());
                }
                ZkIndexOperations.dropIndexes(
                        zookeeperClient,
                        tablePath,
                        table.zkVersion(),
                        current.getSchemaId() + 1,
                        current.getSchema().withoutIndexes(indexNames),
                        versions,
                        coordinatorZkVersion);
                return;
            } catch (TableNotExistException missing) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw missing;
            } catch (KeeperException.NoNodeException | SchemaNotExistException missing) {
                if (!isTablePresent(tablePath)) {
                    if (ignoreIfNotExists) {
                        return;
                    }
                    throw new TableNotExistException(
                            "Table " + tablePath + " does not exist.", missing);
                }
                retryAlterOrThrow(tablePath, ++attempt, missing);
            } catch (KeeperException.BadVersionException
                    | KeeperException.NodeExistsException conflict) {
                retryAlterOrThrow(tablePath, ++attempt, conflict);
            } catch (RuntimeException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new FlussRuntimeException(
                        "Failed to drop indexes on table " + tablePath, failure);
            }
        }
    }

    public void alterTableSchema(
            TablePath tablePath,
            List<TableChange> schemaChanges,
            boolean ignoreIfNotExists,
            FlussPrincipal flussPrincipal)
            throws TableNotExistException, TableNotPartitionedException {
        int attempt = 0;
        Long lakeSyncedTableId = null;
        try {
            while (true) {
                TableInfo table = getTable(tablePath);
                TableDescriptor tableDescriptor = table.toTableDescriptor();

                // validate the table column changes
                if (!schemaChanges.isEmpty()) {
                    Schema newSchema =
                            SchemaUpdate.applySchemaChanges(table.getSchema(), schemaChanges);
                    validateAlterTableSchema(table, newSchema);
                    LakeCatalog.Context lakeCatalogContext =
                            new CoordinatorService.DefaultLakeCatalogContext(
                                    false,
                                    table.getLakeTablePath(),
                                    flussPrincipal,
                                    tableDescriptor,
                                    TableDescriptor.builder(tableDescriptor)
                                            .schema(newSchema)
                                            .build());
                    // Lake First: sync to Lake before updating Fluss schema
                    if (!Objects.equals(lakeSyncedTableId, table.getTableId())) {
                        syncSchemaChangesToLake(
                                tablePath, table, schemaChanges, lakeCatalogContext);
                        lakeSyncedTableId = table.getTableId();
                    }

                    // Update Fluss schema (ZK) after Lake sync succeeds
                    if (!newSchema.equals(table.getSchema())) {
                        try {
                            zookeeperClient.registerSchema(
                                    tablePath, newSchema, table.getSchemaId() + 1);
                        } catch (KeeperException.NodeExistsException conflict) {
                            retryAlterOrThrow(tablePath, ++attempt, conflict);
                            continue;
                        }
                    } else {
                        LOG.info(
                                "Skipping schema evolution for table {} because the column(s) to add {} already exist.",
                                tablePath,
                                schemaChanges);
                    }
                }
                return;
            }
        } catch (Exception e) {
            if (e instanceof TableNotExistException) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw (TableNotExistException) e;
            } else if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            } else {
                throw new FlussRuntimeException("Failed to alter table schema: " + tablePath, e);
            }
        }
    }

    private void syncSchemaChangesToLake(
            TablePath tablePath,
            TableInfo tableInfo,
            List<TableChange> schemaChanges,
            LakeCatalog.Context lakeCatalogContext) {
        if (!isDataLakeEnabled(tableInfo.toTableDescriptor())) {
            return;
        }

        LakeCatalog lakeCatalog =
                lakeCatalogDynamicLoader.getLakeCatalogContainer().getLakeCatalog();
        if (lakeCatalog == null) {
            throw new InvalidAlterTableException(
                    "Cannot alter schema for datalake enabled table "
                            + tablePath
                            + ", because the Fluss cluster doesn't enable datalake tables.");
        }

        try {
            lakeCatalog.alterTable(tableInfo.getLakeTablePath(), schemaChanges, lakeCatalogContext);
        } catch (TableNotExistException e) {
            throw new FlussRuntimeException(
                    "Lake table doesn't exist for lake-enabled table "
                            + tablePath
                            + ", which shouldn't happen. Please check if the lake table was deleted manually.",
                    e);
        }
    }

    private void propagateBucketCountToLake(
            TablePath tablePath,
            TableInfo tableInfo,
            int newBucketCount,
            FlussPrincipal flussPrincipal) {
        if (!tableInfo.getTableConfig().isDataLakeEnabled()) {
            return;
        }
        // Paimon only tracks a bucket count for Fixed Bucket tables (bucket-key non-empty).
        if (tableInfo.getBucketKeys().isEmpty()) {
            return;
        }
        LakeCatalog lakeCatalog =
                lakeCatalogDynamicLoader.getLakeCatalogContainer().getLakeCatalog();
        if (lakeCatalog == null) {
            throw new FlussRuntimeException(
                    "Cannot propagate ALTER bucket.num to the lake side for table "
                            + tablePath
                            + " because the Fluss cluster does not have a lake catalog configured.");
        }
        TableDescriptor currentDescriptor = tableInfo.toTableDescriptor();
        List<TableChange> bucketCountChange =
                Collections.singletonList(TableChange.modifyBucketCount(newBucketCount));
        LakeCatalog.Context lakeCatalogContext =
                new CoordinatorService.DefaultLakeCatalogContext(
                        false,
                        tableInfo.getLakeTablePath(),
                        flussPrincipal,
                        currentDescriptor,
                        currentDescriptor);
        // Lake First: this runs BEFORE the Fluss ZK commit, so a lake failure aborts the ALTER
        // with the Fluss side unchanged.
        try {
            lakeCatalog.alterTable(
                    tableInfo.getLakeTablePath(), bucketCountChange, lakeCatalogContext);
        } catch (TableNotExistException e) {
            throw new FlussRuntimeException(
                    "Lake table doesn't exist for lake-enabled table "
                            + tablePath
                            + ", which shouldn't happen. Please check if the lake table was deleted manually.",
                    e);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "ALTER bucket.num for table %s was aborted: propagating the new "
                                    + "bucket count (%d) to the lake schema failed. The Fluss "
                                    + "side was NOT changed. Re-run the same ALTER once the "
                                    + "lake is reachable.",
                            tablePath, newBucketCount),
                    e);
        }
    }

    /**
     * Validates an ALTER bucket.num request: only partitioned tables are supported, and only when
     * neither the historical partition nor the aggregation merge engine is in use. The new value
     * must fall within [1, maxBucketNum]. Runs before the lake-side propagation so an invalid ALTER
     * never mutates lake metadata.
     */
    private void validateBucketNumRescale(
            TablePath tablePath, TableInfo tableInfo, int newBucketNum) {
        // Non-partitioned tables require creating new bucket assignments and initializing
        // LogTablets on TabletServers, which is not yet implemented.
        if (tableInfo.getPartitionKeys().isEmpty()) {
            throw new InvalidAlterTableException(
                    String.format(
                            "Cannot alter 'bucket.num' on non-partitioned table %s. "
                                    + "Non-partitioned table rescale is not yet supported.",
                            tablePath));
        }
        // A rescaled table routes late writes of retired partitions through the historical
        // partition, whose own fixed layout can diverge from post-rescale partitions; supporting
        // the combination is left to future work.
        if (tableInfo.getTableConfig().isHistoricalPartitionEnabled()) {
            throw new InvalidAlterTableException(
                    String.format(
                            "Cannot alter 'bucket.num' on table %s with historical partition "
                                    + "enabled. Altering 'bucket.num' on such tables is not "
                                    + "supported yet.",
                            tablePath));
        }
        // The aggregation merge engine restores from checkpoints via undo recovery, which
        // relies on the Flink sink's bucket shuffle keeping "one bucket, one writer". A
        // rescaled table shards records with a stale table-level count and breaks sink
        // recovery; supporting the combination is left to future work.
        if (tableInfo.getTableConfig().getMergeEngineType().orElse(null)
                == MergeEngineType.AGGREGATION) {
            throw new InvalidAlterTableException(
                    String.format(
                            "Cannot alter 'bucket.num' on table %s with merge engine "
                                    + "'aggregation'. Altering 'bucket.num' on such tables is "
                                    + "not supported yet.",
                            tablePath));
        }
        if (newBucketNum < 1) {
            throw new InvalidAlterTableException(
                    String.format(
                            "Cannot alter 'bucket.num' to %d on table %s. "
                                    + "The bucket count must be at least 1.",
                            newBucketNum, tablePath));
        }
        if (newBucketNum > maxBucketNum) {
            throw new TooManyBucketsException(
                    String.format(
                            "Cannot alter 'bucket.num' to %d on table %s, "
                                    + "exceeding the maximum of %d buckets per partition.",
                            newBucketNum, tablePath, maxBucketNum));
        }
    }

    /** Alters table properties and invokes the callbacks around the metadata update. */
    public void alterTableProperties(
            TablePath tablePath,
            List<TableChange> tableChanges,
            TablePropertyChanges tablePropertyChanges,
            boolean ignoreIfNotExists,
            FlussPrincipal flussPrincipal,
            BiConsumer<TableInfo, TableDescriptor> beforeUpdate,
            BiConsumer<TableInfo, TableDescriptor> afterUpdate,
            int coordinatorZkVersion) {
        int attempt = 0;
        while (true) {
            try {
                doAlterTablePropertiesOnce(
                        tablePath,
                        tableChanges,
                        tablePropertyChanges,
                        flussPrincipal,
                        beforeUpdate,
                        afterUpdate,
                        coordinatorZkVersion);
                return;
            } catch (TableNotExistException e) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw e;
            } catch (KeeperException.NoNodeException e) {
                if (!isTablePresent(tablePath)) {
                    if (ignoreIfNotExists) {
                        return;
                    }
                    throw new TableNotExistException("Table " + tablePath + " does not exist.", e);
                }
                retryAlterOrThrow(tablePath, ++attempt, e);
            } catch (KeeperException.BadVersionException e) {
                retryAlterOrThrow(tablePath, ++attempt, e);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new FlussRuntimeException(
                        "Failed to alter table properties: " + tablePath, e);
            }
        }
    }

    /** Alters the default bucket count for newly created partitions. */
    public void alterBucketCount(
            TablePath tablePath,
            int newBucketCount,
            boolean ignoreIfNotExists,
            FlussPrincipal flussPrincipal,
            int coordinatorZkVersion) {
        int attempt = 0;
        while (true) {
            try {
                ZooKeeperClient.VersionedData<TableRegistration> versionedTableReg =
                        getTableRegistrationWithVersion(tablePath);
                TableRegistration tableReg = versionedTableReg.data();
                Map<String, String> defaultTableLakeOptions =
                        lakeCatalogDynamicLoader
                                .getLakeCatalogContainer()
                                .getDefaultTableLakeOptions();
                Map<String, String> tableLakeOptions =
                        defaultTableLakeOptions == null
                                ? null
                                : new HashMap<>(defaultTableLakeOptions);
                removeSensitiveTableOptions(tableLakeOptions);
                TableInfo tableInfo =
                        tableReg.toTableInfo(
                                tablePath, getLatestSchema(tablePath), tableLakeOptions);
                validateBucketNumRescale(tablePath, tableInfo, newBucketCount);
                if (newBucketCount == tableInfo.getNumBuckets()) {
                    return;
                }

                // Lake First: a lake failure aborts the ALTER with Fluss unchanged. The
                // propagation is idempotent, so it re-runs after each metadata conflict.
                propagateBucketCountToLake(tablePath, tableInfo, newBucketCount, flussPrincipal);

                // TODO: bucket-layout ALTERs should be rejected during a rolling server upgrade.
                Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills =
                        computePartitionBucketCountBackfill(
                                tablePath,
                                tableInfo.getNumBuckets(),
                                tableInfo.getBucketCountEpoch());
                zookeeperClient.updateTableWithPartitionBucketCountBackfill(
                        tablePath,
                        tableReg.newBucketCount(newBucketCount),
                        versionedTableReg.zkVersion(),
                        backfills,
                        coordinatorZkVersion);
                return;
            } catch (TableNotExistException e) {
                if (ignoreIfNotExists) {
                    return;
                }
                throw e;
            } catch (KeeperException.NoNodeException e) {
                if (!isTablePresent(tablePath)) {
                    if (ignoreIfNotExists) {
                        return;
                    }
                    throw new TableNotExistException("Table " + tablePath + " does not exist.", e);
                }
                retryAlterOrThrow(tablePath, ++attempt, e);
            } catch (KeeperException.BadVersionException e) {
                retryAlterOrThrow(tablePath, ++attempt, e);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new FlussRuntimeException(
                        "Failed to alter bucket count for table: " + tablePath, e);
            }
        }
    }

    private void retryAlterOrThrow(TablePath tablePath, int attempt, Exception cause) {
        if (attempt >= MAX_ALTER_TABLE_RETRIES) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to alter table %s after %d retries "
                                    + "due to concurrent metadata changes; please retry.",
                            tablePath, attempt),
                    cause);
        }
        LOG.info(
                "Retrying ALTER on table {} due to a concurrent metadata change (attempt {}).",
                tablePath,
                attempt);
    }

    /** Returns whether the table registration node still exists in ZooKeeper. */
    private boolean isTablePresent(TablePath tablePath) {
        try {
            return zookeeperClient.tableExist(tablePath);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * One attempt of the property ALTER read-modify-write. The ZK write is CAS-guarded by the table
     * version read here plus the coordinator epoch version. Since {@link #preAlterTableProperties}
     * may apply external lake side effects, a version conflict is surfaced instead of being retried
     * automatically.
     */
    private void doAlterTablePropertiesOnce(
            TablePath tablePath,
            List<TableChange> tableChanges,
            TablePropertyChanges tablePropertyChanges,
            FlussPrincipal flussPrincipal,
            BiConsumer<TableInfo, TableDescriptor> beforeUpdate,
            BiConsumer<TableInfo, TableDescriptor> afterUpdate,
            int coordinatorZkVersion)
            throws Exception {
        // it throws TableNotExistException if the table or database not exists
        ZooKeeperClient.VersionedData<TableRegistration> versionedTableReg =
                getTableRegistrationWithVersion(tablePath);
        TableRegistration tableReg = versionedTableReg.data();
        int tableZkVersion = versionedTableReg.zkVersion();
        SchemaInfo schemaInfo = getLatestSchema(tablePath);
        // we can't use MetadataManager#getTable here, because it will add the default
        // lake options to the table properties, which may cause the validation failure
        TableInfo tableInfo = tableReg.toTableInfo(tablePath, schemaInfo);

        // validate the changes
        for (String key : tablePropertyChanges.customPropertiesToSet.keySet()) {
            if (isLegacySequenceGroupOption(key)) {
                throw new InvalidAlterTableException(
                        "Unsupported legacy sequence group option '"
                                + key
                                + "'. Sequence groups must be declared at table creation using 'sequence-group.<name>.*' options.");
            }
        }
        for (String key : tablePropertyChanges.customKeysToChange()) {
            if (isSequenceGroupOption(key)) {
                throw new InvalidAlterTableException(
                        "The option '" + key + "' is not supported to alter yet.");
            }
        }
        validateAlterTableProperties(tableInfo, tablePropertyChanges.tableKeysToChange());

        TableDescriptor tableDescriptor = tableInfo.toTableDescriptor();
        TableDescriptor newDescriptor =
                getUpdatedTableDescriptor(tableDescriptor, tablePropertyChanges);

        if (newDescriptor != null) {
            // is to enable datalake for the table
            if (isDataLakeEnabled(newDescriptor) && !isDataLakeEnabled(tableDescriptor)) {
                // The table was created before cluster-level datalake was enabled.
                // Backfill `table.datalake.format` before enabling datalake on the table
                // so the updated table metadata stays consistent with the cluster setting.
                if (!tableInfo.getTableConfig().getDataLakeFormat().isPresent()) {
                    DataLakeFormat dataLakeFormat =
                            lakeCatalogDynamicLoader.getLakeCatalogContainer().getDataLakeFormat();
                    if (dataLakeFormat == null) {
                        throw new InvalidAlterTableException(
                                "Cannot alter table "
                                        + tablePath
                                        + " in data lake, because the Fluss cluster doesn't enable datalake tables.");
                    }
                    newDescriptor = newDescriptor.withDataLakeFormat(dataLakeFormat);
                }
            }

            // Enabling the historical partition on a rescaled table is unsupported: the
            // historical partition would be created with the new table-level count while retired
            // lake data still uses the pre-rescale layout. bucketCountEpoch never decreases, so
            // this also rejects a table that was rescaled while the feature was temporarily
            // disabled. Checked before validateTableDescriptor so the rescale rejection is not
            // masked by unrelated option-dependency errors.
            if (!tableInfo.getTableConfig().isHistoricalPartitionEnabled()
                    && Configuration.fromMap(newDescriptor.getProperties())
                            .get(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED)
                    && tableInfo.getBucketCountEpoch() > 0) {
                throw new InvalidAlterTableException(
                        String.format(
                                "Cannot enable historical partition on table %s after "
                                        + "'bucket.num' has been altered. Enabling it on a "
                                        + "rescaled table is not supported yet.",
                                tablePath));
            }

            // reuse the same validate logic with the createTable() method
            validateTableDescriptor(tablePath, newDescriptor);

            beforeUpdate.accept(tableInfo, newDescriptor);

            // pre alter table properties, e.g. create lake table in lake storage if it's to
            // enable datalake for the table. NOTE: this may have external (lake catalog) side
            // effects and is therefore NOT safe to auto-retry.
            preAlterTableProperties(
                    tablePath, tableInfo, newDescriptor, tableChanges, flussPrincipal);

            TableRegistration updatedTableRegistration =
                    tableReg.newProperties(
                            newDescriptor.getProperties(), newDescriptor.getCustomProperties());
            try {
                zookeeperClient.updateTableWithPartitionBucketCountBackfill(
                        tablePath,
                        updatedTableRegistration,
                        tableZkVersion,
                        Collections.emptyMap(),
                        coordinatorZkVersion);
            } catch (KeeperException.BadVersionException e) {
                throw new FlussRuntimeException(
                        String.format(
                                "Concurrent metadata change while altering table %s; the change was "
                                        + "not committed, please retry the ALTER.",
                                tablePath),
                        e);
            }
            afterUpdate.accept(tableInfo, newDescriptor);
        } else {
            LOG.info("No properties changed when alter table {}, skip update table.", tablePath);
        }
    }

    /**
     * Computes the bucket-count backfill for existing legacy partitions that do not persist their
     * own count. Before the first bucket rescale, every partition has the same layout as the table,
     * so the pre-ALTER table count is authoritative and no per-partition assignment lookup is
     * needed. Nothing is written here: the caller commits the returned registrations together with
     * the table-level bucket.num update in a single ZK transaction, CAS-guarded by the versions
     * captured here.
     *
     * <p>Idempotent: partitions that already have a persisted bucket count are skipped. A missing
     * count after the epoch has advanced indicates inconsistent metadata and cannot be inferred
     * from the current table-level count.
     */
    private Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>>
            computePartitionBucketCountBackfill(
                    TablePath tablePath, int oldBucketCount, long bucketCountEpoch) {
        try {
            Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills =
                    new HashMap<>();
            Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> registrations =
                    zookeeperClient.getPartitionRegistrationsWithVersion(tablePath);
            for (Map.Entry<String, ZooKeeperClient.VersionedData<PartitionRegistration>> entry :
                    registrations.entrySet()) {
                String partitionName = entry.getKey();
                ZooKeeperClient.VersionedData<PartitionRegistration> versionedRegistration =
                        entry.getValue();
                PartitionRegistration reg = versionedRegistration.data();
                if (reg.getBucketCount() != null) {
                    // Already has bucket count persisted, skip. Idempotent so retries are safe.
                    continue;
                }
                if (bucketCountEpoch > 0) {
                    throw new InvalidAlterTableException(
                            String.format(
                                    "Cannot alter 'bucket.num' on table %s: partition '%s' has no "
                                            + "persisted bucket count after bucket count epoch %d.",
                                    tablePath, partitionName, bucketCountEpoch));
                }
                PartitionRegistration updatedReg =
                        new PartitionRegistration(
                                reg.getTableId(),
                                reg.getPartitionId(),
                                reg.getRemoteDataDir(),
                                oldBucketCount);
                backfills.put(
                        partitionName,
                        new ZooKeeperClient.VersionedData<>(
                                updatedReg, versionedRegistration.zkVersion()));
            }
            return backfills;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to compute partition bucket count backfill for table: " + tablePath, e);
        }
    }

    private void preAlterTableProperties(
            TablePath tablePath,
            TableInfo tableInfo,
            TableDescriptor newDescriptor,
            List<TableChange> tableChanges,
            FlussPrincipal flussPrincipal) {
        TableDescriptor tableDescriptor = tableInfo.toTableDescriptor();
        TablePath currentLakeTablePath =
                LakeTableUtil.resolveLakeTablePath(
                        tablePath, Configuration.fromMap(tableDescriptor.getProperties()));
        LakeCatalog lakeCatalog =
                lakeCatalogDynamicLoader.getLakeCatalogContainer().getLakeCatalog();
        boolean enablingDataLake =
                isDataLakeEnabled(newDescriptor) && !isDataLakeEnabled(tableDescriptor);
        boolean changingLakeDestination =
                tableChanges.stream().anyMatch(LakeTableUtil::isLakeTablePathChange);
        Long currentLakeSnapshotId =
                enablingDataLake || changingLakeDestination
                        ? getCurrentLakeSnapshotId(tableInfo)
                        : null;
        LakeCatalog.Context lakeCatalogContext =
                new CoordinatorService.DefaultLakeCatalogContext(
                        false,
                        currentLakeTablePath,
                        currentLakeSnapshotId,
                        flussPrincipal,
                        tableDescriptor,
                        newDescriptor);
        TablePath lakeTablePath = currentLakeTablePath;
        List<TableChange> lakeTableChanges = tableChanges;

        if (isDataLakeEnabled(newDescriptor)) {
            if (lakeCatalog == null) {
                throw new InvalidAlterTableException(
                        "Cannot alter table "
                                + tablePath
                                + " in data lake, because the Fluss cluster doesn't enable datalake tables.");
            }

            // to enable lake table
            if (enablingDataLake) {
                // before create table in fluss, we may create in lake
                lakeTablePath =
                        LakeTableUtil.resolveLakeTablePath(
                                tablePath, Configuration.fromMap(newDescriptor.getProperties()));
                try {
                    lakeCatalog.createTable(lakeTablePath, newDescriptor, lakeCatalogContext);
                } catch (TableAlreadyExistException e) {
                    throw new LakeTableAlreadyExistException(e.getMessage(), e);
                }

                // The target path is already applied by createTable. Do not replay its mapping
                // options through alterTable, where they are intentionally immutable.
                lakeTableChanges = new ArrayList<>(tableChanges);
                lakeTableChanges.removeIf(LakeTableUtil::isLakeTablePathChange);
            }
        }

        // We should always alter lake table even though datalake is disabled.
        // Otherwise, if user alter the fluss table when datalake is disabled, then enable datalake
        // again, the lake table will mismatch.
        // Resetting table.datalake.enabled removes the key entirely. Enabling lake storage or
        // changing its destination must still invoke the lake catalog to validate the binding.
        if (lakeCatalog != null
                && (enablingDataLake
                        || changingLakeDestination
                        || tableDescriptor
                                .getProperties()
                                .containsKey(ConfigOptions.TABLE_DATALAKE_ENABLED.key()))) {
            try {
                lakeCatalog.alterTable(lakeTablePath, lakeTableChanges, lakeCatalogContext);
            } catch (TableNotExistException e) {
                // only throw TableNotExistException if datalake is enabled
                if (isDataLakeEnabled(newDescriptor)) {
                    throw new FlussRuntimeException(
                            "Lake table doesn't exist for lake-enabled table "
                                    + tablePath
                                    + ", which shouldn't be happened. Please check if the lake table was deleted manually.",
                            e);
                }
            }
        }
    }

    @Nullable
    private Long getCurrentLakeSnapshotId(TableInfo tableInfo) {
        try {
            return zookeeperClient
                    .getLakeTableSnapshot(tableInfo.getTableId(), null)
                    .map(LakeTableSnapshot::getSnapshotId)
                    .orElse(null);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to read the registered lake snapshot for table "
                            + tableInfo.getTablePath(),
                    e);
        }
    }

    /**
     * Get a new TableDescriptor with updated properties.
     *
     * @param tableDescriptor the current table descriptor.
     * @param tablePropertyChanges the changes for the table properties
     * @return the updated TableDescriptor, or null if no properties updated.
     */
    private @Nullable TableDescriptor getUpdatedTableDescriptor(
            TableDescriptor tableDescriptor, TablePropertyChanges tablePropertyChanges) {
        Map<String, String> newProperties = new HashMap<>(tableDescriptor.getProperties());
        Map<String, String> newCustomProperties =
                new HashMap<>(tableDescriptor.getCustomProperties());

        // set properties
        newProperties.putAll(tablePropertyChanges.tablePropertiesToSet);
        newCustomProperties.putAll(tablePropertyChanges.customPropertiesToSet);

        // reset properties
        for (String key : tablePropertyChanges.tablePropertiesToReset) {
            newProperties.remove(key);
        }

        for (String key : tablePropertyChanges.customPropertiesToReset) {
            newCustomProperties.remove(key);
        }

        // no properties change happen
        if (newProperties.equals(tableDescriptor.getProperties())
                && newCustomProperties.equals(tableDescriptor.getCustomProperties())) {
            return null;
        } else {
            return tableDescriptor.withProperties(newProperties, newCustomProperties);
        }
    }

    private boolean isDataLakeEnabled(TableDescriptor tableDescriptor) {
        String dataLakeEnabledValue =
                tableDescriptor.getProperties().get(ConfigOptions.TABLE_DATALAKE_ENABLED.key());
        return Boolean.parseBoolean(dataLakeEnabledValue);
    }

    public void removeSensitiveTableOptions(Map<String, String> tableLakeOptions) {
        if (tableLakeOptions == null || tableLakeOptions.isEmpty()) {
            return;
        }

        Iterator<Map.Entry<String, String>> iterator = tableLakeOptions.entrySet().iterator();
        while (iterator.hasNext()) {
            String key = iterator.next().getKey().toLowerCase();
            if (SENSITIVE_TABLE_OPTIONS.stream().anyMatch(key::contains)) {
                iterator.remove();
            }
        }
    }

    public TableInfo getTable(TablePath tablePath) throws TableNotExistException {
        Optional<TableRegistration> optionalTable;
        try {
            optionalTable = zookeeperClient.getTable(tablePath);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format("Failed to get table '%s'.", tablePath), e);
        }
        if (!optionalTable.isPresent()) {
            throw new TableNotExistException("Table '" + tablePath + "' does not exist.");
        }
        TableRegistration tableReg = optionalTable.get();
        SchemaInfo schemaInfo = getLatestSchema(tablePath);
        Map<String, String> defaultTableLakeOptions =
                lakeCatalogDynamicLoader.getLakeCatalogContainer().getDefaultTableLakeOptions();
        // Create a copy to avoid ConcurrentModificationException when multiple threads
        // call getTable() concurrently, as defaultTableLakeOptions is a shared instance
        Map<String, String> tableLakeOptions =
                defaultTableLakeOptions != null ? new HashMap<>(defaultTableLakeOptions) : null;
        removeSensitiveTableOptions(tableLakeOptions);
        return tableReg.toTableInfo(tablePath, schemaInfo, tableLakeOptions);
    }

    /** Resolves the main table or one of its physical indexes by its ID. */
    public TableInfo resolvePhysicalTableInfo(TablePath tablePath, long physicalTableId) {
        TableInfo mainTable = getTable(tablePath);
        return resolvePhysicalTableInfo(zookeeperClient, mainTable, physicalTableId);
    }

    /** Resolves a physical table using an already loaded main-table registration. */
    public static TableInfo resolvePhysicalTableInfo(
            ZooKeeperClient client, TableInfo mainTable, long physicalTableId) {
        TablePath tablePath = mainTable.getTablePath();
        if (mainTable.getTableId() == physicalTableId) {
            return mainTable;
        }
        Schema schema = mainTable.getSchema();
        Map<String, IndexRegistration> registrations =
                uncheck(
                        () -> client.getIndexRegistrations(tablePath, schema),
                        "Failed to read indexes for " + tablePath);
        for (Map.Entry<String, IndexRegistration> entry : registrations.entrySet()) {
            if (entry.getValue().getIndexTableId() == physicalTableId) {
                Optional<IndexTableInfo> index =
                        entry.getValue().toIndexTableInfo(mainTable, entry.getKey());
                if (index.isPresent()) {
                    return index.get();
                }
            }
        }
        for (Schema.Index index : schema.getIndexes()) {
            if (!registrations.containsKey(index.getIndexName())) {
                throw new IllegalStateException(
                        "Missing index registration for "
                                + tablePath
                                + ": "
                                + index.getIndexName());
            }
        }
        throw new TableNotExistException(
                "Physical table " + physicalTableId + " does not exist for " + tablePath + ".");
    }

    public Map<TablePath, TableInfo> getTables(Collection<TablePath> tablePaths)
            throws TableNotExistException {
        Map<TablePath, TableInfo> result = new HashMap<>();
        try {
            Map<TablePath, TableRegistration> tablePath2TableRegistrations =
                    zookeeperClient.getTables(tablePaths);
            // currently, we don't support schema evolution, so all schemas are version 1
            Map<TablePath, SchemaInfo> tablePath2SchemaInfos =
                    zookeeperClient.getLatestSchemas(tablePaths);
            for (TablePath tablePath : tablePaths) {
                if (!tablePath2TableRegistrations.containsKey(tablePath)) {
                    throw new TableNotExistException("Table '" + tablePath + "' does not exist.");
                }
                if (!tablePath2SchemaInfos.containsKey(tablePath)) {
                    throw new SchemaNotExistException(
                            "Schema for '" + tablePath + "' does not exist.");
                }
                TableRegistration tableReg = tablePath2TableRegistrations.get(tablePath);
                SchemaInfo schemaInfo = tablePath2SchemaInfos.get(tablePath);

                result.put(
                        tablePath,
                        tableReg.toTableInfo(
                                tablePath,
                                schemaInfo,
                                lakeCatalogDynamicLoader
                                        .getLakeCatalogContainer()
                                        .getDefaultTableLakeOptions()));
            }
        } catch (TableNotExistException e) {
            throw e;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format("Failed to get tables '%s'.", tablePaths), e);
        }
        return result;
    }

    public TableRegistration getTableRegistration(TablePath tablePath) {
        Optional<TableRegistration> optionalTable;
        try {
            optionalTable = zookeeperClient.getTable(tablePath);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        if (!optionalTable.isPresent()) {
            throw new TableNotExistException("Table '" + tablePath + "' does not exist.");
        }
        return optionalTable.get();
    }

    /**
     * Returns the ZK registrations of the given partitions of a table, read in one batch.
     * Partitions that are not registered are absent from the result.
     */
    public Map<String, PartitionRegistration> getPartitionRegistrations(
            TablePath tablePath, Collection<String> partitionNames) {
        try {
            return zookeeperClient.getPartitionRegistrations(tablePath, partitionNames);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to get partitions %s of table '%s'.",
                            partitionNames, tablePath),
                    e);
        }
    }

    /**
     * Reads the table registration together with the ZK version of its znode, for a subsequent
     * compare-and-set write. Throws {@link TableNotExistException} when the table does not exist.
     */
    private ZooKeeperClient.VersionedData<TableRegistration> getTableRegistrationWithVersion(
            TablePath tablePath) {
        Optional<ZooKeeperClient.VersionedData<TableRegistration>> optionalTable;
        try {
            optionalTable = zookeeperClient.getTableWithVersion(tablePath);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        if (!optionalTable.isPresent()) {
            throw new TableNotExistException("Table '" + tablePath + "' does not exist.");
        }
        return optionalTable.get();
    }

    public SchemaInfo getLatestSchema(TablePath tablePath) throws SchemaNotExistException {
        final int currentSchemaId;
        try {
            currentSchemaId = zookeeperClient.getCurrentSchemaId(tablePath);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to get latest schema id of table " + tablePath, e);
        }
        return getSchemaById(tablePath, currentSchemaId);
    }

    public SchemaInfo getSchemaById(TablePath tablePath, int schemaId)
            throws SchemaNotExistException {
        Optional<SchemaInfo> optionalSchema;
        try {
            optionalSchema = zookeeperClient.getSchemaById(tablePath, schemaId);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format("Fail to get schema of %s for table %s", schemaId, tablePath), e);
        }
        if (optionalSchema.isPresent()) {
            return optionalSchema.get();
        } else {
            throw new SchemaNotExistException(
                    "Schema for table "
                            + tablePath
                            + " with schema id "
                            + schemaId
                            + " does not exist.");
        }
    }

    public boolean tableExists(TablePath tablePath) {
        // check the path of the table exists
        return uncheck(
                () -> zookeeperClient.tableExist(tablePath),
                String.format("Fail to check the table %s exist or not.", tablePath));
    }

    public long initWriterId() {
        return uncheck(
                zookeeperClient::getWriterIdAndIncrement, "Fail to get writer id from zookeeper");
    }

    public Set<String> getPartitions(TablePath tablePath) {
        return uncheck(
                () -> zookeeperClient.getPartitions(tablePath),
                "Fail to get partitions from zookeeper for table " + tablePath);
    }

    boolean partitionExists(TableInfo table, ResolvedPartitionSpec partition) {
        return getOptionalPartitionRegistration(table.getTablePath(), partition.getPartitionName())
                .filter(registration -> registration.getTableId() == table.getTableId())
                .isPresent();
    }

    static PartitionAlreadyExistsException partitionAlreadyExists(
            TablePath tablePath, ResolvedPartitionSpec partition) {
        return new PartitionAlreadyExistsException(
                String.format(
                        "Partition '%s' already exists for table %s",
                        partition.getPartitionQualifiedName(), tablePath));
    }

    /**
     * Creates a partition. The {@code bucketCount} is the table-level count the partition is
     * created under; it becomes the partition's own persisted bucket count from here on.
     */
    public void createPartition(
            TablePath tablePath,
            long tableId,
            String remoteDataDir,
            PartitionAssignment partitionAssignment,
            ResolvedPartitionSpec partition,
            boolean ignoreIfExists,
            int bucketCount) {
        inLock(
                partitionRegistrationLock,
                () ->
                        createPartitionLocked(
                                tablePath,
                                tableId,
                                remoteDataDir,
                                partitionAssignment,
                                partition,
                                ignoreIfExists,
                                bucketCount));
    }

    private void createPartitionLocked(
            TablePath tablePath,
            long tableId,
            String remoteDataDir,
            PartitionAssignment partitionAssignment,
            ResolvedPartitionSpec partition,
            boolean ignoreIfExists,
            int bucketCount) {
        // A delayed task must not register partitions under a replacement table, even if
        // ignoreIfExists is true and the new table already has a partition with this name.
        checkTableGeneration(tablePath, tableId, getTableRegistration(tablePath).tableId);

        String partitionName = partition.getPartitionName();
        Optional<PartitionRegistration> optionalPartitionRegistration =
                getOptionalPartitionRegistration(tablePath, partitionName);
        if (optionalPartitionRegistration.isPresent()) {
            if (ignoreIfExists) {
                return;
            }
            throw partitionAlreadyExists(tablePath, partition);
        }

        try {
            int partitionNumber = zookeeperClient.getPartitionNumber(tablePath);
            if (partitionNumber + 1 > maxPartitionNum) {
                throw new TooManyPartitionsException(
                        String.format(
                                "Exceed the maximum number of partitions for table %s, only allow %s partitions.",
                                tablePath, maxPartitionNum));
            }
        } catch (TooManyPartitionsException e) {
            throw e;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Get the number of partition from zookeeper failed for table %s",
                            tablePath),
                    e);
        }

        int assignmentBucketCount = partitionAssignment.getBucketAssignments().size();
        if (assignmentBucketCount > maxBucketNum) {
            throw new TooManyBucketsException(
                    String.format(
                            "Partition '%s' has %d buckets for table %s, exceeding the maximum of %d buckets per partition.",
                            partition.getPartitionName(),
                            assignmentBucketCount,
                            tablePath,
                            maxBucketNum));
        }

        try {
            long partitionId = zookeeperClient.getPartitionIdAndIncrement();
            // register partition assignments and partition metadata to zk in transaction
            zookeeperClient.registerPartitionAssignmentAndMetadata(
                    partitionId,
                    partitionName,
                    partitionAssignment,
                    remoteDataDir,
                    tablePath,
                    tableId,
                    bucketCount);
            LOG.info(
                    "Register partition {} to zookeeper for table [{}].", partitionName, tablePath);
        } catch (KeeperException.NodeExistsException nodeExistsException) {
            if (!ignoreIfExists) {
                throw partitionAlreadyExists(tablePath, partition);
            }
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Register partition to zookeeper failed to create partition %s for table [%s]",
                            partitionName, tablePath),
                    e);
        }
    }

    /** Deletes a partition using already resolved table metadata. */
    public void dropPartition(
            TableInfo table, ResolvedPartitionSpec partition, boolean ignoreIfNotExists) {
        inLock(
                partitionRegistrationLock,
                () -> dropPartitionLocked(table, partition, ignoreIfNotExists));
    }

    private void dropPartitionLocked(
            TableInfo table, ResolvedPartitionSpec partition, boolean ignoreIfNotExists) {
        TablePath tablePath = table.getTablePath();
        long tableId = table.getTableId();
        String partitionName = partition.getPartitionName();
        PartitionRegistration registration =
                getOptionalPartitionRegistration(tablePath, partitionName).orElse(null);
        boolean indexed = maintainsPartitionTombstone(table);
        KeeperException.NoNodeException missing = null;
        if (registration != null) {
            checkTableGeneration(tablePath, tableId, registration.getTableId());
            try {
                if (!indexed) {
                    zookeeperClient.deletePartition(tablePath, partitionName);
                    return;
                }
                if (zookeeperClient.deletePartitionWithTombstone(
                        tablePath, tableId, partitionName, registration.getPartitionId())) {
                    return;
                }
            } catch (KeeperException.NoNodeException e) {
                missing = e;
            } catch (Exception e) {
                throw new FlussRuntimeException(
                        "Failed to delete partition " + partitionName + " of " + tablePath, e);
            }
        }
        checkTableGeneration(tablePath, tableId, getTableRegistration(tablePath).tableId);
        if (indexed && missing != null) {
            throw new FlussRuntimeException(
                    "Missing partition tombstone "
                            + PartitionTombstoneZNode.path(tablePath, tableId),
                    missing);
        }
        if (!ignoreIfNotExists) {
            throw new PartitionNotExistException(
                    String.format(
                            "Partition '%s' does not exist for table %s",
                            partition.getPartitionQualifiedName(), tablePath));
        }
    }

    /** Whether this table owns persistent deleted-partition metadata. */
    public static boolean maintainsPartitionTombstone(TableInfo table) {
        return maintainsPartitionTombstone(table.isPartitioned(), table.getSchema());
    }

    private static boolean maintainsPartitionTombstone(boolean partitioned, Schema schema) {
        return partitioned && !schema.getIndexes().isEmpty();
    }

    private static void checkTableGeneration(TablePath tablePath, long tableId, long registeredId) {
        if (registeredId != tableId) {
            throw new TableNotExistException(
                    String.format("Table '%s' with id %s does not exist.", tablePath, tableId));
        }
    }

    Optional<PartitionRegistration> getOptionalPartitionRegistration(
            TablePath tablePath, String partitionName) {
        try {
            return zookeeperClient.getPartition(tablePath, partitionName);
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Fail to get partition '%s' of table %s from zookeeper.",
                            tablePath, partitionName),
                    e);
        }
    }

    private void rethrowIfIsNotNoNodeException(
            ThrowingRunnable<Exception> throwingRunnable, String exceptionMessage) {
        try {
            throwingRunnable.run();
        } catch (KeeperException.NoNodeException e) {
            // ignore
        } catch (Exception e) {
            throw new FlussRuntimeException(exceptionMessage, e);
        }
    }

    private static <T> T uncheck(Callable<T> callable, String errorMsg) {
        try {
            return callable.call();
        } catch (Exception e) {
            throw new FlussRuntimeException(errorMsg, e);
        }
    }

    private static void uncheck(RunnableWithException runnable, String errorMsg) {
        try {
            runnable.run();
        } catch (Exception e) {
            throw new FlussRuntimeException(errorMsg, e);
        }
    }
}
