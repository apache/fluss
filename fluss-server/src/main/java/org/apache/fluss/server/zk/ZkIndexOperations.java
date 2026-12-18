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

package org.apache.fluss.server.zk;

import org.apache.fluss.exception.CoordinatorEpochFencedException;
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.InvalidUpdateVersionException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetDataResponse;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.DatabaseZNode;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.server.zk.data.ZkData.IndexesZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionZNode;
import org.apache.fluss.server.zk.data.ZkData.SchemaZNode;
import org.apache.fluss.server.zk.data.ZkData.SchemasZNode;
import org.apache.fluss.server.zk.data.ZkData.TableIdZNode;
import org.apache.fluss.server.zk.data.ZkData.TableIdsZNode;
import org.apache.fluss.server.zk.data.ZkData.TableZNode;
import org.apache.fluss.server.zk.data.ZkData.TablesZNode;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFramework;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.api.transaction.CuratorOp;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.CreateMode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.data.Stat;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Stateless ZooKeeper helpers for physical indexes and partition tombstones. */
final class ZkIndexOperations {
    private static final Logger LOG = LoggerFactory.getLogger(ZooKeeperClient.class);
    private static final int MAX_PARTITION_TOMBSTONE_DELETE_ATTEMPTS = 3;

    private ZkIndexOperations() {}

    static Map<Long, PartitionTombstone> getPartitionTombstones(
            ZooKeeperClient client, Map<Long, TablePath> tables) {
        Map<String, Long> idsByPath = new HashMap<>();
        tables.forEach((id, path) -> idsByPath.put(PartitionTombstoneZNode.path(path, id), id));
        Map<Long, PartitionTombstone> result = new HashMap<>();
        try {
            for (ZkGetDataResponse response : client.getDataInBackground(idsByPath.keySet())) {
                try {
                    response.maybeThrow();
                    PartitionTombstone baseline =
                            PartitionTombstoneZNode.decode(response.getData());
                    result.put(idsByPath.get(response.getPath()), baseline);
                } catch (KeeperException | RuntimeException e) {
                    LOG.warn("Failed to read partition tombstone {}.", response.getPath(), e);
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to read partition tombstones.", e);
        }
        return result;
    }

    static VersionedData<PartitionTombstone> readTombstone(CuratorFramework zkClient, String path)
            throws Exception {
        Stat stat = new Stat();
        byte[] data = zkClient.getData().storingStatIn(stat).forPath(path);
        return new VersionedData<>(PartitionTombstoneZNode.decode(data), stat.getVersion());
    }

    static boolean deletePartitionWithTombstone(
            ZooKeeperClient client,
            ZooKeeperOp zkOp,
            TablePath tablePath,
            long tableId,
            String partitionName,
            long partitionId)
            throws Exception {
        CuratorFramework zkClient = client.getCuratorClient();
        String tombstonePath = PartitionTombstoneZNode.path(tablePath, tableId);
        String partitionPath = PartitionZNode.path(tablePath, partitionName);
        for (int attempt = 1; ; attempt++) {
            VersionedData<PartitionRegistration> partition =
                    client.getPartitionWithVersion(tablePath, partitionName).orElse(null);
            if (partition == null) {
                return false;
            }
            checkState(
                    partition.data().getTableId() == tableId
                            && partition.data().getPartitionId() == partitionId,
                    "Table or partition identity changed during deletion.");
            VersionedData<PartitionTombstone> tombstone = client.readTombstone(tombstonePath);
            // A completed deletion must not remove a new partition that reuses the path.
            if (tombstone.data().isTombstoned(partitionId)) {
                return true;
            }
            CuratorOp updateTombstone =
                    zkOp.updateOp(
                            tombstonePath,
                            PartitionTombstoneZNode.encode(
                                    tombstone.data().withDeletedPartition(partitionId)),
                            tombstone.zkVersion());
            try {
                CuratorOp deletePartition =
                        zkClient.transactionOp()
                                .delete()
                                .withVersion(partition.zkVersion())
                                .forPath(partitionPath);
                zkClient.transaction().forOperations(updateTombstone, deletePartition);
                return true;
            } catch (KeeperException e) {
                if (e.code() == KeeperException.Code.NONODE
                        && ZooKeeperClient.failedMultiOperation(e, 1)) {
                    return false;
                }
                if (e.code() != KeeperException.Code.BADVERSION
                        || attempt == MAX_PARTITION_TOMBSTONE_DELETE_ATTEMPTS) {
                    throw e;
                }
            }
        }
    }

    static void registerTableWithIndexes(
            ZooKeeperClient client,
            ZooKeeperOp zkOp,
            int defaultSchemaId,
            TablePath tablePath,
            int expectedDbVersion,
            int coordinatorEpochVersion,
            Schema firstSchema,
            TableRegistration mainTableRegistration,
            @Nullable TableAssignment mainTableAssignment,
            Map<String, Tuple2<IndexRegistration, TableAssignment>> indexes)
            throws Exception {
        CuratorFramework zkClient = client.getCuratorClient();
        String database = tablePath.getDatabaseName();
        try {
            zkClient.create().forPath(TablesZNode.path(database), new byte[0]);
        } catch (KeeperException.NodeExistsException ignored) {
        } catch (KeeperException.NoNodeException missingDatabase) {
            throw new DatabaseNotExistException(
                    "Database " + database + " does not exist.", missingDatabase);
        }
        try {
            zkClient.create().creatingParentsIfNeeded().forPath(TableIdsZNode.path(), new byte[0]);
        } catch (KeeperException.NodeExistsException ignored) {
        }

        List<CuratorOp> ops = new ArrayList<>();
        ops.add(zkOp.checkOp(DatabaseZNode.path(database), expectedDbVersion));
        CreateMode mode = CreateMode.PERSISTENT;
        ops.add(
                zkOp.createOp(
                        TableZNode.path(tablePath),
                        TableZNode.encode(mainTableRegistration),
                        mode));
        ops.add(zkOp.createOp(SchemasZNode.path(tablePath), new byte[0], mode));
        ops.add(
                zkOp.createOp(
                        SchemaZNode.path(tablePath, defaultSchemaId),
                        SchemaZNode.encode(firstSchema),
                        mode));
        ops.add(zkOp.createOp(IndexesZNode.path(tablePath), new byte[0], mode));
        for (Map.Entry<String, Tuple2<IndexRegistration, TableAssignment>> entry :
                indexes.entrySet()) {
            IndexRegistration reg = entry.getValue().f0;
            long indexId = reg.getIndexTableId();
            ops.add(
                    zkOp.createOp(
                            IndexZNode.path(tablePath, entry.getKey()),
                            IndexZNode.encode(reg),
                            mode));
            ops.add(
                    zkOp.createOp(
                            TableIdZNode.path(indexId),
                            TableIdZNode.encode(entry.getValue().f1),
                            mode));
        }
        long mainTableId = mainTableRegistration.tableId;
        if (mainTableAssignment != null) {
            ops.add(
                    zkOp.createOp(
                            TableIdZNode.path(mainTableId),
                            TableIdZNode.encode(mainTableAssignment),
                            mode));
        }
        if (mainTableRegistration.isPartitioned()) {
            ops.add(
                    zkOp.createOp(
                            PartitionTombstoneZNode.path(tablePath, mainTableId),
                            PartitionTombstoneZNode.encode(PartitionTombstone.EMPTY),
                            mode));
        }
        List<CuratorOp> requests = client.wrapRequestsWithEpochCheck(ops, coordinatorEpochVersion);
        int dbCheckOp = requests.size() - ops.size();
        int tableCreateOp = dbCheckOp + 1;
        try {
            zkClient.transaction().forOperations(requests);
        } catch (KeeperException failure) {
            if (failure instanceof KeeperException.BadVersionException
                    || failure instanceof KeeperException.NoNodeException) {
                if (ZooKeeperClient.failedMultiOperation(failure, dbCheckOp)) {
                    if (failure.code() == KeeperException.Code.NONODE) {
                        throw new DatabaseNotExistException(
                                "Database " + database + " does not exist.", failure);
                    }
                    throw new InvalidUpdateVersionException(
                            "Database "
                                    + database
                                    + " changed while registering table "
                                    + tablePath
                                    + ".",
                            failure);
                }
                if (dbCheckOp > 0 && ZooKeeperClient.failedMultiOperation(failure, 0)) {
                    throw new CoordinatorEpochFencedException(
                            "Coordinator changed while registering table " + tablePath + ".");
                }
            }
            if (failure instanceof KeeperException.NodeExistsException
                    && ZooKeeperClient.failedMultiOperation(failure, tableCreateOp)
                    && client.tableExist(tablePath)) {
                throw new TableAlreadyExistException(
                        "Table " + tablePath + " already exists.", failure);
            }
            throw failure;
        }
    }

    static void dropIndexes(
            ZooKeeperClient client,
            ZooKeeperOp zkOp,
            TablePath tablePath,
            int expectedTableZkVersion,
            int nextSchemaId,
            Schema nextSchema,
            Map<String, Integer> indexZkVersions,
            int coordinatorEpochVersion)
            throws Exception {
        List<CuratorOp> ops = new ArrayList<>();
        ops.add(zkOp.checkOp(TableZNode.path(tablePath), expectedTableZkVersion));
        ops.add(
                zkOp.createOp(
                        SchemaZNode.path(tablePath, nextSchemaId),
                        SchemaZNode.encode(nextSchema),
                        CreateMode.PERSISTENT));
        for (Map.Entry<String, Integer> entry : indexZkVersions.entrySet()) {
            ops.add(zkOp.deleteOp(IndexZNode.path(tablePath, entry.getKey()), entry.getValue()));
        }
        List<CuratorOp> requests = client.wrapRequestsWithEpochCheck(ops, coordinatorEpochVersion);
        try {
            client.getCuratorClient().transaction().forOperations(requests);
        } catch (KeeperException.BadVersionException | KeeperException.NoNodeException failure) {
            if (requests.size() > ops.size() && ZooKeeperClient.failedMultiOperation(failure, 0)) {
                throw new CoordinatorEpochFencedException(
                        "Coordinator changed while dropping indexes on " + tablePath + ".");
            }
            throw failure;
        }
    }

    static Map<TablePath, Map<String, IndexRegistration>> getIndexRegistrationsForTables(
            ZooKeeperClient client, Map<TablePath, Schema> schemas) throws Exception {
        Map<TablePath, Map<String, IndexRegistration>> registrations = new HashMap<>();
        Map<String, Tuple2<TablePath, String>> indexes = new HashMap<>();
        for (Map.Entry<TablePath, Schema> entry : schemas.entrySet()) {
            TablePath tablePath = entry.getKey();
            registrations.put(tablePath, new HashMap<>());
            for (Schema.Index index : entry.getValue().getIndexes()) {
                String name = index.getIndexName();
                indexes.put(IndexZNode.path(tablePath, name), Tuple2.of(tablePath, name));
            }
        }
        Map<Tuple2<TablePath, String>, IndexRegistration> results =
                ZooKeeperClient.processGetDataResponsesOrThrow(
                        client.getDataInBackground(indexes.keySet()),
                        response -> indexes.get(response.getPath()),
                        IndexZNode::decode);
        results.forEach((index, reg) -> registrations.get(index.f0).put(index.f1, reg));
        return registrations;
    }
}
