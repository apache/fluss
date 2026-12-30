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
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.DatabaseZNode;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.server.zk.data.ZkData.IndexesZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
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
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Stateless ZooKeeper helpers for physical index registration transactions and batch reads. */
public final class ZkIndexOperations {
    private ZkIndexOperations() {}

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

    /** Reads an index registration and its ZooKeeper version together. */
    public static Optional<ZooKeeperClient.VersionedData<IndexRegistration>>
            getIndexRegistrationWithVersion(ZooKeeperClient client, TablePath path, String name)
                    throws Exception {
        return client.getVersionedData(IndexZNode.path(path, name), IndexZNode::decode);
    }

    /** Publishes a schema and removes its dropped index registrations atomically. */
    public static void dropIndexes(
            ZooKeeperClient client,
            TablePath tablePath,
            int expectedTableZkVersion,
            int nextSchemaId,
            Schema nextSchema,
            Map<String, Integer> indexZkVersions,
            int coordinatorEpochVersion)
            throws Exception {
        List<CuratorOp> ops = new ArrayList<>();
        ops.add(client.zkOp.checkOp(TableZNode.path(tablePath), expectedTableZkVersion));
        ops.add(
                client.zkOp.createOp(
                        SchemaZNode.path(tablePath, nextSchemaId),
                        SchemaZNode.encode(nextSchema),
                        CreateMode.PERSISTENT));
        for (Map.Entry<String, Integer> entry : indexZkVersions.entrySet()) {
            ops.add(
                    client.zkOp.deleteOp(
                            IndexZNode.path(tablePath, entry.getKey()), entry.getValue()));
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
