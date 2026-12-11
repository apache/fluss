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
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetChildrenResponse;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.CoordinatorEpochZNode;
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
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Stateless ZooKeeper helpers for physical index registration transactions and batch reads. */
final class ZkIndexOperations {
    private ZkIndexOperations() {}

    static void registerTableWithIndexes(
            CuratorFramework zkClient,
            ZooKeeperOp zkOp,
            int defaultSchemaId,
            TablePath tablePath,
            int expectedDbVersion,
            @Nullable Integer expectedCoordinatorEpochZkVersion,
            Schema firstSchema,
            TableRegistration mainTableRegistration,
            @Nullable TableAssignment mainTableAssignment,
            Map<String, IndexRegistration> indexRegistrations,
            Map<Long, TableAssignment> indexAssignments,
            boolean createPartitionTombstone)
            throws Exception {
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
        int dbCheckOp = 0;
        ops.add(zkOp.checkOp(DatabaseZNode.path(database), expectedDbVersion));
        int epochCheckOp = -1;
        if (expectedCoordinatorEpochZkVersion != null) {
            epochCheckOp = ops.size();
            ops.add(zkOp.checkOp(CoordinatorEpochZNode.path(), expectedCoordinatorEpochZkVersion));
        }
        int tableCreateOp = ops.size();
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
        for (Map.Entry<String, IndexRegistration> entry : indexRegistrations.entrySet()) {
            IndexRegistration reg = entry.getValue();
            long indexId = reg.getIndexTableId();
            ops.add(
                    zkOp.createOp(
                            IndexZNode.path(tablePath, entry.getKey()),
                            IndexZNode.encode(reg),
                            mode));
            ops.add(
                    zkOp.createOp(
                            TableIdZNode.path(indexId),
                            TableIdZNode.encode(checkNotNull(indexAssignments.get(indexId))),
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
        if (createPartitionTombstone) {
            ops.add(
                    zkOp.createOp(
                            PartitionTombstoneZNode.path(tablePath, mainTableId),
                            PartitionTombstoneZNode.encode(PartitionTombstone.EMPTY),
                            mode));
        }
        try {
            zkClient.transaction().forOperations(ops);
        } catch (KeeperException failure) {
            if (failure instanceof KeeperException.BadVersionException
                    || failure instanceof KeeperException.NoNodeException) {
                if (ZooKeeperClient.failedMultiOperation(failure, dbCheckOp)) {
                    throw new DatabaseNotExistException(
                            "Database " + database + " was removed or changed.", failure);
                }
                if (epochCheckOp >= 0
                        && ZooKeeperClient.failedMultiOperation(failure, epochCheckOp)) {
                    throw new CoordinatorEpochFencedException(
                            "Coordinator changed while registering table " + tablePath + ".");
                }
            }
            if (failure instanceof KeeperException.NodeExistsException
                    && ZooKeeperClient.failedMultiOperation(failure, tableCreateOp)) {
                throw new TableAlreadyExistException(
                        "Table " + tablePath + " already exists.", failure);
            }
            throw failure;
        }
    }

    static Map<TablePath, Map<String, IndexRegistration>> getIndexRegistrationsForTables(
            ZooKeeperClient client, String defaultRemoteDataDir, Collection<TablePath> tablePaths)
            throws Exception {
        Map<String, TablePath> parents = new HashMap<>();
        Map<TablePath, Map<String, IndexRegistration>> registrations = new HashMap<>();
        for (TablePath tablePath : tablePaths) {
            parents.put(IndexesZNode.path(tablePath), tablePath);
            registrations.put(tablePath, new HashMap<>());
        }
        Map<String, Tuple2<TablePath, String>> indexes = new HashMap<>();
        for (ZkGetChildrenResponse response : client.getChildrenInBackground(parents.keySet())) {
            if (response.getResultCode() == KeeperException.Code.NONODE) {
                continue;
            }
            response.maybeThrow();
            TablePath tablePath = parents.get(response.getPath());
            for (String name : response.getChildren()) {
                indexes.put(IndexZNode.path(tablePath, name), Tuple2.of(tablePath, name));
            }
        }
        Map<Tuple2<TablePath, String>, IndexRegistration> results =
                ZooKeeperClient.processGetDataResponsesOrThrow(
                        client.getDataInBackground(indexes.keySet()),
                        response -> indexes.get(response.getPath()),
                        IndexZNode::decode);
        results.forEach(
                (index, reg) ->
                        registrations
                                .get(index.f0)
                                .put(
                                        index.f1,
                                        reg.getRemoteDataDir() == null
                                                ? reg.newRemoteDataDir(defaultRemoteDataDir)
                                                : reg));
        return registrations;
    }
}
