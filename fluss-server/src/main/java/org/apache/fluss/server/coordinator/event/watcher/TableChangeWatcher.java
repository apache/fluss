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

package org.apache.fluss.server.coordinator.event.watcher;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.TableLifecycleThrottler;
import org.apache.fluss.server.coordinator.event.CreatePartitionEvent;
import org.apache.fluss.server.coordinator.event.CreateTableEvent;
import org.apache.fluss.server.coordinator.event.EventManager;
import org.apache.fluss.server.coordinator.event.SchemaChangeEvent;
import org.apache.fluss.server.coordinator.event.TableRegistrationChangeEvent;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.DatabasesZNode;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionZNode;
import org.apache.fluss.server.zk.data.ZkData.SchemaZNode;
import org.apache.fluss.server.zk.data.ZkData.TableZNode;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A watcher to watch the table changes(create/delete) in zookeeper. */
public class TableChangeWatcher {

    private static final Logger LOG = LoggerFactory.getLogger(TableChangeWatcher.class);
    private final CuratorCache curatorCache;

    private volatile boolean running;

    private final EventManager eventManager;
    private final TableLifecycleThrottler lifecycleThrottler;
    private final ZooKeeperClient zooKeeperClient;

    public TableChangeWatcher(
            ZooKeeperClient zooKeeperClient,
            EventManager eventManager,
            TableLifecycleThrottler lifecycleThrottler) {
        this.zooKeeperClient = zooKeeperClient;
        this.curatorCache =
                CuratorCache.build(zooKeeperClient.getCuratorClient(), DatabasesZNode.path());
        this.eventManager = eventManager;
        this.lifecycleThrottler = lifecycleThrottler;
        this.curatorCache.listenable().addListener(new TablePathChangeListener());
    }

    public void start() {
        running = true;
        curatorCache.start();
    }

    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        LOG.info("Stopping TableChangeWatcher");
        curatorCache.close();
    }

    /** A listener to monitor the changes of table nodes in zookeeper. */
    private final class TablePathChangeListener implements CuratorCacheListener {

        @Override
        public void event(Type type, ChildData oldData, ChildData newData) {
            if (newData != null) {
                LOG.debug("Received {} event (path: {})", type, newData.getPath());
            } else {
                LOG.debug("Received {} event", type);
            }
            switch (type) {
                case NODE_CREATED:
                    {
                        if (newData != null) {
                            // maybe it's for create a partition node
                            // try to parse the path as a table partition node
                            PhysicalTablePath physicalTablePath =
                                    PartitionZNode.parsePath(newData.getPath());
                            if (physicalTablePath != null) {
                                assert physicalTablePath.getPartitionName() != null;
                                processCreatePartition(
                                        physicalTablePath.getTablePath(),
                                        physicalTablePath.getPartitionName(),
                                        newData);
                                break;
                            }

                            Tuple2<TablePath, Integer> tablePathIntegerTuple2 =
                                    SchemaZNode.parsePath(newData.getPath());
                            if (tablePathIntegerTuple2 != null) {
                                processSchemaChange(
                                        tablePathIntegerTuple2.f0, tablePathIntegerTuple2.f1);
                                break;
                            }

                            // Handle the case where CuratorCache fires NODE_CREATED with
                            // full table data. This happens in two scenarios:
                            // 1. CuratorCache async getData race: the table node is created
                            //    empty (via creatingParentsIfNeeded) and setData follows
                            //    immediately. CuratorCache's async getData() may read the
                            //    post-setData state, causing NODE_CREATED to carry full data
                            //    while NODE_CHANGED is suppressed.
                            // 2. CuratorCache initial sync: when the watcher starts, existing
                            //    table nodes are reported as NODE_CREATED with full data.
                            // See CuratorCacheRaceConditionTest for details on the race.
                            TablePath tablePath = TableZNode.parsePath(newData.getPath());
                            if (tablePath != null
                                    && newData.getData() != null
                                    && newData.getData().length > 0) {
                                processCreateTable(tablePath, newData);
                            }
                        }
                        break;
                    }
                case NODE_CHANGED:
                    {
                        // we will first create the path for the table in zk when create schema for
                        // the table, then put the real table info to the path. so, it'll be a node
                        // changed event
                        if (newData != null) {
                            TablePath tablePath = TableZNode.parsePath(newData.getPath());
                            if (tablePath == null) {
                                break;
                            }
                            // Distinguish between table creation and properties change.
                            // If oldData exists and contains valid table registration data,
                            // it's a properties change; otherwise, it's a table creation.
                            if (oldData != null
                                    && oldData.getData() != null
                                    && oldData.getData().length > 0) {
                                processTableRegistrationChange(tablePath, newData);
                            } else {
                                processCreateTable(tablePath, newData);
                            }
                        }
                        break;
                    }
                case NODE_DELETED:
                    {
                        if (IndexZNode.parsePath(oldData.getPath()) != null) {
                            IndexRegistration index = IndexZNode.decode(oldData.getData());
                            lifecycleThrottler.submitTableDrop(
                                    index.getIndexTableId(), false, false, false);
                            break;
                        }
                        // maybe it's for deletion of a partition
                        // try to parse the path as a table partition node
                        PhysicalTablePath physicalTablePath =
                                PartitionZNode.parsePath(oldData.getPath());
                        if (physicalTablePath != null) {
                            // it's for deletion of a table partition node. Submit to the
                            // replica cleanup manager rather than putting a DropPartitionEvent
                            // directly: the manager throttles admission into the coordinator
                            // event queue so that a cascading drop (10k+ partitions) cannot
                            // starve unrelated coordinator work.
                            PartitionRegistration partition =
                                    PartitionZNode.decode(oldData.getData());
                            lifecycleThrottler.submitPartitionDrop(
                                    partition.getTableId(),
                                    partition.getPartitionId(),
                                    physicalTablePath.getPartitionName());
                        } else {
                            // maybe table node is deleted
                            // try to parse the path as a table node
                            TablePath tablePath = TableZNode.parsePath(oldData.getPath());
                            if (tablePath == null) {
                                break;
                            }
                            TableRegistration table = TableZNode.decode(oldData.getData());
                            TableConfig tableConfig =
                                    new TableConfig(Configuration.fromMap(table.properties));
                            lifecycleThrottler.submitTableDrop(
                                    table.tableId,
                                    table.isPartitioned(),
                                    tableConfig.getAutoPartitionStrategy().isAutoPartitionEnabled(),
                                    tableConfig.isDataLakeEnabled());
                        }
                        break;
                    }
                default:
                    break;
            }
        }

        private void processCreateTable(TablePath tablePath, ChildData tableData) {
            TableRegistration table = TableZNode.decode(tableData.getData());
            long tableId = table.tableId;
            TableAssignment assignment;
            SchemaInfo schemaInfo;
            if (!table.partitionKeys.isEmpty()) {
                // for partitioned table, we won't create assignment for the
                // table, we only create assignment for the partitions of the table
                assignment = TableAssignment.builder().build();
            } else {
                try {
                    Optional<TableAssignment> optAssignment =
                            zooKeeperClient.getTableAssignment(tableId);
                    if (optAssignment.isPresent()) {
                        assignment = optAssignment.get();
                    } else {
                        LOG.error("No assignments for table {} in zookeeper.", tablePath);
                        return;
                    }
                } catch (Exception e) {
                    LOG.error("Fail to get assignments for table {}.", tablePath, e);
                    return;
                }
            }
            try {
                int schemaId = zooKeeperClient.getCurrentSchemaId(tablePath);
                Optional<SchemaInfo> optSchema = zooKeeperClient.getSchemaById(tablePath, schemaId);
                if (!optSchema.isPresent()) {
                    LOG.error("No schema for table {} in zookeeper.", tablePath);
                    return;
                } else {
                    schemaInfo = optSchema.get();
                }
            } catch (Exception e) {
                LOG.error("Fail to get schema for table {}.", tablePath, e);
                return;
            }
            TableInfo tableInfo = table.toTableInfo(tablePath, schemaInfo);
            if (tableInfo.getSchema().getIndexes().isEmpty()) {
                eventManager.put(new CreateTableEvent(tableInfo, assignment));
                return;
            }
            List<CreateTableEvent> creates = new ArrayList<>();
            creates.add(new CreateTableEvent(tableInfo, assignment));
            try {
                for (Map.Entry<String, IndexRegistration> entry :
                        zooKeeperClient
                                .getIndexRegistrations(tablePath, tableInfo.getSchema())
                                .entrySet()) {
                    Optional<IndexTableInfo> index =
                            entry.getValue().toIndexTableInfo(tableInfo, entry.getKey());
                    if (index.isPresent()) {
                        long indexId = index.get().getTableId();
                        TableAssignment indexAssignment =
                                zooKeeperClient
                                        .getTableAssignment(indexId)
                                        .orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "Missing assignment for index "
                                                                        + indexId));
                        creates.add(new CreateTableEvent(index.get(), indexAssignment));
                    }
                }
            } catch (Exception e) {
                LOG.error("Failed to load indexes for table {}.", tablePath, e);
                return;
            }
            creates.forEach(eventManager::put);
        }

        private void processCreatePartition(
                TablePath tablePath, String partitionName, ChildData partitionData) {
            PartitionRegistration partition = PartitionZNode.decode(partitionData.getData());
            long partitionId = partition.getPartitionId();
            long tableId = partition.getTableId();
            PartitionAssignment partitionAssignment;
            try {
                Optional<PartitionAssignment> optAssignment =
                        zooKeeperClient.getPartitionAssignment(partitionId);
                if (optAssignment.isPresent()) {
                    partitionAssignment = optAssignment.get();
                } else {
                    LOG.error(
                            "No assignments for partition {} of table {} in zookeeper.",
                            partitionName,
                            tablePath);
                    return;
                }
            } catch (Exception e) {
                LOG.error(
                        "Fail to get assignments for partition {} of table {}.",
                        partitionName,
                        tablePath,
                        e);
                return;
            }
            // Use default remote data dir configured by ConfigOptions.REMOTE_DATA_DIR for
            // PartitionRegistration created by old cluster.
            String remoteDataDir =
                    Optional.ofNullable(partition.getRemoteDataDir())
                            .orElseGet(zooKeeperClient::getDefaultRemoteDataDir);
            eventManager.put(
                    new CreatePartitionEvent(
                            tablePath,
                            tableId,
                            partitionId,
                            partitionName,
                            partitionAssignment,
                            remoteDataDir));
        }

        private void processTableRegistrationChange(TablePath tablePath, ChildData newData) {
            TableRegistration newTable = TableZNode.decode(newData.getData());
            eventManager.put(new TableRegistrationChangeEvent(tablePath, newTable));
        }
    }

    private void processSchemaChange(TablePath tablePath, int schemaId) {

        try {
            SchemaInfo schemaInfo;
            Optional<SchemaInfo> optSchema = zooKeeperClient.getSchemaById(tablePath, schemaId);
            if (!optSchema.isPresent()) {
                LOG.error("No schema for table {} in zookeeper.", tablePath);
                return;
            } else {
                schemaInfo = optSchema.get();
            }

            eventManager.put(new SchemaChangeEvent(tablePath, schemaInfo));
        } catch (Exception e) {
            LOG.error("Fail to get current schema id for table {}.", tablePath, e);
        }
    }
}
