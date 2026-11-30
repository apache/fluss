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

import org.apache.fluss.exception.StaleMetadataException;
import org.apache.fluss.metadata.PartitionTombstone;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.PartitionTombstoneBinarySerde;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkData.PartitionIdZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionsZNode;
import org.apache.fluss.server.zk.data.ZkData.TableZNode;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFramework;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.api.transaction.CuratorOp;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.CreateMode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.data.Stat;
import org.apache.fluss.utils.types.Tuple2;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Coordinates partition registration and deletion with index partition tombstones. */
final class PartitionMetadataStore {
    private static final int PARTITION_REGISTRATION_RETRY_LIMIT = 3;

    private final ZooKeeperClient owner;
    private final CuratorFramework zkClient;
    private final ZooKeeperOp zkOp;

    PartitionMetadataStore(ZooKeeperClient owner, CuratorFramework zkClient, ZooKeeperOp zkOp) {
        this.owner = owner;
        this.zkClient = zkClient;
        this.zkOp = zkOp;
    }

    int getPartitionNumber(TablePath tablePath) throws Exception {
        String path = PartitionsZNode.path(tablePath);
        Stat stat = zkClient.checkExists().forPath(path);
        if (stat == null) {
            return 0;
        }
        return stat.getNumChildren();
    }

    void deletePartition(TablePath tablePath, String partitionName) throws Exception {
        String path = PartitionZNode.path(tablePath, partitionName);
        zkClient.delete().forPath(path);
    }

    /**
     * Deletes a partition metadata node and persists the table's partition tombstone in one ZK
     * transaction.
     *
     * <p>This keeps the source-of-truth partition metadata and the index cleanup tombstone
     * consistent: a partition cannot become non-active without the corresponding tombstone being
     * durable for secondary-index filtering.
     */
    void deletePartitionAndSetTombstone(
            TablePath tablePath,
            String partitionName,
            long expectedTableId,
            long expectedPartitionId,
            PartitionTombstone tombstone,
            int expectedTombstoneVersion)
            throws Exception {
        String tablePathInZk = TableZNode.path(tablePath);
        Stat tableStat = getActiveTableStat(tablePath, expectedTableId);
        String partitionPath = PartitionZNode.path(tablePath, partitionName);
        Stat partitionStat =
                getPartitionStat(tablePath, partitionName, expectedTableId, expectedPartitionId);
        String tombstonePath = PartitionTombstoneZNode.path(tablePath, expectedTableId);
        byte[] tombstoneBytes = PartitionTombstoneBinarySerde.serialize(tombstone);

        List<CuratorOp> ops = new ArrayList<>(4);
        ops.add(zkOp.checkOp(tablePathInZk, tableStat.getVersion()));
        ops.add(zkOp.checkOp(partitionPath, partitionStat.getVersion()));
        ops.add(zkOp.deleteOp(partitionPath));
        // Registration created this node for the same table ID. If the table was recreated,
        // setData fails and ZooKeeper rolls back the partition delete in this transaction.
        ops.add(
                zkClient.transactionOp()
                        .setData()
                        .withVersion(expectedTombstoneVersion)
                        .forPath(tombstonePath, tombstoneBytes));
        zkClient.transaction().forOperations(ops);
    }

    // --------------------------------------------------------------------------------------------
    // Partition Tombstone (per main table)
    // --------------------------------------------------------------------------------------------

    /**
     * Reads the {@link PartitionTombstone} for the given main table from ZK. Returns {@link
     * PartitionTombstone#EMPTY} when the znode does not exist (i.e. no partition has ever been
     * dropped for this table).
     */
    PartitionTombstone getPartitionTombstone(TablePath tablePath, long tableId) throws Exception {
        String path = PartitionTombstoneZNode.path(tablePath, tableId);
        Optional<byte[]> data = owner.getOrEmpty(path);
        if (data.isPresent()) {
            return decodePartitionTombstone(data.get());
        }
        return PartitionTombstone.EMPTY;
    }

    /**
     * Reads the {@link PartitionTombstone} and the backing znode version. A missing znode is
     * returned as {@code (PartitionTombstone.EMPTY, Optional.empty())}.
     */
    Tuple2<PartitionTombstone, Optional<Integer>> getPartitionTombstoneWithVersion(
            TablePath tablePath, long tableId) throws Exception {
        String path = PartitionTombstoneZNode.path(tablePath, tableId);
        try {
            Stat stat = new Stat();
            byte[] bytes = zkClient.getData().storingStatIn(stat).forPath(path);
            return Tuple2.of(decodePartitionTombstone(bytes), Optional.of(stat.getVersion()));
        } catch (KeeperException.NoNodeException e) {
            return Tuple2.of(PartitionTombstone.EMPTY, Optional.empty());
        }
    }

    private Stat getActiveTableStat(TablePath tablePath, long expectedTableId) throws Exception {
        Stat tableStat = new Stat();
        byte[] tableBytes =
                zkClient.getData().storingStatIn(tableStat).forPath(TableZNode.path(tablePath));
        long actualTableId = TableZNode.decode(tableBytes).tableId;
        if (actualTableId != expectedTableId) {
            throw new IllegalStateException(
                    String.format(
                            "Table %s has id %d instead of expected id %d.",
                            tablePath, actualTableId, expectedTableId));
        }
        return tableStat;
    }

    private Stat getPartitionStat(
            TablePath tablePath,
            String partitionName,
            long expectedTableId,
            long expectedPartitionId)
            throws Exception {
        Stat partitionStat = new Stat();
        byte[] partitionBytes =
                zkClient.getData()
                        .storingStatIn(partitionStat)
                        .forPath(PartitionZNode.path(tablePath, partitionName));
        PartitionRegistration partition = PartitionZNode.decode(partitionBytes);
        if (partition.getTableId() != expectedTableId
                || partition.getPartitionId() != expectedPartitionId) {
            throw new IllegalStateException(
                    String.format(
                            "Partition %s of table %s has identity (%d, %d) instead of expected (%d, %d).",
                            partitionName,
                            tablePath,
                            partition.getTableId(),
                            partition.getPartitionId(),
                            expectedTableId,
                            expectedPartitionId));
        }
        return partitionStat;
    }

    private static PartitionTombstone decodePartitionTombstone(byte[] bytes) {
        return PartitionTombstoneBinarySerde.deserialize(bytes);
    }

    /**
     * Registers a partition, optionally coordinating with index partition cleanup. Guarded
     * registrations touch the tombstone in the same transaction so a concurrent drop must reload
     * live partitions before advancing its floor.
     */
    void registerPartitionAssignmentAndMetadata(
            long partitionId,
            String partitionName,
            PartitionAssignment partitionAssignment,
            String remoteDataDir,
            TablePath tablePath,
            long tableId,
            int bucketCount,
            boolean guardPartitionTombstone)
            throws Exception {
        // Merge "registerPartitionAssignment()" and "registerPartition()"
        // into one transaction. This is to avoid the case that the partition assignment is
        // registered
        // but the partition metadata is not registered.

        // Create parent dictionary in advance.
        try {
            String tabletServerPartitionParentPath = ZkData.PartitionIdsZNode.path();
            zkClient.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.PERSISTENT)
                    .forPath(tabletServerPartitionParentPath);
        } catch (KeeperException.NodeExistsException e) {
            // ignore
        }
        String tablePathInZk = TableZNode.path(tablePath);
        String metadataPartitionParentPath = PartitionsZNode.path(tablePath);
        String tabletServerPartitionPath = PartitionIdZNode.path(partitionId);
        String metadataPath = PartitionZNode.path(tablePath, partitionName);
        String tombstonePath = PartitionTombstoneZNode.path(tablePath, tableId);
        Exception lastConflict = null;
        for (int attempt = 0; attempt < PARTITION_REGISTRATION_RETRY_LIMIT; attempt++) {
            Stat tableStat = getActiveTableStat(tablePath, tableId);
            boolean createMetadataPartitionParent =
                    zkClient.checkExists().forPath(metadataPartitionParentPath) == null;
            Tuple2<PartitionTombstone, Optional<Integer>> tombstone =
                    guardPartitionTombstone
                            ? owner.getPartitionTombstoneWithVersion(tablePath, tableId)
                            : null;
            boolean createTombstone = tombstone != null && !tombstone.f1.isPresent();
            if (tombstone != null && partitionId <= tombstone.f0.getFloor()) {
                throw new StaleMetadataException(
                        "Partition id "
                                + partitionId
                                + " is covered by tombstone floor "
                                + tombstone.f0.getFloor()
                                + " for table "
                                + tablePath);
            }
            List<CuratorOp> ops = new ArrayList<>(4);
            ops.add(zkOp.checkOp(tablePathInZk, tableStat.getVersion()));
            if (tombstone != null) {
                // Only the ZNode version changes; publication does not delete any partition.
                byte[] tombstoneBytes = PartitionTombstoneBinarySerde.serialize(tombstone.f0);
                ops.add(
                        createTombstone
                                ? zkOp.createOp(
                                        tombstonePath, tombstoneBytes, CreateMode.PERSISTENT)
                                : zkClient.transactionOp()
                                        .setData()
                                        .withVersion(tombstone.f1.get())
                                        .forPath(tombstonePath, tombstoneBytes));
            }
            if (createMetadataPartitionParent) {
                ops.add(zkOp.createOp(metadataPartitionParentPath, null, CreateMode.PERSISTENT));
            }
            ops.add(
                    zkClient.transactionOp()
                            .create()
                            .withMode(CreateMode.PERSISTENT)
                            .forPath(
                                    tabletServerPartitionPath,
                                    PartitionIdZNode.encode(partitionAssignment)));
            ops.add(
                    zkClient.transactionOp()
                            .create()
                            .withMode(CreateMode.PERSISTENT)
                            .forPath(
                                    metadataPath,
                                    PartitionZNode.encode(
                                            new PartitionRegistration(
                                                    tableId,
                                                    partitionId,
                                                    remoteDataDir,
                                                    bucketCount))));

            try {
                zkClient.transaction().forOperations(ops);
                return;
            } catch (KeeperException.BadVersionException e) {
                lastConflict = e;
            } catch (KeeperException.NodeExistsException e) {
                if ((!createMetadataPartitionParent && !createTombstone)
                        || zkClient.checkExists().forPath(tabletServerPartitionPath) != null
                        || zkClient.checkExists().forPath(metadataPath) != null) {
                    throw e;
                }
                lastConflict = e;
            }
        }
        throw lastConflict;
    }
}
