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

import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.ZkData.PartitionZNode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;

import java.util.Optional;

/** Versioned ZooKeeper operations for freezing and retiring lake-enabled partitions. */
final class ZkPartitionOperations {
    private ZkPartitionOperations() {}

    static Optional<PartitionRegistration> markPartitionFrozen(
            ZooKeeperClient client,
            TablePath tablePath,
            String partitionName,
            TablePartition expectedPartition)
            throws Exception {
        VersionedData<PartitionRegistration> partition =
                client.getPartitionWithVersion(tablePath, partitionName).orElse(null);
        if (partition == null || !expectedPartition.equals(partition.data().toTablePartition())) {
            return Optional.empty();
        }
        PartitionRegistration registration = partition.data();
        if (registration.isFrozen()) {
            return Optional.of(registration);
        }

        PartitionRegistration frozenRegistration = registration.withFrozen();
        try {
            client.getCuratorClient()
                    .setData()
                    .withVersion(partition.zkVersion())
                    .forPath(
                            PartitionZNode.path(tablePath, partitionName),
                            PartitionZNode.encode(frozenRegistration));
            return Optional.of(frozenRegistration);
        } catch (KeeperException.NoNodeException e) {
            return Optional.empty();
        }
    }

    static boolean deleteFrozenPartitionIfMatches(
            ZooKeeperClient client,
            TablePath tablePath,
            String partitionName,
            long expectedPartitionId,
            boolean updateTombstone)
            throws Exception {
        VersionedData<PartitionRegistration> partition =
                client.getPartitionWithVersion(tablePath, partitionName).orElse(null);
        if (partition == null
                || partition.data().getPartitionId() != expectedPartitionId
                || !partition.data().isFrozen()) {
            return false;
        }
        if (updateTombstone) {
            return client.deletePartitionWithTombstone(
                    tablePath, partition.data().getTableId(), partitionName, expectedPartitionId);
        }

        try {
            client.getCuratorClient()
                    .delete()
                    .withVersion(partition.zkVersion())
                    .forPath(PartitionZNode.path(tablePath, partitionName));
            return true;
        } catch (KeeperException.NoNodeException e) {
            return false;
        }
    }
}
