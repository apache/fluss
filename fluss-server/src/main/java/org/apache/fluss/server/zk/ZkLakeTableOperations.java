/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.zk;

import org.apache.fluss.server.zk.data.ZkData.LakeTableZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFramework;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;

import javax.annotation.Nullable;

/** Stateless ZooKeeper helpers for the {@link LakeTable} of a table. */
final class ZkLakeTableOperations {

    private ZkLakeTableOperations() {}

    /**
     * Creates the {@link LakeTable} of a table if {@code expectedZkVersion} is null, or else
     * updates it if its ZooKeeper version is still {@code expectedZkVersion}, or whatever its
     * version for {@link ZkVersion#MATCH_ANY_VERSION}. The write is idempotent, so if ZooKeeper
     * applies it but the response is lost, the client's retry succeeds.
     */
    static void writeLakeTable(
            CuratorFramework zkClient,
            long tableId,
            LakeTable lakeTable,
            @Nullable Integer expectedZkVersion)
            throws Exception {
        byte[] zkData = LakeTableZNode.encode(lakeTable);
        String zkPath = LakeTableZNode.path(tableId);
        if (expectedZkVersion == null) {
            zkClient.create().idempotent().creatingParentsIfNeeded().forPath(zkPath, zkData);
        } else {
            zkClient.setData().idempotent().withVersion(expectedZkVersion).forPath(zkPath, zkData);
        }
    }

    /**
     * Writes the {@link LakeTable} as {@link #writeLakeTable} does.
     *
     * @return false if another write came first
     */
    static boolean tryWriteLakeTable(
            CuratorFramework zkClient,
            long tableId,
            LakeTable lakeTable,
            @Nullable Integer expectedZkVersion)
            throws Exception {
        try {
            writeLakeTable(zkClient, tableId, lakeTable, expectedZkVersion);
            return true;
        } catch (KeeperException.NodeExistsException | KeeperException.BadVersionException e) {
            return false;
        }
    }
}
