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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetChildrenResponse;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetDataResponse;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.RecoverySnapshot;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkData.BucketSnapshotIdZNode;
import org.apache.fluss.server.zk.data.ZkData.BucketSnapshotsZNode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Batch reads of recovery and synchronous index snapshots for a table or partition. */
final class ZkSnapshotReader {
    private ZkSnapshotReader() {}

    static Map<Integer, Optional<BucketSnapshot>> getBucketSnapshots(
            ZooKeeperClient client,
            long tableId,
            @Nullable Long partitionId,
            TableAssignment tableAssignment,
            boolean sync)
            throws Exception {
        Map<Integer, Optional<BucketSnapshot>> snapshots = new HashMap<>();
        Map<String, TableBucket> snapshotPathToTableBucket = new HashMap<>();
        for (Integer bucketId : tableAssignment.getBuckets()) {
            snapshots.put(bucketId, Optional.empty());
            TableBucket bucket = new TableBucket(tableId, partitionId, bucketId);
            snapshotPathToTableBucket.put(BucketSnapshotsZNode.path(bucket), bucket);
        }

        Map<Integer, Long> selectedIds =
                getRecoverySnapshotIds(client, snapshotPathToTableBucket.values(), sync);
        Map<Integer, Long> snapshotIds = new HashMap<>(selectedIds);
        Set<String> fallbackPaths = new HashSet<>();
        for (Map.Entry<String, TableBucket> entry : snapshotPathToTableBucket.entrySet()) {
            if (!sync && !selectedIds.containsKey(entry.getValue().getBucket())) {
                fallbackPaths.add(entry.getKey());
            }
        }
        for (ZkGetChildrenResponse response : client.getChildrenInBackground(fallbackPaths)) {
            if (response.getResultCode() == KeeperException.Code.NONODE) {
                continue;
            }
            response.maybeThrow();
            OptionalLong latestId =
                    response.getChildren().stream().mapToLong(Long::parseLong).max();
            if (latestId.isPresent()) {
                snapshotIds.put(
                        checkNotNull(snapshotPathToTableBucket.get(response.getPath())).getBucket(),
                        latestId.getAsLong());
            }
        }
        Map<String, Integer> referencePaths = new HashMap<>();
        for (Map.Entry<Integer, Long> snapshot : snapshotIds.entrySet()) {
            referencePaths.put(
                    BucketSnapshotIdZNode.path(
                            new TableBucket(tableId, partitionId, snapshot.getKey()),
                            snapshot.getValue()),
                    snapshot.getKey());
        }
        for (ZkGetDataResponse response : client.getDataInBackground(referencePaths.keySet())) {
            int bucketId = checkNotNull(referencePaths.get(response.getPath()));
            if (response.getResultCode() == KeeperException.Code.NONODE) {
                checkState(
                        !selectedIds.containsKey(bucketId),
                        "Selected recovery snapshot reference is missing.");
                continue;
            }
            response.maybeThrow();
            snapshots.put(bucketId, Optional.of(BucketSnapshotIdZNode.decode(response.getData())));
        }
        return snapshots;
    }

    private static Map<Integer, Long> getRecoverySnapshotIds(
            ZooKeeperClient client, Collection<TableBucket> buckets, boolean sync)
            throws Exception {
        Map<String, TableBucket> paths = new HashMap<>();
        for (TableBucket bucket : buckets) {
            paths.put(ZkData.RecoverySnapshotZNode.path(bucket), bucket);
        }
        return ZooKeeperClient.processGetDataResponsesOrThrow(
                client.getDataInBackground(paths.keySet()),
                response -> checkNotNull(paths.get(response.getPath())).getBucket(),
                bytes -> {
                    RecoverySnapshot selection = ZkData.RecoverySnapshotZNode.decode(bytes);
                    if (sync) {
                        return selection.snapshotIdForSIWReads();
                    }
                    return selection.snapshotId();
                });
    }
}
