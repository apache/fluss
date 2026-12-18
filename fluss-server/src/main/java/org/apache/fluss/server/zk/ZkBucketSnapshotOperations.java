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

import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetChildrenResponse;
import org.apache.fluss.server.zk.ZkAsyncResponse.ZkGetDataResponse;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.RecoverySnapshot;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkData.BucketSnapshotIdZNode;
import org.apache.fluss.server.zk.data.ZkData.BucketSnapshotsZNode;
import org.apache.fluss.server.zk.data.ZkData.LeaderAndIsrZNode;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFramework;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.api.transaction.CuratorOp;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.CreateMode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.data.Stat;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Stateless ZooKeeper operations for KV bucket snapshots and recovery selections. */
final class ZkBucketSnapshotOperations {
    private ZkBucketSnapshotOperations() {}

    static long allocateBucketSnapshotId(CuratorFramework zkClient, TableBucket bucket)
            throws Exception {
        return new ZkSequenceIDCounter(zkClient, ZkData.BucketSnapshotSequenceIdZNode.path(bucket))
                .getAndIncrement();
    }

    static void registerTableBucketSnapshot(
            CuratorFramework zkClient, TableBucket tableBucket, BucketSnapshot snapshot)
            throws Exception {
        String path = BucketSnapshotIdZNode.path(tableBucket, snapshot.getSnapshotId());
        zkClient.create()
                .creatingParentsIfNeeded()
                .forPath(path, BucketSnapshotIdZNode.encode(snapshot));
    }

    static void deleteTableBucketSnapshot(
            CuratorFramework zkClient, TableBucket tableBucket, long snapshotId) throws Exception {
        String path = BucketSnapshotIdZNode.path(tableBucket, snapshotId);
        zkClient.delete().forPath(path);
    }

    static int commitSyncSnapshot(
            ZooKeeperClient client,
            ZooKeeperOp zkOp,
            TableBucket bucket,
            BucketSnapshot snapshot,
            @Nullable Long syncId,
            @Nullable Long previousId,
            int leaderEpoch)
            throws Exception {
        CuratorFramework zkClient = client.getCuratorClient();
        CuratorOp leaderCheck = createSnapshotLeaderEpochCheck(zkClient, bucket, leaderEpoch);
        Optional<VersionedData<RecoverySnapshot>> current =
                client.getRecoverySnapshotSelection(bucket);
        if (current.isPresent()
                && (previousId == null || current.get().data().snapshotId() != previousId)) {
            throw new KeeperException.BadVersionException(
                    ZkData.RecoverySnapshotZNode.path(bucket));
        }
        if (!current.isPresent()) {
            try {
                zkClient.create().forPath(BucketSnapshotsZNode.path(bucket));
            } catch (KeeperException.NodeExistsException ignored) {
                // The bucket may already have a snapshot directory.
            }
        }
        List<CuratorOp> ops = new ArrayList<>();
        ops.add(leaderCheck);
        ops.add(
                zkOp.createOp(
                        BucketSnapshotIdZNode.path(bucket, snapshot.getSnapshotId()),
                        BucketSnapshotIdZNode.encode(snapshot),
                        CreateMode.PERSISTENT));
        if (syncId != null && syncId != snapshot.getSnapshotId()) {
            ops.add(
                    zkClient.transactionOp()
                            .check()
                            .forPath(BucketSnapshotIdZNode.path(bucket, syncId)));
        }
        ops.add(
                recoverySnapshotUpdate(
                        zkOp,
                        bucket,
                        new RecoverySnapshot(snapshot.getSnapshotId(), syncId),
                        current));
        zkClient.transaction().forOperations(ops);
        return current.map(v -> v.zkVersion() + 1).orElse(0);
    }

    static void deleteTableBucketSnapshot(
            CuratorFramework zkClient, TableBucket bucket, long snapshotId, int selectionVersion)
            throws Exception {
        zkClient.transaction()
                .forOperations(
                        zkClient.transactionOp()
                                .check()
                                .withVersion(selectionVersion)
                                .forPath(ZkData.RecoverySnapshotZNode.path(bucket)),
                        zkClient.transactionOp()
                                .delete()
                                .forPath(BucketSnapshotIdZNode.path(bucket, snapshotId)));
    }

    static long getSyncSnapshotOffset(ZooKeeperClient client, TableBucket bucket) throws Exception {
        Long id =
                client.getRecoverySnapshotSelection(bucket)
                        .map(v -> v.data().syncIndexSnapshotId())
                        .orElse(null);
        return id == null ? 0L : getSelectedSnapshotReference(client, bucket, id).getLogOffset();
    }

    static void updateRecoverySnapshot(
            ZooKeeperClient client,
            ZooKeeperOp zkOp,
            TableBucket bucket,
            long snapshotId,
            @Nullable Long previousSnapshotId,
            int expectedLeaderEpoch)
            throws Exception {
        CuratorFramework zkClient = client.getCuratorClient();
        CuratorOp leaderCheck =
                previousSnapshotId == null
                        ? null
                        : createSnapshotLeaderEpochCheck(zkClient, bucket, expectedLeaderEpoch);
        Optional<VersionedData<RecoverySnapshot>> current =
                client.getRecoverySnapshotSelection(bucket);
        String path = ZkData.RecoverySnapshotZNode.path(bucket);
        if (current.isPresent()
                && previousSnapshotId != null
                && current.get().data().snapshotId() != previousSnapshotId) {
            throw new KeeperException.BadVersionException(path);
        }
        CuratorOp update =
                recoverySnapshotUpdate(
                        zkOp, bucket, new RecoverySnapshot(snapshotId, null), current);
        if (leaderCheck == null) {
            zkClient.transaction().forOperations(update);
        } else {
            zkClient.transaction().forOperations(update, leaderCheck);
        }
    }

    static CuratorOp recoverySnapshotUpdate(
            ZooKeeperOp zkOp,
            TableBucket bucket,
            RecoverySnapshot snapshot,
            Optional<VersionedData<RecoverySnapshot>> current)
            throws Exception {
        String path = ZkData.RecoverySnapshotZNode.path(bucket);
        byte[] selection = ZkData.RecoverySnapshotZNode.encode(snapshot);
        return current.isPresent()
                ? zkOp.updateOp(path, selection, current.get().zkVersion())
                : zkOp.createOp(path, selection, CreateMode.PERSISTENT);
    }

    static CuratorOp createSnapshotLeaderEpochCheck(
            CuratorFramework zkClient, TableBucket bucket, int expectedLeaderEpoch)
            throws Exception {
        Stat stat = new Stat();
        String path = LeaderAndIsrZNode.path(bucket);
        byte[] data;
        try {
            data = zkClient.getData().storingStatIn(stat).forPath(path);
        } catch (KeeperException.NoNodeException e) {
            throw new KeeperException.NoNodeException(path);
        }
        if (LeaderAndIsrZNode.decode(data).leaderEpoch() != expectedLeaderEpoch) {
            throw new FencedLeaderEpochException("The snapshot belongs to a previous KV leader.");
        }
        return zkClient.transactionOp().check().withVersion(stat.getVersion()).forPath(path);
    }

    static OptionalLong getTableBucketLatestSnapshotId(
            ZooKeeperClient client, TableBucket tableBucket) throws Exception {
        String path = BucketSnapshotsZNode.path(tableBucket);
        return client.getChildren(path).stream().mapToLong(Long::parseLong).max();
    }

    static Optional<Long> getSelectedRecoverySnapshotId(ZooKeeperClient client, TableBucket bucket)
            throws Exception {
        return client.getRecoverySnapshotSelection(bucket).map(v -> v.data().snapshotId());
    }

    static Optional<VersionedData<RecoverySnapshot>> getRecoverySnapshotSelection(
            CuratorFramework zkClient, TableBucket bucket) throws Exception {
        Stat stat = new Stat();
        byte[] data;
        try {
            data =
                    zkClient.getData()
                            .storingStatIn(stat)
                            .forPath(ZkData.RecoverySnapshotZNode.path(bucket));
        } catch (KeeperException.NoNodeException e) {
            return Optional.empty();
        }
        return Optional.of(
                new VersionedData<>(ZkData.RecoverySnapshotZNode.decode(data), stat.getVersion()));
    }

    static Optional<BucketSnapshot> getRecoveryBucketSnapshot(
            ZooKeeperClient client, TableBucket bucket) throws Exception {
        Optional<Long> recovery = client.getSelectedRecoverySnapshotId(bucket);
        if (!recovery.isPresent()) {
            return Optional.empty();
        }
        return Optional.of(getSelectedSnapshotReference(client, bucket, recovery.get()));
    }

    static BucketSnapshot getSelectedSnapshotReference(
            ZooKeeperClient client, TableBucket bucket, long id) throws Exception {
        return client.getTableBucketSnapshot(bucket, id)
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "Selected recovery snapshot reference is missing."));
    }

    static Optional<BucketSnapshot> getTableBucketSnapshot(
            ZooKeeperClient client, TableBucket tableBucket, long snapshotId) throws Exception {
        String path = BucketSnapshotIdZNode.path(tableBucket, snapshotId);
        return client.getOrEmpty(path).map(BucketSnapshotIdZNode::decode);
    }

    static Optional<BucketSnapshot> getTableBucketLatestSnapshot(
            ZooKeeperClient client, TableBucket tableBucket, Optional<Long> selected)
            throws Exception {
        if (selected.isPresent()) {
            return Optional.of(getSelectedSnapshotReference(client, tableBucket, selected.get()));
        }
        OptionalLong latestSnapshotId = client.getTableBucketLatestSnapshotId(tableBucket);
        if (latestSnapshotId.isPresent()) {
            return client.getTableBucketSnapshot(tableBucket, latestSnapshotId.getAsLong());
        } else {
            return Optional.empty();
        }
    }

    static List<Tuple2<BucketSnapshot, Long>> getTableBucketAllSnapshotAndIds(
            ZooKeeperClient client, TableBucket tableBucket) throws Exception {
        String path = BucketSnapshotsZNode.path(tableBucket);
        List<Tuple2<BucketSnapshot, Long>> snapshotAndIds = new ArrayList<>();
        for (String snapshotId : client.getChildren(path)) {
            long snapshotIdLong = Long.parseLong(snapshotId);
            Optional<BucketSnapshot> optionalTableBucketSnapshot =
                    client.getTableBucketSnapshot(tableBucket, snapshotIdLong);
            optionalTableBucketSnapshot.ifPresent(
                    snapshot -> snapshotAndIds.add(Tuple2.of(snapshot, snapshotIdLong)));
        }
        return snapshotAndIds;
    }

    static Map<Integer, Optional<BucketSnapshot>> getTableLatestBucketSnapshot(
            ZooKeeperClient client, long tableId, boolean sync) throws Exception {
        Optional<TableAssignment> optTableAssignment = client.getTableAssignment(tableId);
        if (!optTableAssignment.isPresent()) {
            return Collections.emptyMap();
        } else {
            TableAssignment tableAssignment = optTableAssignment.get();
            return getBucketSnapshots(client, tableId, null, tableAssignment, sync);
        }
    }

    static Map<Integer, Optional<BucketSnapshot>> getPartitionLatestBucketSnapshot(
            ZooKeeperClient client, long partitionId, boolean sync) throws Exception {
        Optional<PartitionAssignment> optPartitionAssignment =
                client.getPartitionAssignment(partitionId);
        if (!optPartitionAssignment.isPresent()) {
            return Collections.emptyMap();
        } else {
            return getBucketSnapshots(
                    client,
                    optPartitionAssignment.get().getTableId(),
                    partitionId,
                    optPartitionAssignment.get(),
                    sync);
        }
    }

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

    static Map<Integer, Long> getRecoverySnapshotIds(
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
                        return selection.syncIndexSnapshotId();
                    }
                    return selection.snapshotId();
                });
    }

    static List<Long> listBucketSnapshotIds(ZooKeeperClient client, TableBucket tableBucket)
            throws Exception {
        String path = BucketSnapshotsZNode.path(tableBucket);
        List<String> snapshotIdStrs = client.getChildren(path);
        List<Long> ids = new ArrayList<>(snapshotIdStrs.size());
        for (String snapshotIdStr : snapshotIdStrs) {
            ids.add(Long.parseLong(snapshotIdStr));
        }
        Collections.sort(ids);
        return ids;
    }
}
