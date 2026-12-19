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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.fetcher.InitialFetchStatus;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.ByteArraySlice;

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexBatch;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.progressKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.putIndexRequest;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.registerIndex;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies PutIndex durability and deduplication across RF=3 WAL and snapshot promotion. */
public class PutIndexRecoveryITCase {
    @RegisterExtension
    static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3)
                                    .set(
                                            ConfigOptions.LOG_SEGMENT_FILE_SIZE,
                                            MemorySize.parse("100b"))
                                    .set(
                                            ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION,
                                            Duration.ofSeconds(1))
                                    .set(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS, 1)
                                    .set(
                                            ConfigOptions.LOG_REPLICA_MAX_LAG_TIME,
                                            Duration.ofSeconds(5))
                                    .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1)))
                    .build();

    private final TablePath tablePath = new TestTableNames().tablePath("test_db", "index_recovery");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPromotionPreservesDeleteAndProgress(boolean snapshot) throws Exception {
        TableAssignment buckets =
                TableAssignment.builder().add(0, BucketAssignment.of(0, 1, 2)).build();
        IndexTableInfo indexTable =
                registerIndex(
                        FLUSS_CLUSTER_EXTENSION.getMetadataManager(),
                        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                        tablePath,
                        FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                        buckets,
                        false);
        TableBucket targetBucket = new TableBucket(indexTable.getTableId(), 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(targetBucket);
        LeaderAndIsr initial = FLUSS_CLUSTER_EXTENSION.waitLeaderAndIsrReady(targetBucket);
        assertThat(initial.isr()).hasSize(3);
        Replica leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(targetBucket);
        if (snapshot) {
            recoverFromSnapshot(indexTable, targetBucket, initial, leader);
            return;
        }
        BinaryRow row = compactedRow(indexTable.getRowType(), new Object[] {7, 1});
        byte[] key = indexKey(indexTable, row);
        byte[] insert = indexBatch(key, row);
        put(indexTable, targetBucket, 5, insert);
        long firstEnd = leader.getLocalLogEndOffset();
        assertThat(leader.getLogHighWatermark()).isEqualTo(firstEnd);
        byte[] delete = indexBatch(key, null);
        put(indexTable, targetBucket, 6, delete);
        put(indexTable, targetBucket, 7, delete);
        long logEndOffset = leader.getLocalLogEndOffset();
        assertThat(leader.getLogHighWatermark()).isEqualTo(logEndOffset);
        assertThat(
                        FLUSS_CLUSTER_EXTENSION
                                .getZooKeeperClient()
                                .getTableBucketLatestSnapshot(targetBucket))
                .isEmpty();
        int stoppedServer = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket);
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(stoppedServer);
        try {
            waitUntil(
                    () -> FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket) != stoppedServer,
                    Duration.ofMinutes(1),
                    "index leader promotion");
            Replica promoted = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(targetBucket);
            KvTablet kvTablet = promoted.getKvTablet();
            assertProgress(kvTablet, 7L);
            byte[] physicalKey = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key);
            assertThat(kvTablet.getRocksDBKv().get(physicalKey)).isNull();
            put(indexTable, targetBucket, 5, insert);
            assertThat(promoted.getLocalLogEndOffset()).isEqualTo(logEndOffset);
            assertThat(kvTablet.lookupPhysicalKey(physicalKey).isPresent()).isFalse();
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(stoppedServer);
            FLUSS_CLUSTER_EXTENSION.waitUntilReplicaExpandToIsr(targetBucket, stoppedServer);
        }
    }

    private static void recoverFromSnapshot(
            IndexTableInfo indexTable,
            TableBucket targetBucket,
            LeaderAndIsr initial,
            Replica leader)
            throws Exception {
        FlussClusterExtension cluster = FLUSS_CLUSTER_EXTENSION;
        int followerToPromote =
                initial.isr().stream()
                        .filter(id -> id != initial.leader())
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        ReplicaManager manager = cluster.getTabletServerById(followerToPromote).getReplicaManager();
        Replica follower = manager.getReplicaOrException(targetBucket);
        BinaryRow before = compactedRow(indexTable.getRowType(), new Object[] {7, 1});
        BinaryRow after = compactedRow(indexTable.getRowType(), new Object[] {8, 1});
        BinaryRow deleted = compactedRow(indexTable.getRowType(), new Object[] {7, 2});
        BinaryRow inserted = compactedRow(indexTable.getRowType(), new Object[] {7, 3});
        BinaryRow retained = compactedRow(indexTable.getRowType(), new Object[] {7, 4});
        byte[] oldKey = indexKey(indexTable, before);
        byte[] newKey = indexKey(indexTable, after);
        byte[] k2 = indexKey(indexTable, deleted);
        byte[] k3 = indexKey(indexTable, inserted);
        byte[] k4 = indexKey(indexTable, retained);
        long expectedFence = 7L;
        LogTablet leaderLog = leader.getLogTablet();
        manager.getReplicaFetcherManager()
                .removeFetcherForBuckets(Collections.singleton(targetBucket));
        long pausedFollowerOffset = follower.getLocalLogEndOffset();
        long kvSnapshotOffset;
        try {
            put(indexTable, targetBucket, 1, indexBatch(k4, retained));
            put(indexTable, targetBucket, 2, indexBatch(oldKey, before));
            put(indexTable, targetBucket, 3, indexBatch(k2, deleted));
            kvSnapshotOffset = cluster.triggerAndWaitSnapshot(targetBucket).getLogOffset();
            assertThat(kvSnapshotOffset)
                    .isGreaterThan(pausedFollowerOffset)
                    .isEqualTo(leader.getLocalLogEndOffset());
            leaderLog.roll(Optional.empty());
            put(indexTable, targetBucket, 4, indexBatch(oldKey, null));
            put(indexTable, targetBucket, 5, indexBatch(newKey, after));
            leaderLog.roll(Optional.empty());
            put(indexTable, targetBucket, 6, indexBatch(k2, null));
            leaderLog.roll(Optional.empty());
            put(indexTable, targetBucket, expectedFence, indexBatch(k3, inserted));
            leaderLog.roll(Optional.empty());
            cluster.waitUntilSomeLogSegmentsCopyToRemote(targetBucket);
            waitUntil(
                    () ->
                            leaderLog.canFetchFromRemoteLog(pausedFollowerOffset)
                                    && leaderLog.localLogStartOffset() > pausedFollowerOffset,
                    Duration.ofMinutes(2),
                    "tier and evict WAL at the paused follower offset");
        } finally {
            manager.getReplicaFetcherManager()
                    .addFetcherForBuckets(
                            Collections.singletonMap(
                                    targetBucket,
                                    new InitialFetchStatus(
                                            indexTable.getTableId(),
                                            indexTable.getTablePath(),
                                            initial.leader(),
                                            pausedFollowerOffset)));
        }
        cluster.waitUntilReplicaExpandToIsr(targetBucket, followerToPromote);
        Replica recoveredReplica =
                cluster.waitAndGetFollowerReplica(targetBucket, followerToPromote);
        assertThat(recoveredReplica.getLogTablet().localLogStartOffset())
                .isGreaterThan(pausedFollowerOffset);
        long end = leader.getLocalLogEndOffset();
        assertThat(recoveredReplica.getLocalLogEndOffset()).isEqualTo(end);
        int otherFollower =
                initial.isr().stream()
                        .filter(id -> id != initial.leader() && id != followerToPromote)
                        .findFirst()
                        .orElseThrow(AssertionError::new);
        try {
            cluster.stopTabletServer(otherFollower);
            cluster.stopTabletServer(initial.leader());
            waitUntil(
                    () ->
                            cluster.waitAndGetLeader(targetBucket) == followerToPromote
                                    && recoveredReplica.isLeader(),
                    Duration.ofMinutes(1),
                    "promote recovered index follower");
            byte[] physicalK3 = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, k3);
            List<ByteArraySlice> values =
                    recoveredReplica.lookups(
                            Arrays.asList(
                                    KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, k4),
                                    KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, oldKey),
                                    KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, newKey),
                                    KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, k2),
                                    physicalK3));
            assertThat(values.get(0)).isNotNull();
            assertThat(values.get(1)).isNull();
            assertThat(values.get(2)).isNotNull();
            assertThat(values.get(3)).isNull();
            assertThat(values.get(4)).isNotNull();
            byte[] original = values.get(4).toByteArray();
            assertProgress(recoveredReplica.getKvTablet(), expectedFence);
            assertThat(recoveredReplica.getLocalLogEndOffset()).isEqualTo(end);
            put(indexTable, followerToPromote, expectedFence, indexBatch(k3, null));
            assertThat(recoveredReplica.getLocalLogEndOffset()).isEqualTo(end);
            assertThat(
                            recoveredReplica
                                    .lookups(Collections.singletonList(physicalK3))
                                    .get(0)
                                    .toByteArray())
                    .isEqualTo(original);
        } finally {
            cluster.startTabletServer(initial.leader());
            cluster.startTabletServer(otherFollower);
            cluster.waitUntilReplicaExpandToIsr(targetBucket, initial.leader());
            cluster.waitUntilReplicaExpandToIsr(targetBucket, otherFollower);
        }
    }

    private static void assertProgress(KvTablet tablet, long expectedFence) throws Exception {
        SystemKvCodec codec = new SystemKvCodec(KvValueLayout.PLAIN);
        byte[] key = progressKey(codec, SystemKvCodec.NO_PARTITION_ID);
        byte[] progress = tablet.getRocksDBKv().get(key);
        assertThat(
                        codec.decodeValue(KvNamespace.INDEX_PROGRESS, key, progress)
                                .getLong(SystemKvCodec.INDEX_PROGRESS_OFFSET_FIELD_INDEX))
                .isEqualTo(expectedFence);
    }

    private static void put(
            IndexTableInfo indexTable, TableBucket targetBucket, long offset, byte[] payload)
            throws Exception {
        put(indexTable, FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket), offset, payload);
    }

    private static void put(IndexTableInfo indexTable, int server, long offset, byte[] payload)
            throws Exception {
        PutIndexRequest request =
                putIndexRequest(
                        indexTable.getMainTableId(), indexTable.getTableId(), offset, payload);
        PutIndexResponse response =
                FLUSS_CLUSTER_EXTENSION
                        .newTabletServerClientForNode(server)
                        .putIndex(request)
                        .get(60, TimeUnit.SECONDS);
        assertThat(response.getBucketsRespsCount()).isOne();
        assertThat(response.getBucketsRespAt(0).hasErrorCode()).as(response.toString()).isFalse();
    }
}
