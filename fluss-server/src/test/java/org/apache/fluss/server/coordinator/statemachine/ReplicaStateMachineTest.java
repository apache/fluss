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

package org.apache.fluss.server.coordinator.statemachine;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.server.coordinator.CoordinatorChannelManager;
import org.apache.fluss.server.coordinator.CoordinatorContext;
import org.apache.fluss.server.coordinator.CoordinatorRequestBatch;
import org.apache.fluss.server.coordinator.CoordinatorTestUtils;
import org.apache.fluss.server.coordinator.TestCoordinatorChannelManager;
import org.apache.fluss.server.coordinator.event.DeleteReplicaResponseReceivedEvent;
import org.apache.fluss.server.entity.DeleteReplicaResultForBucket;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.common.AllCallbackWrapper;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.NewReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OfflineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OnlineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionStarted;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getNotifyLeaderAndIsrRequestData;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/** Test for {@link ReplicaStateMachine} . */
class ReplicaStateMachineTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    // ZooKeeperClient#batchUpdateLeaderAndIsr commits at most this many buckets per transaction.
    private static final int MAX_BATCH_SIZE = 1024;
    private static final int BUCKET_COUNT = MAX_BATCH_SIZE + 76;

    private static ZooKeeperClient zookeeperClient;
    private static ZkEpoch zkEpoch;

    @BeforeAll
    static void baseBeforeAll() throws Exception {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("1");
    }

    @Test
    void testStartup() {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);

        // init coordinator server context with a table assignment
        TableBucket tableBucket = new TableBucket(1, 0);
        // bucket0 has two replicas, put them into context
        coordinatorContext.updateBucketReplicaAssignment(tableBucket, Arrays.asList(1, 2));
        // only server1 is alive
        coordinatorContext.setLiveTabletServers(createServers(new int[] {1}));

        // now, create the state machine with the context
        ReplicaStateMachine replicaStateMachine = createReplicaStateMachine(coordinatorContext);
        replicaStateMachine.startup();

        TableBucketReplica replica1 = new TableBucketReplica(tableBucket, 1);
        TableBucketReplica replica2 = new TableBucketReplica(tableBucket, 2);
        // replica1 should be online as the server is online
        // replica2 should be offline as the server is offline
        assertThat(coordinatorContext.getReplicaState(replica1)).isEqualTo(OnlineReplica);
        assertThat(coordinatorContext.getReplicaState(replica2)).isEqualTo(OfflineReplica);

        replicaStateMachine.shutdown();
    }

    @Test
    void testReplicaStateChange() {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        ReplicaStateMachine replicaStateMachine = createReplicaStateMachine(coordinatorContext);

        // test check valid replica state change
        long tableId = 1;
        TableBucket tableBucket = new TableBucket(tableId, 1);

        TableBucketReplica replica0 = new TableBucketReplica(tableBucket, 0);
        TableBucketReplica replica1 = new TableBucketReplica(tableBucket, 1);

        coordinatorContext.putReplicaState(replica0, ReplicaState.NonExistentReplica);
        coordinatorContext.putReplicaState(replica1, NewReplica);

        // replica0 is valid, replica1 is invalid
        Collection<TableBucketReplica> validReplicas =
                replicaStateMachine.checkValidReplicaStateChange(
                        Arrays.asList(replica0, replica1), OnlineReplica);
        assertThat(validReplicas).isEqualTo(Collections.singletonList(replica1));

        replicaStateMachine.handleStateChanges(Arrays.asList(replica0, replica1), OnlineReplica);
        // only replica1 is valid, and then replica1's state should be online
        assertThat(coordinatorContext.getReplicaState(replica0))
                .isEqualTo(ReplicaState.NonExistentReplica);
        assertThat(coordinatorContext.getReplicaState(replica1)).isEqualTo(OnlineReplica);
    }

    @Test
    void testDeleteReplicaStateChange() {
        Map<TableBucketReplica, Boolean> isReplicaDeleteSuccess = new HashMap<>();
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        coordinatorContext.setLiveTabletServers(
                CoordinatorTestUtils.createServers(Arrays.asList(0, 1)));
        // use a context that will return a gateway that always get success ack

        TestCoordinatorChannelManager testCoordinatorChannelManager =
                new TestCoordinatorChannelManager();
        ReplicaStateMachine replicaStateMachine =
                createReplicaStateMachine(
                        coordinatorContext, testCoordinatorChannelManager, isReplicaDeleteSuccess);
        CoordinatorTestUtils.makeSendLeaderAndStopRequestAlwaysSuccess(
                coordinatorContext, testCoordinatorChannelManager);

        long tableId = 1;
        TableBucket tableBucket1 = new TableBucket(tableId, 1);
        TableBucketReplica b1Replica0 = new TableBucketReplica(tableBucket1, 0);
        TableBucketReplica b1Replica1 = new TableBucketReplica(tableBucket1, 1);
        TableBucket tableBucket2 = new TableBucket(tableId, 2);
        TableBucketReplica b2Replica0 = new TableBucketReplica(tableBucket2, 0);
        TableBucketReplica b2Replica1 = new TableBucketReplica(tableBucket2, 1);
        List<TableBucketReplica> replicas =
                Arrays.asList(b1Replica0, b1Replica1, b2Replica0, b2Replica1);
        coordinatorContext.putBucketLeaderAndIsr(tableBucket1, new LeaderAndIsr(0, 0));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket2, new LeaderAndIsr(0, 0));

        toReplicaDeletionStartedState(replicaStateMachine, replicas);
        for (TableBucketReplica replica : isReplicaDeleteSuccess.keySet()) {
            assertThat(isReplicaDeleteSuccess.get(replica)).isTrue();
        }

        // now, we change a context that some gateway will return exception
        coordinatorContext = new CoordinatorContext(zkEpoch);
        coordinatorContext.setLiveTabletServers(
                CoordinatorTestUtils.createServers(Arrays.asList(0, 1)));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket1, new LeaderAndIsr(0, 0));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket2, new LeaderAndIsr(0, 0));

        // delete replica will fail for some gateway will return exception
        CoordinatorTestUtils.makeSendLeaderAndStopRequestFailContext(
                coordinatorContext,
                testCoordinatorChannelManager,
                new HashSet<>(Arrays.asList(0, 1)));

        isReplicaDeleteSuccess = new HashMap<>();
        replicaStateMachine =
                createReplicaStateMachine(
                        coordinatorContext, testCoordinatorChannelManager, isReplicaDeleteSuccess);

        // deletion should always fail
        toReplicaDeletionStartedState(replicaStateMachine, replicas);
        for (TableBucketReplica replica : replicas) {
            assertThat(isReplicaDeleteSuccess.get(replica)).isFalse();
        }
    }

    @Test
    void testOfflineReplicasShouldBeRemovedFromIsr() throws Exception {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        coordinatorContext.setLiveTabletServers(createServers(new int[] {0, 1, 2}));
        ReplicaStateMachine replicaStateMachine = createReplicaStateMachine(coordinatorContext);

        // put the replica to online
        long tableId = 123L;
        coordinatorContext.putTableInfo(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        coordinatorContext.putTablePath(tableId, DATA1_TABLE_PATH);
        TableBucket tableBucket = new TableBucket(tableId, 0);
        List<TableBucketReplica> replicas = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            TableBucketReplica replica = new TableBucketReplica(tableBucket, i);
            coordinatorContext.putReplicaState(replica, OnlineReplica);
            replicas.add(replica);
        }
        // put leader and isr
        LeaderAndIsr leaderAndIsr =
                new LeaderAndIsr(0, 0, Arrays.asList(0, 1, 2), Collections.emptyList(), 0, 0);
        zookeeperClient.registerLeaderAndIsr(
                tableBucket, leaderAndIsr, ZkVersion.MATCH_ANY_VERSION.getVersion());
        coordinatorContext.updateBucketReplicaAssignment(tableBucket, Arrays.asList(0, 1, 2));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);

        // set replica 0,1,2 to offline together. The result should be the same as offline one by
        // one.
        replicaStateMachine.handleStateChanges(replicas, OfflineReplica);
        leaderAndIsr = coordinatorContext.getBucketLeaderAndIsr(tableBucket).get();
        assertThat(leaderAndIsr)
                .isEqualTo(
                        new LeaderAndIsr(
                                LeaderAndIsr.NO_LEADER,
                                3,
                                Collections.singletonList(2),
                                Collections.emptyList(),
                                0,
                                3));
    }

    @Test
    void testOfflineReplicaShouldBeRemovedFromIsr() throws Exception {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        coordinatorContext.setLiveTabletServers(createServers(new int[] {0, 1, 2}));
        ReplicaStateMachine replicaStateMachine = createReplicaStateMachine(coordinatorContext);

        // put the replica to online
        long tableId = 1;
        coordinatorContext.putTableInfo(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        coordinatorContext.putTablePath(tableId, DATA1_TABLE_PATH);
        TableBucket tableBucket = new TableBucket(tableId, 0);
        for (int i = 0; i < 3; i++) {
            TableBucketReplica replica = new TableBucketReplica(tableBucket, i);
            coordinatorContext.putReplicaState(replica, OnlineReplica);
        }
        // put leader and isr
        LeaderAndIsr leaderAndIsr =
                new LeaderAndIsr(0, 0, Arrays.asList(0, 1, 2), Collections.emptyList(), 0, 0);
        zookeeperClient.registerLeaderAndIsr(
                tableBucket, leaderAndIsr, ZkVersion.MATCH_ANY_VERSION.getVersion());
        coordinatorContext.updateBucketReplicaAssignment(tableBucket, Arrays.asList(0, 1, 2));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);

        // set replica 1 to offline
        replicaStateMachine.handleStateChanges(
                Collections.singleton(new TableBucketReplica(tableBucket, 1)), OfflineReplica);
        leaderAndIsr = coordinatorContext.getBucketLeaderAndIsr(tableBucket).get();
        assertThat(leaderAndIsr)
                .isEqualTo(
                        new LeaderAndIsr(0, 0, Arrays.asList(0, 2), Collections.emptyList(), 0, 1));

        // set replica 2 to offline
        replicaStateMachine.handleStateChanges(
                Collections.singleton(new TableBucketReplica(tableBucket, 2)), OfflineReplica);
        leaderAndIsr = coordinatorContext.getBucketLeaderAndIsr(tableBucket).get();
        assertThat(leaderAndIsr)
                .isEqualTo(
                        new LeaderAndIsr(
                                0, 0, Collections.singletonList(0), Collections.emptyList(), 0, 2));

        // set replica 0 to offline, isr shouldn't be empty, leader should be NO_LEADER
        replicaStateMachine.handleStateChanges(
                Collections.singleton(new TableBucketReplica(tableBucket, 0)), OfflineReplica);
        leaderAndIsr = coordinatorContext.getBucketLeaderAndIsr(tableBucket).get();
        assertThat(leaderAndIsr)
                .isEqualTo(
                        new LeaderAndIsr(
                                LeaderAndIsr.NO_LEADER,
                                1,
                                Collections.singletonList(0),
                                Collections.emptyList(),
                                0,
                                3));
    }

    @Test
    void testFencedIsrRemovalIsNotSentToTabletServers() throws Exception {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        Map<TableBucket, LeaderAndIsr> sentLeaderAndIsrs = new ConcurrentHashMap<>();
        ReplicaStateMachine replicaStateMachine =
                createRecordingReplicaStateMachine(coordinatorContext, sentLeaderAndIsrs);
        TableBucket tableBucket = new TableBucket(2, 0);
        LeaderAndIsr leaderAndIsr = registerBucket(coordinatorContext, tableBucket, true);

        // a new coordinator takes over and fences this one; later tests use the new epoch
        zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("2");

        replicaStateMachine.handleStateChanges(
                Collections.singleton(new TableBucketReplica(tableBucket, 1)), OfflineReplica);

        assertThat(zookeeperClient.getLeaderAndIsr(tableBucket)).contains(leaderAndIsr);
        assertThat(coordinatorContext.getBucketLeaderAndIsr(tableBucket)).contains(leaderAndIsr);
        assertThat(sentLeaderAndIsrs).isEmpty();
    }

    @Test
    void testIsrRemovalKeepsBucketsWrittenBeforeAFailure() throws Exception {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        Map<TableBucket, LeaderAndIsr> sentLeaderAndIsrs = new ConcurrentHashMap<>();
        Set<TableBucket> buckets = new HashSet<>();
        Set<TableBucketReplica> replicas = new HashSet<>();
        for (int bucket = 0; bucket < BUCKET_COUNT; bucket++) {
            TableBucket tableBucket = new TableBucket(3, bucket);
            registerBucket(coordinatorContext, tableBucket, true);
            buckets.add(tableBucket);
            replicas.add(new TableBucketReplica(tableBucket, 1));
        }

        // The first ZooKeeper transaction commits and the second fails. The write of one bucket
        // in the second transaction also fails when it is retried on its own.
        AtomicReference<TableBucket> failedBucket = new AtomicReference<>();
        ZooKeeperClient failingClient =
                failingAfterFirstTransaction(
                        (rest, epochZkVersion) -> {
                            failedBucket.set(rest.keySet().iterator().next());
                            throw new IOException("second transaction failed");
                        });
        doAnswer(
                        invocation ->
                                invocation.getArgument(0).equals(failedBucket.get())
                                        ? failWrite()
                                        : invocation.callRealMethod())
                .when(failingClient)
                .updateLeaderAndIsr(any(), any(), anyInt());
        createRecordingReplicaStateMachine(coordinatorContext, sentLeaderAndIsrs, failingClient)
                .handleStateChanges(replicas, OfflineReplica);

        Set<TableBucket> written = new HashSet<>(buckets);
        written.remove(failedBucket.get());
        assertThat(sentLeaderAndIsrs).containsOnlyKeys(written);
        for (TableBucket tableBucket : buckets) {
            List<Integer> expectedIsr =
                    written.contains(tableBucket) ? Arrays.asList(0, 2) : Arrays.asList(0, 1, 2);
            assertThat(coordinatorContext.getBucketLeaderAndIsr(tableBucket).get().isr())
                    .isEqualTo(expectedIsr);
            assertThat(zookeeperClient.getLeaderAndIsr(tableBucket).get().isr())
                    .isEqualTo(expectedIsr);
        }
        assertThat(sentLeaderAndIsrs.values())
                .allMatch(sent -> sent.isr().equals(Arrays.asList(0, 2)));
    }

    @Test
    void testBucketsWrittenBeforeFencingAreSentByTheNextCoordinator() throws Exception {
        CoordinatorContext coordinatorContext = new CoordinatorContext(zkEpoch);
        Map<TableBucket, LeaderAndIsr> sentLeaderAndIsrs = new ConcurrentHashMap<>();
        Set<TableBucket> buckets = new HashSet<>();
        Set<TableBucketReplica> replicas = new HashSet<>();
        for (int bucket = 0; bucket < BUCKET_COUNT; bucket++) {
            TableBucket tableBucket = new TableBucket(4, bucket);
            registerBucket(coordinatorContext, tableBucket, true);
            buckets.add(tableBucket);
            replicas.add(new TableBucketReplica(tableBucket, 1));
        }

        // A new coordinator takes over after the first ZooKeeper transaction of the batch.
        ZooKeeperClient fencedClient =
                failingAfterFirstTransaction(
                        (rest, epochZkVersion) -> {
                            zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("2");
                            zookeeperClient.batchUpdateLeaderAndIsr(rest, epochZkVersion);
                        });
        createRecordingReplicaStateMachine(coordinatorContext, sentLeaderAndIsrs, fencedClient)
                .handleStateChanges(replicas, OfflineReplica);

        // The fenced coordinator neither caches nor sends the buckets that were written.
        assertThat(sentLeaderAndIsrs).isEmpty();
        Set<TableBucket> written = new HashSet<>();
        for (TableBucket tableBucket : buckets) {
            assertThat(coordinatorContext.getBucketLeaderAndIsr(tableBucket).get().isr())
                    .containsExactly(0, 1, 2);
            if (zookeeperClient.getLeaderAndIsr(tableBucket).get().isr().size() == 2) {
                written.add(tableBucket);
            }
        }
        assertThat(written).hasSize(MAX_BATCH_SIZE);

        // The next coordinator loads LeaderAndIsr from ZooKeeper and sends it when it starts.
        CoordinatorContext nextContext = new CoordinatorContext(zkEpoch);
        nextContext.setLiveTabletServers(createServers(new int[] {0, 1, 2}));
        putTable(nextContext, 4);
        Map<TableBucket, LeaderAndIsr> stored = zookeeperClient.getLeaderAndIsrs(buckets);
        for (TableBucket tableBucket : buckets) {
            nextContext.updateBucketReplicaAssignment(tableBucket, Arrays.asList(0, 1, 2));
            nextContext.putBucketLeaderAndIsr(tableBucket, stored.get(tableBucket));
        }
        Map<TableBucket, LeaderAndIsr> sentByNextCoordinator = new ConcurrentHashMap<>();
        createRecordingReplicaStateMachine(nextContext, sentByNextCoordinator).startup();

        assertThat(sentByNextCoordinator).containsOnlyKeys(buckets);
        for (TableBucket tableBucket : written) {
            assertThat(sentByNextCoordinator.get(tableBucket).isr()).containsExactly(0, 2);
            assertThat(sentByNextCoordinator.get(tableBucket).bucketEpoch())
                    .isEqualTo(stored.get(tableBucket).bucketEpoch());
        }
    }

    /** Runs the first ZooKeeper transaction of a batch update for real, then {@code second}. */
    private ZooKeeperClient failingAfterFirstTransaction(SecondTransaction second)
            throws Exception {
        ZooKeeperClient client = spy(zookeeperClient);
        doAnswer(
                        invocation -> {
                            Map<TableBucket, LeaderAndIsr> first = new LinkedHashMap<>();
                            Map<TableBucket, LeaderAndIsr> rest = new LinkedHashMap<>();
                            Map<TableBucket, LeaderAndIsr> batch = invocation.getArgument(0);
                            batch.forEach(
                                    (tableBucket, leaderAndIsr) ->
                                            (first.size() < MAX_BATCH_SIZE ? first : rest)
                                                    .put(tableBucket, leaderAndIsr));
                            int epochZkVersion = invocation.getArgument(1);
                            zookeeperClient.batchUpdateLeaderAndIsr(first, epochZkVersion);
                            second.run(rest, epochZkVersion);
                            return null;
                        })
                .when(client)
                .batchUpdateLeaderAndIsr(anyMap(), anyInt());
        return client;
    }

    private static Object failWrite() throws IOException {
        throw new IOException("write failed");
    }

    private interface SecondTransaction {
        void run(Map<TableBucket, LeaderAndIsr> rest, int epochZkVersion) throws Exception;
    }

    private ReplicaStateMachine createRecordingReplicaStateMachine(
            CoordinatorContext coordinatorContext,
            Map<TableBucket, LeaderAndIsr> sentLeaderAndIsrs) {
        return createRecordingReplicaStateMachine(
                coordinatorContext, sentLeaderAndIsrs, zookeeperClient);
    }

    private ReplicaStateMachine createRecordingReplicaStateMachine(
            CoordinatorContext coordinatorContext,
            Map<TableBucket, LeaderAndIsr> sentLeaderAndIsrs,
            ZooKeeperClient zooKeeperClient) {
        coordinatorContext.setLiveTabletServers(createServers(new int[] {0, 1, 2}));
        Map<Integer, TabletServerGateway> gateways = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            gateways.put(
                    i,
                    new TestTabletServerGateway(false, Collections.emptySet()) {
                        @Override
                        public CompletableFuture<NotifyLeaderAndIsrResponse> notifyLeaderAndIsr(
                                NotifyLeaderAndIsrRequest request) {
                            getNotifyLeaderAndIsrRequestData(request)
                                    .forEach(
                                            data ->
                                                    sentLeaderAndIsrs.put(
                                                            data.getTableBucket(),
                                                            data.getLeaderAndIsr()));
                            return super.notifyLeaderAndIsr(request);
                        }
                    });
        }
        return createReplicaStateMachine(
                coordinatorContext,
                new TestCoordinatorChannelManager(gateways),
                new HashMap<>(),
                zooKeeperClient);
    }

    private LeaderAndIsr registerBucket(
            CoordinatorContext coordinatorContext, TableBucket tableBucket, boolean inZooKeeper)
            throws Exception {
        putTable(coordinatorContext, tableBucket.getTableId());
        for (int i = 0; i < 3; i++) {
            coordinatorContext.putReplicaState(
                    new TableBucketReplica(tableBucket, i), OnlineReplica);
        }
        LeaderAndIsr leaderAndIsr =
                new LeaderAndIsr(0, 0, Arrays.asList(0, 1, 2), Collections.emptyList(), 0, 0);
        if (inZooKeeper) {
            zookeeperClient.registerLeaderAndIsr(
                    tableBucket, leaderAndIsr, ZkVersion.MATCH_ANY_VERSION.getVersion());
        }
        coordinatorContext.updateBucketReplicaAssignment(tableBucket, Arrays.asList(0, 1, 2));
        coordinatorContext.putBucketLeaderAndIsr(tableBucket, leaderAndIsr);
        return leaderAndIsr;
    }

    private void putTable(CoordinatorContext coordinatorContext, long tableId) {
        if (coordinatorContext.getTablePathById(tableId) == null) {
            coordinatorContext.putTableInfo(
                    TableInfo.of(
                            DATA1_TABLE_PATH,
                            tableId,
                            0,
                            DATA1_TABLE_DESCRIPTOR,
                            DEFAULT_REMOTE_DATA_DIR,
                            System.currentTimeMillis(),
                            System.currentTimeMillis()));
            coordinatorContext.putTablePath(tableId, DATA1_TABLE_PATH);
        }
    }

    private void toReplicaDeletionStartedState(
            ReplicaStateMachine replicaStateMachine, Collection<TableBucketReplica> replicas) {
        replicaStateMachine.handleStateChanges(replicas, NewReplica);
        replicaStateMachine.handleStateChanges(replicas, OfflineReplica);
        replicaStateMachine.handleStateChanges(replicas, ReplicaDeletionStarted);
    }

    private ReplicaStateMachine createReplicaStateMachine(CoordinatorContext coordinatorContext) {
        return new ReplicaStateMachine(
                coordinatorContext,
                new CoordinatorRequestBatch(
                        new CoordinatorChannelManager(
                                RpcClient.create(
                                        new Configuration(),
                                        TestingClientMetricGroup.newInstance()),
                                () -> 0,
                                new Configuration(),
                                TestingMetricGroups.COORDINATOR_METRICS),
                        (event) -> {
                            // do nothing
                        },
                        coordinatorContext,
                        ignored -> null),
                zookeeperClient);
    }

    private ReplicaStateMachine createReplicaStateMachine(
            CoordinatorContext coordinatorContext,
            TestCoordinatorChannelManager testCoordinatorChannelManager,
            Map<TableBucketReplica, Boolean> isReplicaDeleteSuccess) {
        return createReplicaStateMachine(
                coordinatorContext,
                testCoordinatorChannelManager,
                isReplicaDeleteSuccess,
                zookeeperClient);
    }

    private ReplicaStateMachine createReplicaStateMachine(
            CoordinatorContext coordinatorContext,
            TestCoordinatorChannelManager testCoordinatorChannelManager,
            Map<TableBucketReplica, Boolean> isReplicaDeleteSuccess,
            ZooKeeperClient zooKeeperClient) {
        return new ReplicaStateMachine(
                coordinatorContext,
                new CoordinatorRequestBatch(
                        testCoordinatorChannelManager,
                        (event) -> {
                            if (event instanceof DeleteReplicaResponseReceivedEvent) {
                                // get replica delete success or not from
                                // DeleteReplicaResponseReceivedEvent
                                DeleteReplicaResponseReceivedEvent
                                        deleteReplicaResponseReceivedEvent =
                                                (DeleteReplicaResponseReceivedEvent) event;
                                List<DeleteReplicaResultForBucket> deleteReplicaResultForBuckets =
                                        deleteReplicaResponseReceivedEvent
                                                .getDeleteReplicaResults();
                                for (DeleteReplicaResultForBucket deleteReplicaResultForBucket :
                                        deleteReplicaResultForBuckets) {
                                    // set replica delete success or not
                                    isReplicaDeleteSuccess.put(
                                            deleteReplicaResultForBucket.getTableBucketReplica(),
                                            deleteReplicaResultForBucket.succeeded());
                                }
                            }
                        },
                        coordinatorContext,
                        ignored -> null),
                zooKeeperClient);
    }

    private List<ServerInfo> createServers(int[] serverIds) {
        List<ServerInfo> servers = new ArrayList<>();
        for (int serverId : serverIds) {
            servers.add(
                    new ServerInfo(
                            serverId,
                            "RACK" + serverId,
                            Endpoint.fromListenersString("CLIENT://host:23"),
                            ServerType.TABLET_SERVER));
        }
        return servers;
    }
}
