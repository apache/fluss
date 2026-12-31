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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.server.coordinator.event.CoordinatorEvent;
import org.apache.fluss.server.coordinator.event.DeleteReplicaResponseReceivedEvent;
import org.apache.fluss.server.coordinator.event.ResumeDropEvent;
import org.apache.fluss.server.coordinator.event.TestingEventManager;
import org.apache.fluss.server.coordinator.remote.RemoteStorageCleaner;
import org.apache.fluss.server.coordinator.statemachine.ReplicaStateMachine;
import org.apache.fluss.server.coordinator.statemachine.TableBucketStateMachine;
import org.apache.fluss.server.entity.DeleteReplicaResultForBucket;
import org.apache.fluss.server.metadata.CoordinatorMetadataCache;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.utils.clock.SystemClock;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.coordinator.statemachine.BucketState.OnlineBucket;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OfflineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.OnlineReplica;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionIneligible;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionStarted;
import static org.apache.fluss.server.coordinator.statemachine.ReplicaState.ReplicaDeletionSuccessful;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link TableManager}. */
class TableManagerTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zookeeperClient;
    private static ZkEpoch zkEpoch;
    private static ExecutorService ioExecutor;

    private CoordinatorContext coordinatorContext;
    private ReplicaCapacityController replicaCapacityController;
    private TableManager tableManager;
    private TableLifecycleThrottler lifecycleThrottler;
    private TestingEventManager testingEventManager;
    private TestCoordinatorChannelManager testCoordinatorChannelManager;

    @BeforeAll
    static void baseBeforeAll() throws Exception {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        zkEpoch = zookeeperClient.fenceBecomeCoordinatorLeader("1");
        ioExecutor = Executors.newFixedThreadPool(1);
    }

    @BeforeEach
    void beforeEach() throws IOException {
        initTableManager();
    }

    @AfterEach
    void afterEach() {
        if (tableManager != null) {
            tableManager.shutdown();
        }
        if (lifecycleThrottler != null) {
            lifecycleThrottler.close();
        }
    }

    @AfterAll
    static void afterAll() {
        ioExecutor.shutdownNow();
    }

    private void initTableManager() {
        testingEventManager = new TestingEventManager();
        coordinatorContext = new CoordinatorContext(zkEpoch);
        replicaCapacityController =
                new ReplicaCapacityController(new Configuration(), new CoordinatorMetadataCache());
        testCoordinatorChannelManager = new TestCoordinatorChannelManager();
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, "/tmp/fluss/remote-data");
        CoordinatorRequestBatch coordinatorRequestBatch =
                new CoordinatorRequestBatch(
                        testCoordinatorChannelManager,
                        testingEventManager,
                        coordinatorContext,
                        ignored -> null);
        ReplicaStateMachine replicaStateMachine =
                new ReplicaStateMachine(
                        coordinatorContext, coordinatorRequestBatch, zookeeperClient);
        TableBucketStateMachine tableBucketStateMachine =
                new TableBucketStateMachine(
                        coordinatorContext, coordinatorRequestBatch, zookeeperClient);
        MetadataManager metadataManager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true));
        lifecycleThrottler =
                new TableLifecycleThrottler(
                        testingEventManager, SystemClock.getInstance(), new Configuration());
        tableManager =
                new TableManager(
                        metadataManager,
                        coordinatorContext,
                        replicaCapacityController,
                        replicaStateMachine,
                        tableBucketStateMachine,
                        new RemoteStorageCleaner(conf, ioExecutor),
                        ioExecutor,
                        lifecycleThrottler);
        tableManager.startup();

        coordinatorContext.setLiveTabletServers(
                CoordinatorTestUtils.createServers(Arrays.asList(0, 1, 2)));
        CoordinatorTestUtils.makeSendLeaderAndStopRequestAlwaysSuccess(
                coordinatorContext, testCoordinatorChannelManager);
    }

    @Test
    void testCreateTable() throws Exception {
        TableAssignment assignment =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(0, 1, 2))
                        .add(1, BucketAssignment.of(1, 2, 0))
                        .add(2, BucketAssignment.of(2, 1, 0))
                        .build();

        long tableId = DATA1_TABLE_ID;
        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        assertThat(coordinatorContext.getKvBucketCount()).isZero();
        assertThat(replicaCapacityController.getKvLeaderReplicaCount()).isZero();
        // all replica should be online
        checkReplicaOnline(tableId, null, assignment);
        // clear the assignment for the table
        zookeeperClient.deleteTableAssignment(tableId);
    }

    @Test
    void testDeleteTable() throws Exception {
        // first, create a table
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment = createAssignment();
        zookeeperClient.registerTableAssignment(tableId, assignment);

        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH_PK,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR_PK,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH_PK, tableId, assignment);
        assertThat(coordinatorContext.getKvBucketCount()).isEqualTo(assignment.getBuckets().size());
        assertThat(replicaCapacityController.getKvLeaderReplicaCount())
                .isEqualTo(assignment.getBuckets().size());

        // now, delete the created table
        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);
        assertThat(coordinatorContext.getKvBucketCount()).isZero();
        assertThat(replicaCapacityController.getKvLeaderReplicaCount()).isZero();

        // make sure the delete replica success events in event manager is equal to the expected
        checkReplicaDelete(tableId, null, assignment);

        // mark all replica as delete
        for (TableBucketReplica replica : getReplicas(tableId, assignment)) {
            coordinatorContext.putReplicaState(replica, ReplicaDeletionSuccessful);
        }

        // call method resumeDeletions, should delete the assignments from zk
        tableManager.resumeDeletions();
        // retry for async deletion of TableAssignment
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(zookeeperClient.getTableAssignment(tableId)).isEmpty());
        // the table will also be removed from coordinator context
        assertThat(coordinatorContext.getAllReplicasForTable(tableId)).isEmpty();
    }

    @Test
    void testResumeReplicaDeletionAfterTabletServerRestarts() throws Exception {
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment = createAssignment();
        zookeeperClient.registerTableAssignment(tableId, assignment);

        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        int offlineServerId = 0;
        coordinatorContext.removeLiveTabletServer(offlineServerId);

        Set<TableBucketReplica> allReplicas = getReplicas(tableId, assignment);
        Set<TableBucketReplica> replicasOnOfflineServer = new HashSet<>();
        Set<TableBucketReplica> replicasOnOnlineServers = new HashSet<>();
        for (TableBucketReplica replica : allReplicas) {
            if (replica.getReplica() == offlineServerId) {
                replicasOnOfflineServer.add(replica);
            } else {
                replicasOnOnlineServers.add(replica);
            }
        }
        replicasOnOfflineServer.forEach(
                replica -> coordinatorContext.putReplicaState(replica, OfflineReplica));
        // An offline replica on a live tablet server can still receive a delete request and must
        // not be treated as deletion ineligible.
        coordinatorContext.putReplicaState(
                replicasOnOnlineServers.iterator().next(), OfflineReplica);

        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);

        assertThat(replicasOnOfflineServer)
                .allSatisfy(
                        replica ->
                                assertThat(coordinatorContext.getReplicaState(replica))
                                        .isEqualTo(ReplicaDeletionIneligible));
        assertThat(replicasOnOnlineServers)
                .allSatisfy(
                        replica ->
                                assertThat(coordinatorContext.getReplicaState(replica))
                                        .isEqualTo(ReplicaDeletionStarted));
        assertThat(collectSuccessfullyDeletedReplicas()).isEqualTo(replicasOnOnlineServers);

        int failedDuringDeletionServerId = 1;
        Set<TableBucketReplica> replicasOnFailedDuringDeletionServer =
                replicasOnOnlineServers.stream()
                        .filter(replica -> replica.getReplica() == failedDuringDeletionServerId)
                        .collect(Collectors.toSet());
        coordinatorContext.removeLiveTabletServer(failedDuringDeletionServerId);
        tableManager.failReplicaDeletion(failedDuringDeletionServerId);
        assertThat(replicasOnFailedDuringDeletionServer)
                .allSatisfy(
                        replica ->
                                assertThat(coordinatorContext.getReplicaState(replica))
                                        .isEqualTo(ReplicaDeletionIneligible));

        coordinatorContext.addLiveTabletServer(
                CoordinatorTestUtils.createServers(
                                Collections.singletonList(failedDuringDeletionServerId))
                        .get(0));
        tableManager.resumeReplicaDeletion(failedDuringDeletionServerId);
        assertThat(replicasOnFailedDuringDeletionServer)
                .allSatisfy(
                        replica ->
                                assertThat(coordinatorContext.getReplicaState(replica))
                                        .isEqualTo(ReplicaDeletionStarted));

        coordinatorContext.addLiveTabletServer(
                CoordinatorTestUtils.createServers(Collections.singletonList(offlineServerId))
                        .get(0));
        tableManager.resumeReplicaDeletion(offlineServerId);

        assertThat(replicasOnOfflineServer)
                .allSatisfy(
                        replica ->
                                assertThat(coordinatorContext.getReplicaState(replica))
                                        .isEqualTo(ReplicaDeletionStarted));
        assertThat(collectSuccessfullyDeletedReplicas()).isEqualTo(allReplicas);

        zookeeperClient.deleteTableAssignment(tableId);
    }

    @Test
    void testResumeDeletionAfterRestart() throws Exception {
        // first, create a table
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment = createAssignment();
        zookeeperClient.registerTableAssignment(tableId, assignment);

        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        // now, delete the created table/partition
        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);

        // shutdown table manager
        tableManager.shutdown();

        // restart table manager, it should resume table delete
        // set coordinator context manually to make sure the followup delete can success
        List<ServerInfo> serverInfos = CoordinatorTestUtils.createServers(Arrays.asList(0, 1, 2));
        // set live tablet servers
        coordinatorContext.setLiveTabletServers(serverInfos);
        CoordinatorTestUtils.makeSendLeaderAndStopRequestAlwaysSuccess(
                coordinatorContext, testCoordinatorChannelManager);

        // update assignment to coordinator context
        for (int bucketId : assignment.getBuckets()) {
            TableBucket tableBucket = new TableBucket(tableId, bucketId);
            List<Integer> replicas = assignment.getBucketAssignment(bucketId).getReplicas();
            coordinatorContext.updateBucketReplicaAssignment(tableBucket, replicas);
        }
        // queue table deletion
        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));

        // start table manager, should resume table deletion
        tableManager.startup();
        // TableLifecycleThrottler defers resume actions to the coordinator event thread by
        // enqueuing ResumeDropEvent; the unit test has no real event loop so dispatch them inline.
        dispatchResumeDropEvents();

        checkReplicaDelete(tableId, null, assignment);
    }

    @Test
    void testCreateAndDropPartition() throws Exception {
        // create a table
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment = TableAssignment.builder().build();
        zookeeperClient.registerTableAssignment(tableId, assignment);

        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        PartitionAssignment partitionAssignment =
                new PartitionAssignment(tableId, createAssignment().getBucketAssignments());
        String partitionName = "2024";
        long partitionId = zookeeperClient.getPartitionIdAndIncrement();
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                partitionId,
                partitionName,
                partitionAssignment,
                DEFAULT_REMOTE_DATA_DIR,
                DATA1_TABLE_PATH,
                tableId,
                partitionAssignment.getBucketAssignments().size());

        // create partition
        PartitionInfo partitionInfo =
                new PartitionInfo(
                        partitionId,
                        ResolvedPartitionSpec.fromPartitionName(
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR.getPartitionKeys(),
                                partitionName),
                        DEFAULT_REMOTE_DATA_DIR,
                        partitionAssignment.getBucketAssignments().size());
        tableManager.onCreateNewPartition(
                DATA1_TABLE_PATH, tableId, partitionInfo, partitionAssignment);

        // all replicas should be online
        checkReplicaOnline(tableId, partitionId, partitionAssignment);

        // drop partition
        // all replicas should be deleted
        coordinatorContext.queuePartitionDeletion(
                Collections.singleton(new TablePartition(tableId, partitionId)));
        tableManager.onDeletePartition(tableId, partitionId);
        checkReplicaDelete(tableId, partitionId, partitionAssignment);

        // mark all replica as delete
        for (TableBucketReplica replica : getReplicas(tableId, partitionId, partitionAssignment)) {
            coordinatorContext.putReplicaState(replica, ReplicaDeletionSuccessful);
        }

        // call method resumeDeletions, should delete the assignments from zk
        tableManager.resumeDeletions();
        // retry for async deletion of PartitionAssignment
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(zookeeperClient.getPartitionAssignment(partitionId)).isEmpty());
        // the partition will also be removed from coordinator context
        assertThat(coordinatorContext.getAllReplicasForPartition(tableId, partitionId)).isEmpty();
    }

    @Test
    void testDeferThrottlerWhenLiveReplicasFinishAndOfflineReplicaRemains() throws Exception {
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment = createAssignment();
        zookeeperClient.registerTableAssignment(tableId, assignment);
        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        // Take server 0 offline before deletion starts.
        int offlineServerId = 0;
        coordinatorContext.removeLiveTabletServer(offlineServerId);

        // Queue tableId and a second pending drop through the throttler.
        lifecycleThrottler.submitTableDropForResume(tableId);
        lifecycleThrottler.submitPartitionDrop(999L, 888L, "p888");
        assertThat(lifecycleThrottler.getInflightCount()).isOne();
        assertThat(lifecycleThrottler.getPendingDropCount()).isOne();

        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);

        // While live replicas on servers 1 and 2 are still ReplicaDeletionStarted, the throttler
        // slot stays occupied.
        assertThat(lifecycleThrottler.getInflightCount()).isOne();
        assertThat(lifecycleThrottler.getPendingDropCount()).isOne();

        // Mark live replicas as ReplicaDeletionSuccessful; only server 0 remains
        // ReplicaDeletionIneligible.
        for (TableBucketReplica replica : getReplicas(tableId, assignment)) {
            if (replica.getReplica() != offlineServerId) {
                coordinatorContext.putReplicaState(replica, ReplicaDeletionSuccessful);
            }
        }
        tableManager.resumeDeletions();

        // Throttler slot is immediately released and the queued drop (999, 888) is admitted.
        assertThat(lifecycleThrottler.getPendingDropCount()).isZero();
        assertThat(lifecycleThrottler.getInflightCount()).isOne();
        // Table deletion remains tracked in coordinatorContext so it completes when server 0
        // returns.
        assertThat(coordinatorContext.isTableQueuedForDeletion(tableId)).isTrue();
        zookeeperClient.deleteTableAssignment(tableId);
    }

    @Test
    void testDeferThrottlerImmediatelyWhenAllReplicasOnOfflineServers() throws Exception {
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        zookeeperClient.registerTableAssignment(tableId, assignment);
        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        // All replicas of this table live on server 0, which goes offline.
        coordinatorContext.removeLiveTabletServer(0);

        lifecycleThrottler.submitTableDropForResume(tableId);
        lifecycleThrottler.submitPartitionDrop(999L, 889L, "p889");
        assertThat(lifecycleThrottler.getPendingDropCount()).isOne();

        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);

        // No live RPC can be sent, so onDeleteTable must immediately defer and admit (999, 889).
        assertThat(lifecycleThrottler.getPendingDropCount()).isZero();
        assertThat(lifecycleThrottler.getInflightCount()).isOne();
        zookeeperClient.deleteTableAssignment(tableId);
    }

    @Test
    void testDeferThrottlerWhenLastLiveServerDiesMidDeletion() throws Exception {
        long tableId = zookeeperClient.getTableIdAndIncrement();
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0, 1)).build();
        zookeeperClient.registerTableAssignment(tableId, assignment);
        coordinatorContext.registerTable(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        tableId,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis()));
        tableManager.onCreateNewTable(DATA1_TABLE_PATH, tableId, assignment);

        lifecycleThrottler.submitTableDropForResume(tableId);
        lifecycleThrottler.submitPartitionDrop(999L, 890L, "p890");
        assertThat(lifecycleThrottler.getPendingDropCount()).isOne();

        coordinatorContext.queueTableDeletion(Collections.singleton(tableId));
        tableManager.onDeleteTable(tableId);

        // Server 1 completes deletion; server 0 then dies while its replica is still
        // ReplicaDeletionStarted.
        coordinatorContext.putReplicaState(
                new TableBucketReplica(new TableBucket(tableId, 0), 1), ReplicaDeletionSuccessful);
        coordinatorContext.removeLiveTabletServer(0);
        tableManager.failReplicaDeletion(0);

        // failReplicaDeletion leaves no active RPCs, so the throttler slot must be released
        // immediately.
        assertThat(lifecycleThrottler.getPendingDropCount()).isZero();
        assertThat(lifecycleThrottler.getInflightCount()).isOne();
        zookeeperClient.deleteTableAssignment(tableId);
    }

    private TableAssignment createAssignment() {
        return TableAssignment.builder()
                .add(0, BucketAssignment.of(0, 1, 2))
                .add(1, BucketAssignment.of(1, 2, 0))
                .add(2, BucketAssignment.of(2, 1, 0))
                .build();
    }

    private void checkReplicaOnline(
            long tableId, @Nullable Long partitionId, TableAssignment tableAssignment)
            throws Exception {
        for (Map.Entry<Integer, BucketAssignment> entry :
                tableAssignment.getBucketAssignments().entrySet()) {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, entry.getKey());
            List<Integer> replicas = entry.getValue().getReplicas();
            assertThat(coordinatorContext.getBucketState(tableBucket)).isEqualTo(OnlineBucket);
            // check the leader/epoch of each bucket
            CoordinatorTestUtils.checkLeaderAndIsr(
                    zookeeperClient, tableBucket, 0, replicas.get(0));
            for (int replica : replicas) {
                TableBucketReplica tableBucketReplica =
                        new TableBucketReplica(tableBucket, replica);
                assertThat(coordinatorContext.getReplicaState(tableBucketReplica))
                        .isEqualTo(OnlineReplica);
            }
        }
    }

    private void checkReplicaDelete(
            long tableId, @Nullable Long partitionId, TableAssignment assignment) {
        // get all the expected delete success replicas
        Set<TableBucketReplica> expectedDeleteTableBucketReplicas = new HashSet<>();
        for (int bucketId : assignment.getBuckets()) {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucketId);
            List<Integer> replicas = assignment.getBucketAssignment(bucketId).getReplicas();
            for (int replica : replicas) {
                expectedDeleteTableBucketReplicas.add(new TableBucketReplica(tableBucket, replica));
            }
        }
        assertThat(collectSuccessfullyDeletedReplicas())
                .isEqualTo(expectedDeleteTableBucketReplicas);
    }

    private Set<TableBucketReplica> getReplicas(long tableId, TableAssignment assignment) {
        return getReplicas(tableId, null, assignment);
    }

    private Set<TableBucketReplica> getReplicas(
            long tableId, Long partitionId, TableAssignment assignment) {
        Set<TableBucketReplica> tableBucketReplicas = new HashSet<>();
        for (int bucketId : assignment.getBuckets()) {
            TableBucket tableBucket = new TableBucket(tableId, partitionId, bucketId);
            List<Integer> replicas = assignment.getBucketAssignment(bucketId).getReplicas();
            for (int replica : replicas) {
                tableBucketReplicas.add(new TableBucketReplica(tableBucket, replica));
            }
        }
        return tableBucketReplicas;
    }

    private Set<DeleteReplicaResponseReceivedEvent> collectDeleteReplicaSuccessEvents() {
        Set<DeleteReplicaResponseReceivedEvent> deleteReplicaResponseReceivedEvent =
                new HashSet<>();
        for (CoordinatorEvent coordinatorEvent : testingEventManager.getEvents()) {
            if (coordinatorEvent instanceof DeleteReplicaResponseReceivedEvent) {
                deleteReplicaResponseReceivedEvent.add(
                        (DeleteReplicaResponseReceivedEvent) coordinatorEvent);
            }
        }
        return deleteReplicaResponseReceivedEvent;
    }

    private Set<TableBucketReplica> collectSuccessfullyDeletedReplicas() {
        Set<TableBucketReplica> deletedReplicas = new HashSet<>();
        for (DeleteReplicaResponseReceivedEvent event : collectDeleteReplicaSuccessEvents()) {
            for (DeleteReplicaResultForBucket result : event.getDeleteReplicaResults()) {
                if (result.succeeded()) {
                    deletedReplicas.add(result.getTableBucketReplica());
                }
            }
        }
        return deletedReplicas;
    }

    /**
     * Drives every {@link ResumeDropEvent} currently in the testing event manager. Mirrors the
     * dispatch logic of {@code CoordinatorEventProcessor#process(CoordinatorEvent)} so unit tests
     * can trigger the deferred resume reconciliation without spinning up the real event loop.
     */
    private void dispatchResumeDropEvents() {
        for (CoordinatorEvent event : testingEventManager.getEvents()) {
            if (event instanceof ResumeDropEvent) {
                ResumeDropEvent resumeEvent = (ResumeDropEvent) event;
                if (resumeEvent.getPartitionId() == null) {
                    tableManager.onDeleteTable(resumeEvent.getTableId());
                } else {
                    tableManager.onDeletePartition(
                            resumeEvent.getTableId(), resumeEvent.getPartitionId());
                }
            }
        }
    }
}
