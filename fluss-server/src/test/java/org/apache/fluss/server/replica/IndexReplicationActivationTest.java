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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.entity.StopReplicaResultForBucket;
import org.apache.fluss.server.index.IndexReplicationManager;
import org.apache.fluss.server.index.IndexReplicator;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/** Tests index registration checks during source leader activation. */
class IndexReplicationActivationTest extends ReplicaTestBase {

    private static final TableBucket SOURCE = new TableBucket(INDEXED_ID, 0);
    private static final TableBucket TARGET = new TableBucket(INDEX_ID, 0);
    private static final TableBucket SECOND_TARGET = new TableBucket(INDEX_ID, 1);

    private RegistrationClient client;

    @Override
    protected Configuration getServerConf() {
        return super.getServerConf()
                .set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
    }

    @Override
    protected ReplicaManager buildReplicaManager(CoordinatorGateway gateway) throws Exception {
        client = new RegistrationClient();
        return buildReplicaManager(gateway, client);
    }

    @Test
    void testCreationSharesRegistrationsButActivationReloadsEachIndexBucket() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        List<NotifyLeaderAndIsrData> batch =
                Arrays.asList(leader(SOURCE), leader(TARGET), leader(SECOND_TARGET));
        assertBatchSucceeds(batch);
        // One shared creation read, then one owner read per KV recovery.
        assertThat(client.tableReads).isEqualTo(4);
        assertThat(client.batchReads).isEqualTo(2);
        assertThat(client.indexReads).isEqualTo(2);
        assertIsrUpdateDoesNotReadMetadata(batch);
    }

    @Test
    void testSourceRequiresAllRegistrationsAtActivation() throws Exception {
        registerTwoIndexes();
        // Lose a sibling registration between creation and activation.
        client.missingOnRead = 2;
        client.missingIndex = "by_b_a";
        assertThat(notifyReplicas(Arrays.asList(leader(SOURCE), leader(TARGET))))
                .extracting(r -> r.getTableBucket(), r -> r.getErrorCode())
                .containsExactlyInAnyOrder(
                        tuple(SOURCE, Errors.LEADER_NOT_AVAILABLE_EXCEPTION.code()),
                        tuple(TARGET, Errors.NONE.code()));
        Replica replica = replica(SOURCE);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getKvTablet()).isNull();
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
        assertThat(replica(TARGET).isLeader()).isTrue();
        assertThat(client.tableReads).isEqualTo(2);
        assertBatchSucceeds(Collections.singletonList(leader(SOURCE)));
        assertThat(replica.isLeader()).isTrue();
    }

    private void registerTwoIndexes() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .fromSchema(indexedSchema(IndexVisibility.SYNC))
                        .index(
                                "by_b_a",
                                IndexType.SECONDARY,
                                Arrays.asList("b", "a"),
                                IndexVisibility.SYNC,
                                null)
                        .build();
        registerIndexedTable(
                zkClient, INDEXED_PATH, INDEXED_ID, schema, remoteDataDir, TABLET_SERVER_ID);
    }

    @Test
    void testReadersExitWhileSenderShutdownIsBlocked() throws Exception {
        Configuration config =
                new Configuration(conf)
                        .set(ConfigOptions.INDEX_REPLICATION_READER_THREADS, 1)
                        .set(ConfigOptions.INDEX_REPLICATION_SENDER_THREADS, 1);
        ThreadGroup group = new ThreadGroup("index-shutdown");
        FutureTask<IndexReplicationManager> start =
                new FutureTask<>(
                        () ->
                                new IndexReplicationManager(
                                        config,
                                        serverMetadataCache,
                                        rpcClient,
                                        remoteLogManager,
                                        Runnable::run,
                                        TestingMetricGroups.TABLET_SERVER_METRICS,
                                        manualClock,
                                        error -> {
                                            throw new AssertionError(error);
                                        }));
        new Thread(group, start).start();
        try (IndexReplicationManager manager = start.get(5, TimeUnit.SECONDS)) {
            Thread[] threads = new Thread[3];
            group.enumerate(threads);
            Thread reader = findWorker(threads, "index-replicator-0");
            Thread sender = findWorker(threads, "index-sender-0");
            CompletableFuture<Void> closing;
            // ShutdownableThread.initiateShutdown synchronizes on the worker.
            synchronized (sender) {
                closing = CompletableFuture.runAsync(manager::close);
                reader.join(5000);
                assertThat(reader.isAlive()).isFalse();
                assertThat(closing).isNotDone();
            }
            closing.get(5, TimeUnit.SECONDS);
        }
    }

    private static Thread findWorker(Thread[] threads, String name) {
        return Arrays.stream(threads)
                .filter(thread -> thread != null && name.equals(thread.getName()))
                .findFirst()
                .orElseThrow(AssertionError::new);
    }

    @Test
    void testFailedStartRemovesOnlyItsOwnSources() throws Exception {
        registerTwoIndexes();
        assertBatchSucceeds(Collections.singletonList(leader(SOURCE)));
        Replica replica = replica(SOURCE);
        replica.stopIndexReplication();
        TableMetricGroup metrics = spy(replica.tableMetrics());
        Map<String, IndexTableInfo> tables =
                new ReplicaTableInfoLoader(client).getOrLoadIndexes(replica.getTableInfo());
        try (IndexReplicationManager manager =
                new IndexReplicationManager(
                        conf,
                        serverMetadataCache,
                        rpcClient,
                        remoteLogManager,
                        Runnable::run,
                        metrics.getServerMetricGroup(),
                        manualClock,
                        error -> {
                            throw new AssertionError(error);
                        })) {
            doThrow(new IllegalStateException("second index"))
                    .doCallRealMethod()
                    .when(metrics)
                    .addIndexReplicationSource(
                            eq(replica.getTableInfo().getSchema().getIndexes().get(1)),
                            any(),
                            any(),
                            anyLong());
            Supplier<IndexReplicator> start =
                    () ->
                            manager.startReplication(
                                    replica.getTableInfo(),
                                    replica.getLogTablet(),
                                    replica.getSchemaGetter(),
                                    0,
                                    tables,
                                    (sync, all) -> {},
                                    metrics);
            assertThatThrownBy(start::get).hasMessage("second index");
            assertThat(metrics.getIndexReplicationMetricGroup("by_b")).isNull();

            IndexReplicator source = start.get();
            assertThatThrownBy(start::get).hasMessageContaining("Source already registered");
            assertThat(metrics.getIndexReplicationMetricGroup("by_b")).isNotNull();
            CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
            source.close();
            closing.get(5, TimeUnit.SECONDS);
            assertThat(metrics.getIndexReplicationMetricGroup("by_b")).isNull();
            assertThat(metrics.getIndexReplicationMetricGroup("by_b_a")).isNull();
            start.get().close();
        }
    }

    @Test
    void testFailedIndexCreationDoesNotBlockSourceOrNextBatch() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        client.failBatchRead = 1;
        makeLeaderAndFollower(Arrays.asList(leader(TARGET), leader(SECOND_TARGET), leader(SOURCE)));
        assertThat(replicaManager.getReplica(TARGET))
                .isInstanceOf(ReplicaManager.NoneReplica.class);
        assertThat(replicaManager.getReplica(SECOND_TARGET))
                .isInstanceOf(ReplicaManager.NoneReplica.class);
        assertThat(replica(SOURCE).isLeader()).isTrue();
        assertBatchSucceeds(Arrays.asList(leader(TARGET), leader(SECOND_TARGET)));
        assertThat(replica(TARGET).isLeader()).isTrue();
        assertThat(replica(SECOND_TARGET).isLeader()).isTrue();
    }

    @Test
    void testIndexRecoveryRejectsReplacedIndexAndRetriesTransientFailure() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        client.replaceIndexAfterFirstRead = true;
        makeLeaderAndFollower(Arrays.asList(leader(TARGET), leader(SECOND_TARGET)));
        assertThat(replica(TARGET).isLeader()).isTrue();
        Replica second = replica(SECOND_TARGET);
        assertThat(second.isLeader()).isFalse();
        assertThat(second.getKvTablet()).isNull();

        client.replaceIndexAfterFirstRead = false;
        int reads = client.indexReads;
        client.failIndexRead = reads + 1;
        assertBatchSucceeds(Collections.singletonList(leader(SECOND_TARGET)));
        assertThat(second.isLeader()).isTrue();
        assertThat(client.indexReads - reads).isEqualTo(2);
    }

    @Test
    void testRegistrationFailureIsSharedOnlyWithinOneTableAndBatch() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        TableBucket second = new TableBucket(INDEXED_ID, 1);
        TableBucket plain = new TableBucket(DATA1_TABLE_ID, 0);
        List<NotifyLeaderAndIsrData> batch =
                Arrays.asList(
                        leader(SOURCE),
                        leader(second),
                        notification(DATA1_PHYSICAL_TABLE_PATH, plain, TABLET_SERVER_ID));

        client.failBatchRead = 1;
        assertThat(notifyReplicas(batch))
                .extracting(r -> r.getTableBucket(), r -> r.succeeded())
                .containsExactlyInAnyOrder(
                        tuple(SOURCE, false), tuple(second, false), tuple(plain, true));
        assertThat(client.batchReads).isOne();
        Replica replica = replica(SOURCE);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getKvTablet()).isNull();

        assertBatchSucceeds(batch);
        assertThat(client.batchReads).isEqualTo(2);
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica(second).isLeader()).isTrue();
        assertIsrUpdateDoesNotReadMetadata(batch);
    }

    @Test
    void testPromotionRejectsMissingAndStaleRegistrationsBeforeKvRecovery() throws Exception {
        registerIndexedTable(IndexVisibility.SYNC);
        makeLeaderAndFollower(
                Collections.singletonList(
                        notification(PhysicalTablePath.of(INDEXED_PATH), SOURCE, 2)));
        Replica replica = replica(SOURCE);
        assertThat(client.batchReads).isZero();
        client.missingOnRead = 1;
        client.staleOnRead = 2;
        int tableReads = client.tableReads;
        promote();
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(-1);
        promote();
        assertThat(replica.isLeader()).isFalse();
        assertThat(client.tableReads).isEqualTo(tableReads);

        promote();
        assertThat(replica.isLeader()).isTrue();
    }

    @Test
    void testStopReplicaUnregistersSourceWithoutDeletingTablet() throws Exception {
        Replica replica = makeIndexedLeader();
        replicaManager.stopReplicas(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new StopReplicaData(
                                SOURCE,
                                false,
                                false,
                                INITIAL_COORDINATOR_EPOCH,
                                replica.getLeaderEpoch())),
                results ->
                        assertThat(results)
                                .containsExactly(new StopReplicaResultForBucket(SOURCE)));
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
    }

    @Test
    void testFailedReactivationFencesPreviousLeader() throws Exception {
        Replica replica = makeIndexedLeader();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).hasSize(1);
        client.failBatchRead = client.batchReads + 1;
        promote();
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).isEmpty();
        assertThat(replica.getIsr()).isEmpty();

        promote();
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNotNull();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).hasSize(1);

        replicaManager.shutdown();
        replicaManager = null;
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
    }

    private List<NotifyLeaderAndIsrResultForBucket> notifyReplicas(
            List<NotifyLeaderAndIsrData> batch) {
        List<NotifyLeaderAndIsrResultForBucket> results = new ArrayList<>();
        replicaManager.becomeLeaderOrFollower(INITIAL_COORDINATOR_EPOCH, batch, results::addAll);
        return results;
    }

    private void assertBatchSucceeds(List<NotifyLeaderAndIsrData> batch) {
        assertThat(notifyReplicas(batch))
                .hasSize(batch.size())
                .allMatch(NotifyLeaderAndIsrResultForBucket::succeeded);
    }

    private void assertIsrUpdateDoesNotReadMetadata(List<NotifyLeaderAndIsrData> batch) {
        int reads = client.tableReads + client.batchReads + client.indexReads;
        assertBatchSucceeds(batch);
        assertThat(client.tableReads + client.batchReads + client.indexReads).isEqualTo(reads);
    }

    private void promote() {
        makeKvTableAsLeader(
                SOURCE,
                INDEXED_PATH,
                Arrays.asList(TABLET_SERVER_ID, 2),
                Collections.singletonList(TABLET_SERVER_ID),
                1,
                false);
    }

    private Replica replica(TableBucket bucket) {
        return replicaManager.getReplicaOrException(bucket);
    }

    private static NotifyLeaderAndIsrData leader(TableBucket bucket) {
        return notification(PhysicalTablePath.of(INDEXED_PATH), bucket, TABLET_SERVER_ID);
    }

    private static NotifyLeaderAndIsrData notification(
            PhysicalTablePath path, TableBucket bucket, int leader) {
        List<Integer> replicas =
                leader == TABLET_SERVER_ID
                        ? Collections.singletonList(leader)
                        : Arrays.asList(TABLET_SERVER_ID, leader);
        return new NotifyLeaderAndIsrData(
                path,
                bucket,
                replicas,
                new LeaderAndIsr(
                        leader, 0, replicas, Collections.emptyList(), INITIAL_COORDINATOR_EPOCH, 0),
                TEST_ROUTING_BUCKET_COUNT,
                0L);
    }

    private static IndexRegistration registration(long ownerId, long indexId) {
        return new IndexRegistration(ownerId, indexId, 3, Collections.emptyMap(), remoteDataDir);
    }

    private class RegistrationClient extends CountingZooKeeperClient {
        int batchReads;
        int indexReads;
        int failBatchRead;
        int failIndexRead;
        boolean replaceIndexAfterFirstRead;
        int missingOnRead;
        String missingIndex = "by_b";
        int staleOnRead;

        @Override
        public Map<String, IndexRegistration> getIndexRegistrations(TablePath path, Schema schema)
                throws Exception {
            if (++batchReads == failBatchRead) {
                throw new IOException("Registration unavailable");
            }
            if (batchReads == staleOnRead) {
                return Collections.singletonMap("by_b", registration(INDEXED_ID - 1, INDEX_ID));
            }
            Map<String, IndexRegistration> registrations =
                    super.getIndexRegistrations(path, schema);
            if (batchReads == missingOnRead) {
                registrations.remove(missingIndex);
            }
            return registrations;
        }

        @Override
        public Optional<IndexRegistration> getIndexRegistration(TablePath path, String name)
                throws Exception {
            if (++indexReads == failIndexRead) {
                throw new IOException("Registration unavailable");
            }
            if (replaceIndexAfterFirstRead && indexReads > 1) {
                return Optional.of(registration(INDEXED_ID, INDEX_ID + 1));
            }
            return super.getIndexRegistration(path, name);
        }
    }
}
