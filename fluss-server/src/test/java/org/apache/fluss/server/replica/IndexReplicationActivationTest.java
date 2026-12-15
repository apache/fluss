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
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/** Tests index registration checks during source leader activation. */
class IndexReplicationActivationTest extends ReplicaTestBase {

    private ZooKeeperClient client;

    @Override
    protected Configuration getServerConf() {
        return super.getServerConf()
                .set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofSeconds(1));
    }

    @Override
    protected ReplicaManager buildReplicaManager(CoordinatorGateway gateway) throws Exception {
        client = spy(zkClient);
        return buildReplicaManager(gateway, client);
    }

    @Test
    void testRegistrationFailureIsSharedOnlyWithinOneTableAndBatch() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        TableBucket first = new TableBucket(INDEXED_ID, 0);
        TableBucket second = new TableBucket(INDEXED_ID, 1);
        TableBucket plain = new TableBucket(DATA1_TABLE_ID, 0);
        PhysicalTablePath path = PhysicalTablePath.of(INDEXED_PATH);
        List<NotifyLeaderAndIsrData> batch =
                Arrays.asList(
                        leader(path, first),
                        leader(path, second),
                        leader(DATA1_PHYSICAL_TABLE_PATH, plain));

        doThrow(new IOException("Registration unavailable"))
                .doCallRealMethod()
                .when(client)
                .getIndexRegistrations(eq(INDEXED_PATH), any());
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                batch,
                results ->
                        assertThat(results)
                                .extracting(
                                        NotifyLeaderAndIsrResultForBucket::getTableBucket,
                                        NotifyLeaderAndIsrResultForBucket::succeeded)
                                .containsExactlyInAnyOrder(
                                        tuple(first, false),
                                        tuple(second, false),
                                        tuple(plain, true)));
        verify(client).getIndexRegistrations(any(), any());
        Replica replica = replicaManager.getReplicaOrException(first);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getKvTablet()).isNull();

        clearInvocations(client);
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                batch,
                results ->
                        assertThat(results)
                                .hasSize(3)
                                .allMatch(NotifyLeaderAndIsrResultForBucket::succeeded));
        verify(client).getIndexRegistrations(any(), any());
        assertThat(replica.isLeader()).isTrue();
        assertThat(replicaManager.getReplicaOrException(second).isLeader()).isTrue();

        clearInvocations(client);
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                batch,
                results ->
                        assertThat(results).allMatch(NotifyLeaderAndIsrResultForBucket::succeeded));
        verify(client, never()).getIndexRegistrations(any(), any());
    }

    @Test
    void testPartialRegistrationsOnlyFailTheAffectedSchema() throws Exception {
        registerIndexedTable(IndexVisibility.SYNC);
        PhysicalTablePath path = PhysicalTablePath.of(INDEXED_PATH);
        NotifyLeaderAndIsrData first = leader(path, new TableBucket(INDEXED_ID, 0));
        NotifyLeaderAndIsrData second = leader(path, new TableBucket(INDEXED_ID, 1));
        Replica stale = replicaManager.maybeCreateReplica(first).get();
        Replica current = replicaManager.maybeCreateReplica(second).get();
        TableInfo table = current.getTableInfo();
        // One replica still declares an index whose registration has already been dropped.
        Schema beforeDrop =
                Schema.newBuilder()
                        .fromSchema(table.getSchema())
                        .index(
                                "by_b_a",
                                IndexType.SECONDARY,
                                Arrays.asList("b", "a"),
                                IndexVisibility.SYNC,
                                null)
                        .build();
        stale.updateTableInfo(
                TableInfo.of(
                        INDEXED_PATH,
                        INDEXED_ID,
                        table.getSchemaId() - 1,
                        TableDescriptor.builder().schema(beforeDrop).distributedBy(3, "a").build(),
                        table.getRemoteDataDir(),
                        0,
                        0));

        clearInvocations(client);
        makeLeaderAndFollower(Arrays.asList(first, second));
        assertThat(stale.isLeader()).isFalse();
        assertThat(current.isLeader()).isTrue();
        verify(client).getTable(INDEXED_PATH);

        stale.updateTableInfo(table);
        makeLeaderAndFollower(Collections.singletonList(first));
        assertThat(stale.isLeader()).isTrue();
    }

    @Test
    void testPromotionRejectsMissingAndStaleRegistrationsBeforeKvRecovery() throws Exception {
        registerIndexedTable(IndexVisibility.SYNC);
        TableBucket bucket = new TableBucket(INDEXED_ID, 0);
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, 2);
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(INDEXED_PATH),
                                bucket,
                                replicas,
                                new LeaderAndIsr(
                                        2,
                                        0,
                                        replicas,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        0),
                                TEST_ROUTING_BUCKET_COUNT,
                                0L)));
        Replica replica = replicaManager.getReplicaOrException(bucket);
        verify(client, never()).getIndexRegistrations(any(), any());

        IndexRegistration stale =
                new IndexRegistration(
                        INDEXED_ID - 1, INDEX_ID, 3, Collections.emptyMap(), remoteDataDir);
        doReturn(Collections.emptyMap())
                .doReturn(Collections.singletonMap("by_b", stale))
                .doCallRealMethod()
                .when(client)
                .getIndexRegistrations(eq(INDEXED_PATH), any());

        clearInvocations(client);
        promote(bucket, 1);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(-1);
        promote(bucket, 1);
        assertThat(replica.isLeader()).isFalse();
        verify(client, never()).getTable(INDEXED_PATH);

        promote(bucket, 1);
        assertThat(replica.isLeader()).isTrue();
    }

    @Test
    void testFailedReactivationFencesPreviousLeader() throws Exception {
        Replica replica = makeIndexedLeader();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).hasSize(1);
        doThrow(new IOException("Registration unavailable"))
                .doCallRealMethod()
                .when(client)
                .getIndexRegistrations(eq(INDEXED_PATH), any());
        promote(replica.getTableBucket(), 1);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).isEmpty();
        assertThat(replica.getIsr()).isEmpty();

        promote(replica.getTableBucket(), 1);
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNotNull();
        assertThat(remoteLogTaskScheduler.getActivePeriodicScheduledTask()).hasSize(1);
    }

    private void promote(TableBucket bucket, int epoch) {
        makeKvTableAsLeader(
                bucket,
                INDEXED_PATH,
                Arrays.asList(TABLET_SERVER_ID, 2),
                Collections.singletonList(TABLET_SERVER_ID),
                epoch,
                false);
    }

    private static NotifyLeaderAndIsrData leader(PhysicalTablePath path, TableBucket bucket) {
        List<Integer> replicas = Collections.singletonList(TABLET_SERVER_ID);
        return new NotifyLeaderAndIsrData(
                path,
                bucket,
                replicas,
                new LeaderAndIsr(
                        TABLET_SERVER_ID,
                        0,
                        replicas,
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        0),
                TEST_ROUTING_BUCKET_COUNT,
                0L);
    }
}
