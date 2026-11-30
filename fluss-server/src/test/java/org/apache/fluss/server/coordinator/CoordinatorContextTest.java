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

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableBucketReplica;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.apache.fluss.config.ConfigOptions.TABLE_DATALAKE_ENABLED;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link CoordinatorContext}. */
class CoordinatorContextTest {

    @Test
    void testIndexCreationRequiresSupportFromEveryLiveRegistration() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        ServerInfo first = indexServer(1);
        ServerInfo second = indexServer(2);
        context.setLiveTabletServers(Arrays.asList(first, second));

        assertThatThrownBy(context::checkIndexTableCreationSupported)
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("[1, 2]");
        context.updateTabletServerIndexSupport(first, true, true);
        context.updateTabletServerIndexSupport(second, true, false);
        assertThat(context.supportsIndexedReplicaRoles(second.id())).isFalse();
        assertThatThrownBy(context::checkIndexTableCreationSupported).hasMessageContaining("[2]");
        context.removeLiveTabletServer(second.id());
        context.checkIndexTableCreationSupported();
        context.addLiveTabletServer(second);
        assertThatThrownBy(context::checkIndexTableCreationSupported).hasMessageContaining("[2]");
        context.updateTabletServerIndexSupport(second, true, true);
        context.checkIndexTableCreationSupported();
    }

    @Test
    void testLateApiVersionsCannotApproveAnotherRegistration() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        ServerInfo previous = indexServer(1);
        ServerInfo current = indexServer(1);
        context.addLiveTabletServer(previous);
        context.removeLiveTabletServer(1);
        context.updateTabletServerIndexSupport(previous, true, true);
        context.addLiveTabletServer(current);
        context.updateTabletServerIndexSupport(previous, true, true);
        assertThat(context.supportsIndexedReplicaRoles(current.id())).isFalse();
        assertThatThrownBy(context::checkIndexTableCreationSupported).hasMessageContaining("[1]");
        context.updateTabletServerIndexSupport(current, true, true);
        assertThat(context.supportsIndexedReplicaRoles(current.id())).isTrue();
        context.updateTabletServerIndexSupport(previous, false, false);
        context.checkIndexTableCreationSupported();
    }

    @Test
    void testCoordinatorReloadDoesNotReuseApiVersions() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        ServerInfo server = indexServer(1);
        context.setLiveTabletServers(Collections.singletonList(server));
        context.updateTabletServerIndexSupport(server, true, true);
        context.checkIndexTableCreationSupported();
        context.resetContext();
        context.setLiveTabletServers(Collections.singletonList(indexServer(1)));
        context.updateTabletServerIndexSupport(server, true, true);
        assertThatThrownBy(context::checkIndexTableCreationSupported).hasMessageContaining("[1]");
    }

    private static ServerInfo indexServer(int id) {
        return new ServerInfo(
                id,
                null,
                Collections.singletonList(new Endpoint("localhost", 9000 + id, "FLUSS")),
                ServerType.TABLET_SERVER);
    }

    @Test
    void testCoordinatorStandbysExcludeActiveCoordinator() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        CoordinatorAddress active =
                new CoordinatorAddress("b", Endpoint.fromListenersString("CLIENT://host-b:9123"));
        CoordinatorAddress standby1 =
                new CoordinatorAddress("c", Endpoint.fromListenersString("CLIENT://host-c:9123"));
        CoordinatorAddress standby2 =
                new CoordinatorAddress("a", Endpoint.fromListenersString("CLIENT://host-a:9123"));
        context.setCoordinatorServerId(active.getId());
        context.setLiveCoordinators(Arrays.asList(active, standby1, standby2));

        assertThat(context.getLiveCoordinatorServers()).containsExactlyInAnyOrder("a", "b", "c");
        assertThat(context.getCoordinatorStandbys()).containsExactly(standby2, standby1);

        context.removeLiveCoordinator(standby1.getId());
        assertThat(context.getCoordinatorStandbys()).containsExactly(standby2);

        context.resetContext();
        assertThat(context.getLiveCoordinatorServers()).isEmpty();
        assertThat(context.getCoordinatorStandbys()).isEmpty();
    }

    @Test
    void testRemovePartitionClearsPartitionInfo() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        PartitionInfo removedPartition = createPartitionInfo(100L, "2026");
        PartitionInfo retainedPartition = createPartitionInfo(101L, "2027");
        PhysicalTablePath removedPath = PhysicalTablePath.of("db1", "table1", "2026");
        PhysicalTablePath retainedPath = PhysicalTablePath.of("db1", "table1", "2027");
        context.putPartition(100L, removedPath, removedPartition);
        context.putPartition(101L, retainedPath, retainedPartition);

        assertThat(context.getPartitionInfoById(100L)).isSameAs(removedPartition);
        assertThat(context.getPartitionInfoById(101L)).isSameAs(retainedPartition);

        context.removePartition(new TablePartition(1L, 100L));

        assertThat(context.getPhysicalTablePath(100L)).isEmpty();
        assertThat(context.getPartitionId(removedPath)).isEmpty();
        assertThat(context.getPhysicalTablePath(101L)).contains(retainedPath);
        assertThat(context.getPartitionInfoById(101L)).isSameAs(retainedPartition);
        assertThat(context.getPartitionInfoById(100L)).isNull();
    }

    @Test
    void testRemovingOldObjectsPreservesReplacementPaths() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TablePath table = TablePath.of("db1", "table1");
        PhysicalTablePath partition = PhysicalTablePath.of(table, "2026");
        context.putTablePath(1L, table);
        context.putPartition(100L, partition, createPartitionInfo(100L, "2026"));
        context.putTablePath(2L, table);
        context.putPartition(101L, partition, createPartitionInfo(101L, "2026"));

        context.removePartition(new TablePartition(1L, 100L));
        context.removeTable(1L);

        assertThat(context.getTableIdByPath(table)).isEqualTo(2L);
        assertThat(context.getPartitionId(partition)).contains(101L);
    }

    @Test
    void testResetContextClearsPartitionInfo() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        PartitionInfo partitionInfo = createPartitionInfo(100L, "2026");
        PhysicalTablePath partitionPath = PhysicalTablePath.of("db1", "table1", "2026");
        context.putPartition(100L, partitionPath, partitionInfo);

        assertThat(context.getPartitionInfoById(100L)).isSameAs(partitionInfo);

        context.resetContext();

        assertThat(context.getPhysicalTablePath(100L)).isEmpty();
        assertThat(context.getPartitionId(partitionPath)).isEmpty();
        assertThat(context.getPartitionInfoById(100L)).isNull();
    }

    @Test
    void testKvBucketsAreTrackedIdempotently() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket first = new TableBucket(1L, 0);
        TableBucket second = new TableBucket(1L, 1);

        context.addKvBuckets(Arrays.asList(first, second));
        context.addKvBuckets(Arrays.asList(first, second));

        assertThat(context.getKvBucketCount()).isEqualTo(2);

        context.removeKvBuckets(Collections.singleton(first));
        context.removeKvBuckets(Collections.singleton(first));

        assertThat(context.getKvBucketCount()).isEqualTo(1);

        context.resetContext();
        assertThat(context.getKvBucketCount()).isZero();
    }

    @Test
    void testRemovingOldTableKeepsSameNameReplacementMapping() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TablePath tablePath = TablePath.of("db", "table");

        context.putTablePath(1L, tablePath);
        context.putTablePath(2L, tablePath);
        context.removeTable(1L);

        assertThat(context.getTablePathById(1L)).isNull();
        assertThat(context.getTablePathById(2L)).isEqualTo(tablePath);
        assertThat(context.getTableIdByPath(tablePath)).isEqualTo(2L);
    }

    @Test
    void testGetLakeTableCount() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);

        // Initially, there should be no tables
        assertThat(context.allTables()).isEmpty();
        assertThat(context.getLakeTableCount()).isEqualTo(0);

        // Add a non-lake table
        TableInfo nonLakeTable = createTableInfo(1L, TablePath.of("db1", "table1"), false);
        context.putTablePath(1L, nonLakeTable.getTablePath());
        context.putTableInfo(nonLakeTable);

        assertThat(context.allTables()).hasSize(1);
        assertThat(context.getLakeTableCount()).isEqualTo(0);

        // Add a lake table
        TableInfo lakeTable = createTableInfo(2L, TablePath.of("db1", "table2"), true);
        context.putTablePath(2L, lakeTable.getTablePath());
        context.putTableInfo(lakeTable);

        assertThat(context.allTables()).hasSize(2);
        assertThat(context.getLakeTableCount()).isEqualTo(1);

        // Add another lake table
        TableInfo lakeTable2 = createTableInfo(3L, TablePath.of("db2", "table3"), true);
        context.putTablePath(3L, lakeTable2.getTablePath());
        context.putTableInfo(lakeTable2);

        assertThat(context.allTables()).hasSize(3);
        assertThat(context.getLakeTableCount()).isEqualTo(2);
    }

    @Test
    void testOfflineReplicasOnLiveTabletServersOnlyReturnsLiveServers() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket liveBucket = new TableBucket(1L, 0);
        TableBucket deadBucket = new TableBucket(1L, 1);

        context.setLiveTabletServers(Arrays.asList(createTabletServer(0), createTabletServer(1)));
        context.addOfflineBucketInServer(liveBucket, 0);
        context.addOfflineBucketInServer(deadBucket, 2);

        assertThat(context.offlineReplicasOnLiveTabletServers())
                .containsExactly(new TableBucketReplica(liveBucket, 0));
    }

    @Test
    void testRemoveOfflineBucketInServerForBucket() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);
        TableBucket tb2 = new TableBucket(1L, 1);

        context.setLiveTabletServers(Collections.singletonList(createTabletServer(0)));
        context.addOfflineBucketInServer(tb1, 0);
        context.addOfflineBucketInServer(tb2, 0);

        context.removeOfflineBucketInServer(tb1, 0);
        assertThat(context.isReplicaOnline(0, tb1)).isTrue();
        assertThat(context.isReplicaOnline(0, tb2)).isFalse();
        assertThat(context.offlineReplicasOnLiveTabletServers())
                .containsExactly(new TableBucketReplica(tb2, 0));

        context.removeOfflineBucketInServer(tb2, 0);
        assertThat(context.isReplicaOnline(0, tb2)).isTrue();
        assertThat(context.offlineReplicasOnLiveTabletServers()).isEmpty();
    }

    // ---- Pending Leader Activation Tracking Tests ----

    @Test
    void testAddPendingLeaderActivation() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);
        TableBucket tb2 = new TableBucket(1L, 1);

        assertThat(context.getPendingLeaderActivationBuckets()).isEmpty();

        context.addPendingLeaderActivation(tb1);
        context.addPendingLeaderActivation(tb2);

        assertThat(context.getPendingLeaderActivationBuckets()).containsExactlyInAnyOrder(tb1, tb2);
    }

    @Test
    void testClearPendingLeaderActivation() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);
        TableBucket tb2 = new TableBucket(1L, 1);

        context.addPendingLeaderActivations(Arrays.asList(tb1, tb2));

        context.clearPendingLeaderActivation(tb1);
        assertThat(context.getPendingLeaderActivationBuckets()).containsExactly(tb2);

        context.clearPendingLeaderActivation(tb2);
        assertThat(context.getPendingLeaderActivationBuckets()).isEmpty();
    }

    @Test
    void testClearPendingLeaderActivationForNonExistentBucket() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);

        // Should not throw
        context.clearPendingLeaderActivation(tb1);
        assertThat(context.getPendingLeaderActivationBuckets()).isEmpty();
    }

    @Test
    void testRemoveFromPendingLeaderActivations() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);
        TableBucket tb2 = new TableBucket(1L, 1);
        TableBucket tb3 = new TableBucket(2L, 0);

        context.addPendingLeaderActivations(Arrays.asList(tb1, tb2, tb3));

        Set<TableBucket> toRemove = new HashSet<>(Arrays.asList(tb1, tb3));
        context.removeFromPendingLeaderActivations(toRemove);

        assertThat(context.getPendingLeaderActivationBuckets()).containsExactly(tb2);
    }

    @Test
    void testGetPendingLeaderActivationBucketsReturnsUnmodifiableSet() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb1 = new TableBucket(1L, 0);
        context.addPendingLeaderActivation(tb1);

        Set<TableBucket> pending = context.getPendingLeaderActivationBuckets();
        assertThat(pending).isUnmodifiable();
    }

    @Test
    void testIsLeaderActiveSingleSourceOfTruth() {
        CoordinatorContext context = new CoordinatorContext(ZkEpoch.INITIAL_EPOCH);
        TableBucket tb = new TableBucket(1L, 0);

        // No LeaderAndIsr → not active
        assertThat(context.isLeaderActive(tb)).isFalse();

        // Set up live server and LeaderAndIsr
        context.setLiveTabletServers(
                Collections.singletonList(
                        new ServerInfo(
                                0,
                                "RACK0",
                                Endpoint.fromListenersString("CLIENT://host0:9124"),
                                ServerType.TABLET_SERVER)));
        context.putBucketLeaderAndIsr(
                tb,
                new LeaderAndIsr(
                        0, 1, Collections.singletonList(0), Collections.emptyList(), 0, 1));

        // Active leader on live server, not pending → active
        assertThat(context.isLeaderActive(tb)).isTrue();

        // Add to pending → not active
        context.addPendingLeaderActivation(tb);
        assertThat(context.isLeaderActive(tb)).isFalse();

        // Clear pending → active again
        context.clearPendingLeaderActivation(tb);
        assertThat(context.isLeaderActive(tb)).isTrue();

        // Leader is NO_LEADER → not active
        context.putBucketLeaderAndIsr(
                tb,
                new LeaderAndIsr(
                        LeaderAndIsr.NO_LEADER,
                        1,
                        Collections.singletonList(0),
                        Collections.emptyList(),
                        0,
                        1));
        assertThat(context.isLeaderActive(tb)).isFalse();

        // Leader on dead server → not active
        context.putBucketLeaderAndIsr(
                tb,
                new LeaderAndIsr(
                        99, 1, Collections.singletonList(99), Collections.emptyList(), 0, 1));
        assertThat(context.isLeaderActive(tb)).isFalse();
    }

    private PartitionInfo createPartitionInfo(long partitionId, String partitionName) {
        return new PartitionInfo(
                partitionId,
                ResolvedPartitionSpec.fromPartitionValue("year", partitionName),
                DEFAULT_REMOTE_DATA_DIR,
                1);
    }

    private TableInfo createTableInfo(long tableId, TablePath tablePath, boolean isLake) {
        TableDescriptor tableDescriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("f1", DataTypes.INT()).build())
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ZERO)
                        .property(TABLE_DATALAKE_ENABLED, isLake)
                        .distributedBy(1)
                        .build();

        return TableInfo.of(
                tablePath,
                tableId,
                1,
                tableDescriptor,
                DEFAULT_REMOTE_DATA_DIR,
                System.currentTimeMillis(),
                System.currentTimeMillis());
    }

    private ServerInfo createTabletServer(int serverId) {
        return new ServerInfo(
                serverId,
                "RACK" + serverId,
                Endpoint.fromListenersString("CLIENT://host" + serverId + ":9124"),
                ServerType.TABLET_SERVER);
    }
}
