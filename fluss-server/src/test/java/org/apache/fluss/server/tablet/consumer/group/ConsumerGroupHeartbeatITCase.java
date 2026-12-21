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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.CreateAclsRequest;
import org.apache.fluss.rpc.messages.DropAclsRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.PbAssignedPartitionBuckets;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.client.NettyClient;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclBindingFilters;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclInfos;
import static org.apache.fluss.security.acl.OperationType.DESCRIBE;
import static org.apache.fluss.security.acl.OperationType.READ;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createTable;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.fromTablePath;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises managed consumer groups over the tablet RPC protocol. */
class ConsumerGroupHeartbeatITCase {

    private static final Duration WAIT_TIMEOUT = Duration.ofMinutes(1);
    private static final String GROUP = "heartbeat-group";
    private static final TablePath SOURCE = TablePath.of("heartbeat_db", "source");
    private static final String PARTITION_GROUP = "partition-group";
    private static final TablePath PARTITIONED_SOURCE = TablePath.of("heartbeat_db", "partitioned");

    private FlussClusterExtension cluster;
    private long sourceId;
    private TableBucket offsetsBucket;

    private void startCluster(int servers, Configuration conf) throws Exception {
        cluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(servers)
                        .setCoordinatorServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                        .setTabletServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                        .setClusterConf(
                                conf.set(ConfigOptions.OFFSETS_TABLE_NUM_BUCKETS, 1)
                                        .set(
                                                ConfigOptions.OFFSETS_TABLE_REPLICATION_FACTOR,
                                                servers))
                        .build();
        cluster.start();
        sourceId =
                createTable(
                        cluster,
                        SOURCE,
                        TableDescriptor.builder()
                                .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                                .distributedBy(4)
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, servers)
                                .build());
        cluster.waitUntilTableReady(sourceId);
        TabletServerGateway discovery = cluster.newTabletServerClientForNode(0);
        retry(
                WAIT_TIMEOUT,
                () ->
                        assertThat(
                                        discovery.findConsumerGroupOwner(
                                                new FindConsumerGroupOwnerRequest()
                                                        .setGroupId(GROUP)))
                                .succeedsWithin(WAIT_TIMEOUT));
        offsetsBucket =
                new TableBucket(
                        cluster.getZooKeeperClient()
                                .getTable(SystemTables.CONSUMER_OFFSETS)
                                .get()
                                .tableId,
                        0);
        cluster.waitUntilAllReplicaReady(offsetsBucket);
        retry(
                WAIT_TIMEOUT,
                () ->
                        assertThat(
                                        cluster.getZooKeeperClient()
                                                .getLeaderAndIsr(offsetsBucket)
                                                .get()
                                                .isr())
                                .hasSize(servers));
    }

    @AfterEach
    void tearDown() throws Exception {
        cluster.close();
    }

    @Test
    void testScaleUpFailoverAndScaleDown() throws Exception {
        startCluster(3, new Configuration());
        long partitionId = createPartitionedSource();
        int oldLeader = cluster.waitAndGetLeader(offsetsBucket);
        TabletServerGateway owner = cluster.newTabletServerClientForNode(oldLeader);
        String first = UUID.randomUUID().toString();
        String second = UUID.randomUUID().toString();
        ConsumerGroupHeartbeatResponse joined = heartbeat(owner, request(first, 0));
        assertThat(joined.getMemberEpoch()).isEqualTo(1);
        assertThat(joined.getHeartbeatIntervalMs()).isEqualTo(5000);
        assertThat(buckets(joined)).containsExactlyInAnyOrder(0, 1, 2, 3);

        ConsumerGroupHeartbeatResponse waiting = heartbeat(owner, request(second, 0));
        assertThat(waiting.getMemberEpoch()).isEqualTo(2);
        assertThat(waiting.hasAssignment()).isTrue();
        assertThat(waiting.getAssignment().getTablesList()).isEmpty();
        ConsumerGroupHeartbeatResponse revoke = heartbeat(owner, request(first, 1));
        assertThat(revoke.getMemberEpoch()).isEqualTo(1);
        int[] retained = buckets(revoke);
        assertThat(retained).hasSize(2);
        ConsumerGroupHeartbeatResponse acknowledged =
                heartbeat(
                        owner,
                        request(first, 1)
                                .setHasOwnedBuckets(true)
                                .addAllOwnedBuckets(revoke.getAssignment().getTablesList()));
        assertThat(acknowledged.getMemberEpoch()).isEqualTo(2);
        ConsumerGroupHeartbeatResponse acquired =
                heartbeat(owner, request(second, waiting.getMemberEpoch()));
        assertThat(acquired.getMemberEpoch()).isEqualTo(2);
        assertThat(
                        IntStream.concat(IntStream.of(retained), IntStream.of(buckets(acquired)))
                                .toArray())
                .containsExactlyInAnyOrder(0, 1, 2, 3);

        // Both groups share the same offsets leader. Leave the partitioned group mid-revocation.
        for (String member : new String[] {first, second}) {
            ConsumerGroupHeartbeatRequest join =
                    request(PARTITION_GROUP, member, 0)
                            .setHasSubscribedTables(true)
                            .setHasOwnedBuckets(true);
            join.addSubscribedTable().copyFrom(fromTablePath(PARTITIONED_SOURCE));
            assertThat(heartbeat(owner, join).getMemberEpoch())
                    .isEqualTo(member.equals(first) ? 1 : 2);
        }
        ConsumerGroupHeartbeatResponse partial =
                heartbeat(owner, request(PARTITION_GROUP, first, 1));
        PbAssignedPartitionBuckets kept = partial.getAssignment().getTableAt(0).getPartitionAt(0);
        assertThat(kept.getPartitionId()).isEqualTo(partitionId);
        assertThat(kept.getBucketIds()).hasSize(1);

        cluster.stopTabletServer(oldLeader);
        int newLeader = cluster.waitAndGetLeader(offsetsBucket);
        assertThat(newLeader).isNotEqualTo(oldLeader);
        cluster.startTabletServer(oldLeader);
        TabletServerGateway recovered = cluster.newTabletServerClientForNode(newLeader);
        Replica replica = cluster.waitAndGetLeaderReplica(offsetsBucket);
        long before = replica.getLocalLogEndOffset();
        // The second member missed its grant before failover and still reports no buckets.
        ConsumerGroupHeartbeatResponse replayed =
                heartbeat(recovered, request(second, 2).setHasOwnedBuckets(true));
        assertThat(replayed.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(replayed)).containsExactlyInAnyOrder(buckets(acquired));
        for (String member : new String[] {first, second}) {
            ConsumerGroupHeartbeatResponse stable = heartbeat(recovered, request(member, 2));
            assertThat(stable.getMemberEpoch()).isEqualTo(2);
            assertThat(stable.hasAssignment()).isFalse();
        }
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(before);
        ConsumerGroupMetadataRecord stableGroup = readGroup(replica, GROUP);
        assertThat(stableGroup.getAssignorName()).isEqualTo("uniform");
        List<PersistedMember> stableMembers = stableGroup.getMembers();
        assertThat(stableMembers)
                .extracting(PersistedMember::getMemberId)
                .containsExactlyInAnyOrder(first, second);
        for (PersistedMember member : stableMembers) {
            PersistedBucketSet buckets = member.getAssignments().get(0).getBucketSets().get(0);
            assertThat(buckets.getTargetIds()).hasSize(2).isEqualTo(buckets.getAssigned());
            assertThat(buckets.getAssignmentEpochs().keySet()).isEqualTo(buckets.getAssigned());
            assertThat(buckets.getAssignmentEpochs().values())
                    .containsOnly(member.getMemberId().equals(first) ? 1 : 2);
        }

        cluster.waitUntilReplicaExpandToIsr(offsetsBucket, oldLeader);
        verifyPartitionHandoff(recovered, replica, first, second, partial);
        assertThat(heartbeat(recovered, request(second, -1)).getMemberEpoch()).isEqualTo(-1);
        ConsumerGroupHeartbeatResponse sole = heartbeat(recovered, request(first, 2));
        assertThat(sole.getMemberEpoch()).isEqualTo(3);
        assertThat(buckets(sole)).containsExactlyInAnyOrder(0, 1, 2, 3);
        PersistedMember remaining = readGroup(replica, GROUP).getMembers().get(0);
        Map<Integer, Integer> epochs =
                remaining.getAssignments().get(0).getBucketSets().get(0).getAssignmentEpochs();
        for (int bucket : retained) {
            assertThat(epochs).containsEntry(bucket, 1);
        }
        for (int bucket : buckets(acquired)) {
            assertThat(epochs).containsEntry(bucket, 3);
        }

        // A recovered subscription must also pick up subsequent metadata updates without a rejoin.
        long addedPartition =
                createPartition(
                        cluster,
                        PARTITIONED_SOURCE,
                        new PartitionSpec(Collections.singletonMap("b", "south")),
                        false);
        retry(
                WAIT_TIMEOUT,
                () -> assertThat(readGroup(replica, PARTITION_GROUP).getGroupEpoch()).isEqualTo(3));
        for (String member : new String[] {first, second}) {
            ConsumerGroupHeartbeatResponse expanded =
                    heartbeat(recovered, request(PARTITION_GROUP, member, 2));
            assertThat(expanded.getMemberEpoch()).isEqualTo(3);
            assertThat(expanded.getAssignment().getTableAt(0).getPartitionsList())
                    .extracting(PbAssignedPartitionBuckets::getPartitionId)
                    .containsExactlyInAnyOrder(partitionId, addedPartition);
        }
    }

    private static void verifyPartitionHandoff(
            TabletServerGateway recovered,
            Replica replica,
            String first,
            String second,
            ConsumerGroupHeartbeatResponse partial) {
        PersistedMember revoking =
                readGroup(replica, PARTITION_GROUP).getMembers().stream()
                        .filter(member -> member.getMemberId().equals(first))
                        .findFirst()
                        .get();
        assertThat(revoking.getSubscribedTables()).containsExactly(PARTITIONED_SOURCE);
        PbAssignedPartitionBuckets kept = partial.getAssignment().getTableAt(0).getPartitionAt(0);
        PersistedBucketSet partition = revoking.getAssignments().get(0).getBucketSets().get(0);
        assertThat(partition.getPartitionId()).isEqualTo(kept.getPartitionId());
        assertThat(partition.getPartitionName()).isEqualTo("north");
        assertThat(partition.getAssigned()).containsExactly(kept.getBucketIds()[0]);
        assertThat(partition.getPendingRevocation())
                .hasSize(1)
                .doesNotContain(kept.getBucketIds()[0]);
        assertThat(partition.getAssignmentEpochs())
                .containsOnlyKeys(0, 1)
                .containsEntry(0, 1)
                .containsEntry(1, 1);

        ConsumerGroupHeartbeatResponse blocked =
                heartbeat(recovered, request(PARTITION_GROUP, second, 2));
        assertThat(blocked.hasAssignment()).isTrue();
        assertThat(blocked.getAssignment().getTablesList()).isEmpty();
        assertThat(blocked.getMemberEpoch()).isEqualTo(2);
        ConsumerGroupHeartbeatResponse released =
                heartbeat(
                        recovered,
                        request(PARTITION_GROUP, first, 1)
                                .setHasOwnedBuckets(true)
                                .addAllOwnedBuckets(partial.getAssignment().getTablesList()));
        assertThat(released.getMemberEpoch()).isEqualTo(2);
        ConsumerGroupHeartbeatResponse transferred =
                heartbeat(recovered, request(PARTITION_GROUP, second, 2));
        assertThat(transferred.getMemberEpoch()).isEqualTo(2);
        PbAssignedPartitionBuckets acquiredPartition =
                transferred.getAssignment().getTableAt(0).getPartitionAt(0);
        assertThat(acquiredPartition.getPartitionId()).isEqualTo(kept.getPartitionId());
        assertThat(acquiredPartition.getBucketIds()).hasSize(1);
        assertThat(partition.getPendingRevocation())
                .containsExactly(acquiredPartition.getBucketIds()[0]);
        List<PersistedMember> members = readGroup(replica, PARTITION_GROUP).getMembers();
        assertThat(members)
                .extracting(PersistedMember::getMemberId)
                .containsExactlyInAnyOrder(first, second);
        for (PersistedMember member : members) {
            PersistedBucketSet assigned = member.getAssignments().get(0).getBucketSets().get(0);
            assertThat(assigned.getPendingRevocation()).isEmpty();
            assertThat(assigned.getAssignmentEpochs())
                    .isEqualTo(
                            member.getMemberId().equals(first)
                                    ? Collections.singletonMap(kept.getBucketIds()[0], 1)
                                    : Collections.singletonMap(
                                            acquiredPartition.getBucketIds()[0], 2));
        }
    }

    private long createPartitionedSource() throws Exception {
        long tableId =
                createTable(
                        cluster,
                        PARTITIONED_SOURCE,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .distributedBy(2)
                                .partitionedBy("b")
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 3)
                                .build());
        long partitionId =
                createPartition(
                        cluster,
                        PARTITIONED_SOURCE,
                        new PartitionSpec(Collections.singletonMap("b", "north")),
                        false);
        cluster.waitUntilTablePartitionReady(tableId, partitionId);
        TablePartition partition = new TablePartition(tableId, partitionId);
        retry(
                WAIT_TIMEOUT,
                () ->
                        assertThat(cluster.getTabletServers())
                                .extracting(
                                        server ->
                                                server.getMetadataCache()
                                                        .getSnapshot()
                                                        .getPartitionBucketCount(partition))
                                .containsOnly(2));
        return partitionId;
    }

    private static ConsumerGroupMetadataRecord readGroup(Replica replica, String group) {
        byte[] key = new ConsumerOffsetSchema().encodeGroupMetadataKey(GroupId.of(group));
        byte[] value = replica.lookups(Collections.singletonList(key)).get(0).toByteArray();
        return ConsumerOffsetSchema.decodeGroupMetadataRow(
                ConsumerOffsetSchema.createValueDecoder(replica.getSchemaGetter())
                        .decodeValue(value)
                        .row);
    }

    @Test
    void testSessionExpiresWithoutFurtherValidHeartbeats() throws Exception {
        startCluster(
                1,
                new Configuration()
                        .set(ConfigOptions.CONSUMER_GROUP_SESSION_TIMEOUT, Duration.ofSeconds(2))
                        .set(
                                ConfigOptions.CONSUMER_GROUP_HEARTBEAT_INTERVAL,
                                Duration.ofMillis(250)));
        TabletServerGateway owner = cluster.newTabletServerClientForNode(0);
        String member = UUID.randomUUID().toString();
        assertThat(heartbeat(owner, request(member, 0)).getHeartbeatIntervalMs()).isEqualTo(250);
        // An invalid epoch probes membership without extending the session.
        retry(
                WAIT_TIMEOUT,
                () -> {
                    ConsumerGroupHeartbeatResponse response =
                            owner.consumerGroupHeartbeat(request(member, 9))
                                    .get(10, TimeUnit.SECONDS);
                    assertThat(ApiError.fromErrorMessage(response).error())
                            .isEqualTo(Errors.UNKNOWN_MEMBER_ID);
                });
        assertThat(heartbeat(owner, request(UUID.randomUUID().toString(), 0)).getMemberEpoch())
                .isEqualTo(3);
    }

    @Test
    void testHeartbeatRechecksAccessWhenSubscriptionIsOmitted() throws Exception {
        startCluster(1, new Configuration().set(ConfigOptions.AUTHORIZER_ENABLED, true));
        ServerNode node = cluster.getTabletServerNodes("CLIENT").get(0);
        // A separate client prevents reuse of the internal listener's privileged connection.
        try (NettyClient client =
                new NettyClient(new Configuration(), TestingClientMetricGroup.newInstance())) {
            TabletServerGateway gateway =
                    GatewayClientProxy.createGatewayProxy(
                            () -> node, client, TabletServerGateway.class);
            String member = UUID.randomUUID().toString();
            Resource table = Resource.table(SOURCE);
            grant(DESCRIBE, Resource.group(GROUP));
            assertDenied(gateway, request(member, 0), GROUP);
            grant(READ, Resource.group(GROUP));
            assertDenied(gateway, request(member, 0), table.getName());
            grant(DESCRIBE, table);
            assertDenied(gateway, request(member, 0), table.getName());

            List<AclBinding> readTable = grant(READ, table);
            ConsumerGroupHeartbeatResponse joined = heartbeat(gateway, request(member, 0));
            assertThat(joined.getMemberEpoch()).isEqualTo(1);
            assertThat(buckets(joined)).containsExactlyInAnyOrder(0, 1, 2, 3);
            AclBindingFilter filter =
                    new AclBindingFilter(
                            new ResourceFilter(table.getType(), table.getName()),
                            AccessControlEntryFilter.ANY);
            cluster.newCoordinatorClient()
                    .dropAcls(
                            new DropAclsRequest()
                                    .addAllAclFilters(
                                            toPbAclBindingFilters(
                                                    Collections.singletonList(filter))))
                    .get(30, TimeUnit.SECONDS);
            cluster.waitUntilAuthenticationSync(readTable, false);
            assertDenied(gateway, request(member, 1), table.getName());
        }
    }

    private List<AclBinding> grant(OperationType operation, Resource resource) throws Exception {
        List<AclBinding> bindings =
                Collections.singletonList(
                        new AclBinding(
                                resource,
                                new AccessControlEntry(
                                        FlussPrincipal.ANONYMOUS,
                                        "*",
                                        operation,
                                        PermissionType.ALLOW)));
        cluster.newCoordinatorClient()
                .createAcls(new CreateAclsRequest().addAllAcls(toPbAclInfos(bindings)))
                .get(30, TimeUnit.SECONDS);
        cluster.waitUntilAuthenticationSync(bindings, true);
        return bindings;
    }

    private static void assertDenied(
            TabletServerGateway gateway, ConsumerGroupHeartbeatRequest request, String resource) {
        assertThatThrownBy(() -> gateway.consumerGroupHeartbeat(request).get(30, TimeUnit.SECONDS))
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(resource);
    }

    private int[] buckets(ConsumerGroupHeartbeatResponse response) {
        assertThat(response.getAssignment().getTablesCount()).isEqualTo(1);
        PbAssignedTableBuckets table = response.getAssignment().getTableAt(0);
        assertThat(table.getTableId()).isEqualTo(sourceId);
        assertThat(table.getTablePath().getDatabaseName()).isEqualTo(SOURCE.getDatabaseName());
        assertThat(table.getTablePath().getTableName()).isEqualTo(SOURCE.getTableName());
        return table.getBucketIds();
    }

    private static ConsumerGroupHeartbeatRequest request(String group, String member, int epoch) {
        return new ConsumerGroupHeartbeatRequest()
                .setGroupId(group)
                .setMemberId(member)
                .setMemberEpoch(epoch);
    }

    private ConsumerGroupHeartbeatRequest request(String member, int epoch) {
        ConsumerGroupHeartbeatRequest request = request(GROUP, member, epoch);
        if (epoch == 0) {
            request.setBoundTableId(sourceId)
                    .setRebalanceTimeoutMs(30000)
                    .setHasSubscribedTables(true)
                    .addAllSubscribedTables(Collections.singletonList(fromTablePath(SOURCE)))
                    .setHasOwnedBuckets(true);
        }
        return request;
    }

    private static ConsumerGroupHeartbeatResponse heartbeat(
            TabletServerGateway gateway, ConsumerGroupHeartbeatRequest request) {
        return waitValue(
                () -> {
                    ConsumerGroupHeartbeatResponse response =
                            gateway.consumerGroupHeartbeat(request).get(30, TimeUnit.SECONDS);
                    ApiError error = ApiError.fromErrorMessage(response);
                    if (error.error() == Errors.CONSUMER_GROUP_OWNER_LOADING
                            || error.error() == Errors.CONSUMER_GROUP_OWNER_NOT_AVAILABLE) {
                        return Optional.empty();
                    }
                    assertThat(error.error())
                            .as(error.messageWithFallback())
                            .isEqualTo(Errors.NONE);
                    assertThat(response.getMemberId()).isEqualTo(request.getMemberId());
                    return Optional.of(response);
                },
                WAIT_TIMEOUT,
                "Consumer group owner did not finish loading");
    }
}
