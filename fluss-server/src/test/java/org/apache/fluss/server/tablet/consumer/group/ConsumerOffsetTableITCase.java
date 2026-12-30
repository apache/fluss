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

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.PKBasedKvRecordFactory;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.metadata.TabletServerMetadataProvider;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTableConfig.OFFSET_COMMIT_REQUIRED_ACKS;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.LEGACY_SCHEMA;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.MEMBERS_TYPE;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.managedGroup;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createTable;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newCreateTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Integration test for the consumer-offset system table. */
class ConsumerOffsetTableITCase {

    private static final String INTERNAL_LISTENER = "INTERNAL";
    private static final String CLIENT_LISTENER = "CLIENT";

    // The server caches system-table initialization, so each test needs a fresh cluster.
    private final FlussClusterExtension cluster =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setCoordinatorServerListeners(
                            String.format(
                                    "%s://localhost:0, %s://localhost:0",
                                    INTERNAL_LISTENER, CLIENT_LISTENER))
                    .setTabletServerListeners(
                            String.format(
                                    "%s://localhost:0, %s://localhost:0",
                                    INTERNAL_LISTENER, CLIENT_LISTENER))
                    .setClusterConf(clusterConfiguration())
                    .build();

    @BeforeEach
    void setUp() throws Exception {
        cluster.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        cluster.close();
    }

    @Test
    void testInternalCreationIgnoresKvRestrictionAndClusterDataLakeFormat() throws Exception {
        GroupId groupId = GroupId.of("group-with-cluster-lake-format");
        ensureConsumerOffsetTable(groupId);

        TableRegistration tableRegistration =
                cluster.getZooKeeperClient().getTable(SystemTables.CONSUMER_OFFSETS).get();
        TableConfig tableConfig = tableRegistration.getTableConfig();
        assertThat(tableConfig.getDataLakeFormat()).isEmpty();
        assertThat(tableRegistration.properties)
                .doesNotContainKey(ConfigOptions.TABLE_DATALAKE_FORMAT.key());

        ConsumerOffsetSchema offsetSchema = new ConsumerOffsetSchema();
        int standardBucket =
                BucketingFunction.of(tableConfig.getDataLakeFormat().orElse(null))
                        .bucketing(
                                offsetSchema.encodeGroupBucketKey(groupId),
                                tableRegistration.bucketCount);
        assertThat(offsetSchema.bucketFor(groupId, tableRegistration.bucketCount))
                .isEqualTo(standardBucket);
    }

    @Test
    void testOnlineEvolutionAndGroupMetadataPersistence() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder(newConsumerOffsetTableDescriptor())
                        .schema(LEGACY_SCHEMA)
                        .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.WAL)
                        .build();
        long tableId = createTable(cluster, SystemTables.CONSUMER_OFFSETS, descriptor);
        TableBucket bucket = new TableBucket(tableId, 0);
        cluster.waitUntilAllReplicaReady(bucket);
        TabletServer server = cluster.getTabletServerById(cluster.waitAndGetLeader(bucket));
        Replica replica = server.getReplicaManager().getReplicaOrException(bucket);
        TabletServerGateway gateway = cluster.newTabletServerClientForNode(server.getServerId());
        assertThat(replica.getLatestSchemaInfo().getSchema()).isEqualTo(LEGACY_SCHEMA);
        int legacyId = replica.getLatestSchemaInfo().getSchemaId();
        GroupId simple = GroupId.of("legacy-group");
        TableBucket source = new TableBucket(42L, 0);
        writeLegacyOffsets(gateway, replica, legacyId, simple, source);

        // Listing goes directly to every tablet server without owner discovery.
        assertThat(
                        gateway.listConsumerGroups(new ListConsumerGroupsRequest())
                                .get(30, SECONDS)
                                .getGroupsList())
                .extracting(group -> group.getGroupId())
                .containsExactly(simple.getGroupId());
        assertThat(replica.getLatestSchemaInfo().getSchemaId()).isEqualTo(legacyId);

        // Discovery must upgrade even when the old layout was already pushed to the server.
        ensureConsumerOffsetTable(simple);
        TableInfo updated = cluster.getMetadataManager().getTable(SystemTables.CONSUMER_OFFSETS);
        assertThat(updated.getTableId()).isEqualTo(tableId);
        assertThat(updated.getSchemaId()).isEqualTo(legacyId + 1);
        assertThat(updated.getSchema().getColumns()).hasSize(12);
        assertThat(updated.getSchema().getColumn("members").getDataType()).isEqualTo(MEMBERS_TYPE);
        assertThat(updated.getSchema()).isEqualTo(ConsumerOffsetSchema.getTableSchema());
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(replica.getLatestSchemaInfo()).isEqualTo(updated.getSchemaInfo()));

        ConsumerGroupManager manager = newGroupManager(server);
        assertThat(manager.ensureTableAsync().get(30, SECONDS).getSchemaInfo())
                .isEqualTo(updated.getSchemaInfo());
        ConsumerGroupMetadataRecord marker = ConsumerGroupMetadataRecord.simple(simple);
        assertThat(manager.scanGroupMetadata(replica)).containsExactly(marker);
        assertThat(manager.handleGetConsumerOffsets(simple, replica, null).get(30, SECONDS))
                .containsEntry(source, new ConsumerOffsetAndMetadata(15L, "old"));
        assertThat(
                        manager.localLeader(bucket)
                                .renewOffsets(simple, singletonList(source))
                                .get(30, SECONDS))
                .containsExactly(source);
        assertThat(
                        manager.handleGetConsumerOffsets(simple, replica, singletonList(source))
                                .get(30, SECONDS))
                .containsEntry(source, new ConsumerOffsetAndMetadata(15L, "old"));

        GroupId managed = GroupId.of("managed-group");
        ConsumerGroupMetadataRecord record = managedGroup(managed);
        long before = replica.getLogTablet().localLogEndOffset();
        manager.persistGroupMetadata(record).get(30, SECONDS);
        assertThat(replica.getLogTablet().localLogEndOffset()).isEqualTo(before + 1);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(manager.scanGroupMetadata(replica)).containsExactlyInAnyOrder(marker, record);

        // Only a simple group needs a marker on every commit.
        ConsumerOffsetAndMetadata offset = new ConsumerOffsetAndMetadata(25L, "new");
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets = singletonMap(source, offset);
        assertThat(
                        manager.handleCommitConsumerOffsets(simple, replica, offsets, marker)
                                .get(30, SECONDS))
                .containsEntry(source, Errors.NONE);
        assertThat(
                        manager.handleCommitConsumerOffsets(managed, replica, offsets, null)
                                .get(30, SECONDS))
                .containsEntry(source, Errors.NONE);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        for (GroupId group : Arrays.asList(simple, managed)) {
            assertThat(manager.handleGetConsumerOffsets(group, replica, null).get(30, SECONDS))
                    .containsEntry(source, offset);
        }
        assertThat(manager.scanGroupMetadata(replica)).containsExactlyInAnyOrder(marker, record);
        assertThat(manager.handleListConsumerGroups(true)).containsExactly(simple.getGroupId());
        assertThat(manager.handleListConsumerGroups(false))
                .containsExactlyInAnyOrder(simple.getGroupId(), managed.getGroupId());

        ConsumerGroupMetadataRecord renewed =
                ConsumerGroupMetadataRecord.of(
                        managed,
                        record.getGroupEpoch(),
                        record.getTargetAssignmentEpoch(),
                        record.getAssignorName(),
                        record.getGroupStateTimestamp() + 1,
                        record.getMembers());
        ConsumerOffsetAndMetadata advanced = new ConsumerOffsetAndMetadata(26L, "renewed");
        long priorEnd = replica.getLogTablet().localLogEndOffset();
        assertThat(
                        manager.handleCommitConsumerOffsets(
                                        managed, replica, singletonMap(source, advanced), renewed)
                                .get(30, SECONDS))
                .containsEntry(source, Errors.NONE);
        assertThat(replica.getLogTablet().localLogEndOffset()).isEqualTo(priorEnd + 2);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(manager.scanGroupMetadata(replica)).containsExactlyInAnyOrder(marker, renewed);
        assertThat(manager.handleGetConsumerOffsets(managed, replica, null).get(30, SECONDS))
                .containsEntry(source, advanced);
    }

    @Test
    void testRenewOnlyExistingOffsetsForSelectedBuckets() throws Exception {
        GroupId groupId = GroupId.of("idle-buckets");
        ensureConsumerOffsetTable(groupId);
        TabletServer server =
                cluster.getTabletServerById(cluster.getTabletServerNodes().iterator().next().id());
        ConsumerGroupManager manager = newGroupManager(server);
        manager.ensureTableAsync().get(30, SECONDS);
        TableBucket owner = manager.ownerBucket(groupId);
        Replica replica = cluster.waitAndGetLeaderReplica(owner);
        ConsumerGroupMetadataStore.Leader leader = manager.localLeader(owner);
        assertThat(leader).isNotNull();
        TableBucket idle = new TableBucket(43L, 99L, 1);
        TableBucket unpartitioned = new TableBucket(42L, 0);
        TableBucket recent = new TableBucket(43L, 99L, 2);
        TableBucket missing = new TableBucket(43L, 100L, 1);
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets =
                ImmutableMap.of(
                        idle, new ConsumerOffsetAndMetadata(88L, "watermark=12"),
                        unpartitioned, new ConsumerOffsetAndMetadata(38L, null),
                        recent, new ConsumerOffsetAndMetadata(42L, ""));
        ConsumerGroupMetadataRecord group = managedGroup(groupId);
        assertThat(leader.commitOffsets(groupId, offsets, group).get(30, SECONDS))
                .isEqualTo(
                        ImmutableMap.of(
                                idle,
                                Errors.NONE,
                                unpartitioned,
                                Errors.NONE,
                                recent,
                                Errors.NONE));
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);

        // WAL mode appends one row per upsert, including a verbatim rewrite for TTL.
        long before = replica.getLogTablet().localLogEndOffset();
        assertThat(
                        leader.renewOffsets(groupId, Arrays.asList(idle, missing, unpartitioned))
                                .get(30, SECONDS))
                .containsExactlyInAnyOrder(idle, unpartitioned);
        assertThat(leader.renewOffsets(groupId, singletonList(missing)).get(30, SECONDS)).isEmpty();
        assertThat(replica.getLogTablet().localLogEndOffset()).isEqualTo(before + 2);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(manager.handleGetConsumerOffsets(groupId, replica, null).get(30, SECONDS))
                .isEqualTo(offsets);
        assertThat(manager.scanGroupMetadata(replica)).containsExactly(group);
    }

    @Test
    void testExternalRequestCannotCreateSystemTable() throws Exception {
        // RpcClient caches connections by server uid, so close a possible internal-listener
        // connection before connecting to the same coordinator through the client listener.
        cluster.getRpcClient()
                .disconnect(cluster.getCoordinatorServerNode(CLIENT_LISTENER).uid())
                .get();
        AdminGateway externalGateway = cluster.newCoordinatorClient(CLIENT_LISTENER);
        TableDescriptor tableDescriptor = newConsumerOffsetTableDescriptor();

        assertSystemTableCreationRejected(
                externalGateway, SystemTables.CONSUMER_OFFSETS, tableDescriptor, false);
        assertSystemTableCreationRejected(
                externalGateway,
                TablePath.of(SystemTables.SYSTEM_DATABASE, "unknown_table"),
                tableDescriptor,
                false);

        ensureConsumerOffsetTable(GroupId.of("group-before-external-idempotent-create"));
        assertSystemTableCreationRejected(
                externalGateway, SystemTables.CONSUMER_OFFSETS, tableDescriptor, true);
    }

    private static void writeLegacyOffsets(
            TabletServerGateway gateway,
            Replica replica,
            int schemaId,
            GroupId group,
            TableBucket source)
            throws Exception {
        PKBasedKvRecordFactory rows =
                PKBasedKvRecordFactory.of(
                        LEGACY_SCHEMA.getRowType(), LEGACY_SCHEMA.getPrimaryKeyIndexes());
        Object[] marker = {2, group.getGroupId(), -1L, -1L, -1, -1L, null};
        Object[] offset = {
            1, group.getGroupId(), source.getTableId(), -1L, source.getBucket(), 15L, "old"
        };
        KvRecordBatch batch =
                KvRecordBatchFactory.of(schemaId)
                        .ofRecords(rows.ofRecord(marker), rows.ofRecord(offset));
        TableBucket bucket = replica.getTableBucket();
        PutKvRequest request =
                newPutKvRequest(
                        bucket.getTableId(),
                        bucket.getBucket(),
                        OFFSET_COMMIT_REQUIRED_ACKS,
                        batch);
        assertThat(gateway.putKv(request).get(30, SECONDS).getBucketsRespsList())
                .extracting(result -> result.hasErrorCode())
                .containsExactly(false);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
    }

    private ConsumerGroupManager newGroupManager(TabletServer server) {
        return new ConsumerGroupManager(
                server.getServerId(),
                server.getReplicaManager(),
                ConsumerOffsetTableConfig.from(clusterConfiguration()),
                cluster.getZooKeeperClient(),
                cluster.getMetadataManager(),
                server.getMetadataCache(),
                new TabletServerMetadataProvider(
                        cluster.getZooKeeperClient(),
                        cluster.getMetadataManager(),
                        server.getMetadataCache()),
                cluster.newCoordinatorClient(INTERNAL_LISTENER),
                Runnable::run);
    }

    private void ensureConsumerOffsetTable(GroupId groupId) throws Exception {
        ServerNode tabletServer = cluster.getTabletServerNodes().iterator().next();
        TabletServerGateway gateway = cluster.newTabletServerClientForNode(tabletServer.id());

        retry(
                Duration.ofMinutes(1),
                () -> {
                    try {
                        FindConsumerGroupOwnerResponse response =
                                gateway.findConsumerGroupOwner(
                                                new FindConsumerGroupOwnerRequest()
                                                        .setGroupId(groupId.getGroupId()))
                                        .get();
                        assertThat(response.getOwner().getNodeId()).isEqualTo(tabletServer.id());
                        assertThat(
                                        cluster.getZooKeeperClient()
                                                .tableExist(SystemTables.CONSUMER_OFFSETS))
                                .isTrue();
                    } catch (ExecutionException e) {
                        Throwable cause = ExceptionUtils.stripExecutionException(e);
                        if (cause instanceof ConsumerGroupOwnerNotAvailableException
                                || cause instanceof ConsumerGroupOwnerLoadingException) {
                            throw new AssertionError(cause);
                        }
                        throw e;
                    }
                });
    }

    private static void assertSystemTableCreationRejected(
            AdminGateway gateway,
            TablePath tablePath,
            TableDescriptor tableDescriptor,
            boolean ignoreIfExists) {
        assertThatThrownBy(
                        () ->
                                gateway.createTable(
                                                newCreateTableRequest(
                                                        tablePath, tableDescriptor, ignoreIfExists))
                                        .get())
                .cause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("can only be created internally");
    }

    private static TableDescriptor newConsumerOffsetTableDescriptor() {
        return TableDescriptor.builder()
                .schema(ConsumerOffsetSchema.getTableSchema())
                .logFormat(LogFormat.COMPACTED)
                .distributedBy(1, ConsumerOffsetSchema.getBucketKeyColumn())
                .build()
                .withReplicationFactor(1);
    }

    private static Configuration clusterConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(ConfigOptions.DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        configuration.set(ConfigOptions.DATALAKE_ENABLED, false);
        configuration.set(ConfigOptions.INTERNAL_LISTENER_NAME, INTERNAL_LISTENER);
        configuration.set(ConfigOptions.KV_TABLE_ALLOW_CREATION, false);
        configuration.set(ConfigOptions.OFFSETS_TABLE_REPLICATION_FACTOR, 1);
        return configuration;
    }
}
