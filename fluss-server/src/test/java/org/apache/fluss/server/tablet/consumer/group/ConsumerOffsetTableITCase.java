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
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.ListConsumerGroupsRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.metadata.TabletServerMetadataProvider;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.utils.ExceptionUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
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
        Schema legacy = ConsumerOffsetSchemaTest.legacySchema();
        long tableId =
                createTable(
                        cluster,
                        SystemTables.CONSUMER_OFFSETS,
                        TableDescriptor.builder(newConsumerOffsetTableDescriptor())
                                .schema(legacy)
                                .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.WAL)
                                .build());
        TableBucket bucket = new TableBucket(tableId, 0);
        cluster.waitUntilAllReplicaReady(bucket);
        TabletServer server = cluster.getTabletServerById(cluster.waitAndGetLeader(bucket));
        Replica replica = server.getReplicaManager().getReplicaOrException(bucket);
        assertThat(replica.getLatestSchemaInfo().getSchema()).isEqualTo(legacy);
        int legacyId = replica.getLatestSchemaInfo().getSchemaId();
        GroupId simple = GroupId.of("legacy-group");
        TableBucket source = new TableBucket(42L, 0);
        ConsumerOffsetSchema codec = new ConsumerOffsetSchema();
        KvRecordFactory rows = KvRecordFactory.of(legacy.getRowType());
        KvRecordBatch batch =
                KvRecordBatchFactory.of(legacyId)
                        .ofRecords(
                                rows.ofRecord(
                                        codec.encodeGroupMetadataKey(simple),
                                        new Object[] {
                                            2, simple.getGroupId(), -1L, -1L, -1, -1L, null
                                        }),
                                rows.ofRecord(
                                        codec.encodeOffsetKey(simple, 42L, null, 0),
                                        new Object[] {
                                            1, simple.getGroupId(), 42L, -1L, 0, 15L, "old"
                                        }));
        TabletServerGateway gateway = cluster.newTabletServerClientForNode(server.getServerId());
        PutKvResponse put =
                gateway.putKv(
                                newPutKvRequest(
                                        tableId,
                                        0,
                                        ConsumerOffsetTableConfig.OFFSET_COMMIT_REQUIRED_ACKS,
                                        batch))
                        .get(30, TimeUnit.SECONDS);
        assertThat(put.getBucketsRespsList())
                .singleElement()
                .satisfies(result -> assertThat(result.hasErrorCode()).isFalse());
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);

        // Listing goes directly to every tablet server without owner discovery.
        assertThat(
                        gateway.listConsumerGroups(new ListConsumerGroupsRequest())
                                .get(30, TimeUnit.SECONDS)
                                .getGroupsList())
                .extracting(group -> group.getGroupId())
                .containsExactly(simple.getGroupId());
        assertThat(replica.getLatestSchemaInfo().getSchemaId()).isEqualTo(legacyId);

        // Discovery must upgrade even when the old layout was already pushed to the server.
        ensureConsumerOffsetTable(simple);
        TableInfo updated = cluster.getMetadataManager().getTable(SystemTables.CONSUMER_OFFSETS);
        assertThat(updated.getTableId()).isEqualTo(tableId);
        assertThat(updated.getSchemaId()).isEqualTo(legacyId + 1);
        assertThat(updated.getSchema()).isEqualTo(ConsumerOffsetSchema.getTableSchema());
        retry(
                Duration.ofSeconds(30),
                () -> assertThat(replica.getLatestSchemaInfo()).isEqualTo(updated.getSchemaInfo()));

        ConsumerGroupManager manager =
                new ConsumerGroupManager(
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
        assertThat(manager.ensureTableAsync().get(30, TimeUnit.SECONDS).getSchemaInfo())
                .isEqualTo(updated.getSchemaInfo());
        ConsumerGroupMetadataRecord marker = ConsumerGroupMetadataRecord.simple(simple);
        assertThat(manager.scanGroupMetadata(replica)).containsExactly(marker);
        assertThat(manager.handleGetConsumerOffsets(simple, replica, null).get())
                .containsEntry(source, new ConsumerOffsetAndMetadata(15L, "old"));

        GroupId managed = GroupId.of("managed-group");
        ConsumerGroupMetadataRecord record = ConsumerOffsetSchemaTest.managedGroup(managed);
        long before = replica.getLogTablet().localLogEndOffset();
        manager.persistGroupMetadata(record).get(30, TimeUnit.SECONDS);
        assertThat(replica.getLogTablet().localLogEndOffset()).isEqualTo(before + 1);
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(manager.scanGroupMetadata(replica)).containsExactlyInAnyOrder(marker, record);

        // Exercise both a seven-column previous value and a managed assignment in the KV merger.
        ConsumerOffsetAndMetadata offset = new ConsumerOffsetAndMetadata(25L, "new");
        for (GroupId group : Arrays.asList(simple, managed)) {
            assertThat(
                            manager.handleCommitConsumerOffsets(
                                            group,
                                            replica,
                                            Collections.singletonMap(source, offset))
                                    .get(30, TimeUnit.SECONDS))
                    .containsEntry(source, Errors.NONE);
        }
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(manager.handleGetConsumerOffsets(simple, replica, null).get())
                .containsEntry(source, offset);
        assertThat(manager.handleGetConsumerOffsets(managed, replica, null).get())
                .containsEntry(source, offset);
        assertThat(manager.scanGroupMetadata(replica)).containsExactlyInAnyOrder(marker, record);
        assertThat(manager.handleListConsumerGroups())
                .containsExactlyInAnyOrder(simple.getGroupId(), managed.getGroupId());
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
