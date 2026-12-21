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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.AlterTableResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.coordinator.SchemaUpdate;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataProvider;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptySet;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.metadata.SystemTables.CONSUMER_OFFSETS;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_ID;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.LEGACY_SCHEMA;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.MEMBERS_TYPE;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.managedGroup;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getUpdateMetadataRequestData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toAlterTableSchemaChanges;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests initialization of complete consumer-offset table metadata. */
class ConsumerOffsetTableInitializationTest extends ReplicaTestBase {

    private static final long TABLE_ID = 100L;
    private static final Schema CURRENT_SCHEMA = ConsumerOffsetSchema.getTableSchema();
    private static final TableDescriptor DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(CURRENT_SCHEMA)
                    .distributedBy(
                            TEST_ROUTING_BUCKET_COUNT, ConsumerOffsetSchema.getBucketKeyColumn())
                    .build();
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private static final Map<TableBucket, Errors> LOADING =
            singletonMap(SOURCE, Errors.CONSUMER_GROUP_OWNER_LOADING);

    private final ManuallyTriggeredScheduledExecutorService executor =
            new ManuallyTriggeredScheduledExecutorService();
    private TableRegistration registration;
    private LakeCatalogDynamicLoader lakeCatalogLoader;
    private MetadataManager metadataManager;
    private ConsumerGroupManager tableManager;

    @BeforeEach
    void createTableManager() throws Exception {
        conf.set(ConfigOptions.OFFSETS_TABLE_NUM_BUCKETS, 50);
        // The table exists before its schema is published.
        registration =
                TableRegistration.newTable(
                        TABLE_ID, conf.get(ConfigOptions.REMOTE_DATA_DIR), DESCRIPTOR);
        zkClient.registerTable(CONSUMER_OFFSETS, registration);
        lakeCatalogLoader = new LakeCatalogDynamicLoader(conf, null, true);
        metadataManager = new MetadataManager(zkClient, conf, lakeCatalogLoader);
        tableManager = newTableManager(testCoordinatorGateway);
    }

    private ConsumerGroupManager newTableManager(CoordinatorGateway gateway) {
        return new ConsumerGroupManager(
                TABLET_SERVER_ID,
                replicaManager,
                ConsumerOffsetTableConfig.from(conf),
                zkClient,
                metadataManager,
                serverMetadataCache,
                new TabletServerMetadataProvider(zkClient, metadataManager, serverMetadataCache),
                gateway,
                executor);
    }

    @AfterEach
    void closeLakeCatalogLoader() throws Exception {
        if (lakeCatalogLoader != null) {
            lakeCatalogLoader.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDelayedDeletionPreservesRecreatedOffsetsTable(boolean sameBatch) throws Exception {
        TableInfo original = initializeTable();
        TableInfo replacement = currentTable(TABLE_ID + 1, original.getSchemaId());
        TableMetadata update = new TableMetadata(replacement, emptyList());
        TableMetadata staleDeletion = new TableMetadata(original, emptyList(), true);
        if (sameBatch) {
            publishUpdates(update, staleDeletion);
        } else {
            publishUpdates(update);
            publishUpdates(staleDeletion);
        }
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(replacement);
        assertThat(executor.numQueuedRunnables()).isZero();

        publishUpdates(new TableMetadata(replacement, emptyList(), true));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testLegacyDeletionInvalidatesOffsetsTableByName() throws Exception {
        TableInfo table = initializeTable();
        publishTable(currentTable(DELETED_TABLE_ID, table.getSchemaId()));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testLegacyReplacementInvalidatesInitializedGeneration() throws Exception {
        zkClient.registerFirstSchema(CONSUMER_OFFSETS, LEGACY_SCHEMA);
        TableInfo previous = currentTable(TABLE_ID - 1, 2);
        publishTable(previous);
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(previous);
        publishTable(metadataManager.getTable(CONSUMER_OFFSETS));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testConcurrentAlterRequiresPublishedSchemaAndCanRetry() throws Exception {
        int schemaId = zkClient.registerFirstSchema(CONSUMER_OFFSETS, LEGACY_SCHEMA);
        TableInfo old = metadataManager.getTable(CONSUMER_OFFSETS);

        /** Simulates a concurrent server publishing the same columns before our RPC fails. */
        class ConcurrentAlterGateway extends TestCoordinatorGateway {
            boolean publishWinner;

            /** {@inheritDoc} */
            @Override
            public CompletableFuture<AlterTableResponse> alterTable(AlterTableRequest request) {
                if (publishWinner) {
                    publishUpgrade(request, schemaId + 1);
                }
                return FutureUtils.completedExceptionally(
                        new InvalidAlterTableException("Duplicate column"));
            }
        }

        ConcurrentAlterGateway gateway = new ConcurrentAlterGateway();
        tableManager = newTableManager(gateway);
        publishTable(old);
        CompletableFuture<TableInfo> failed = tableManager.ensureTableAsync();
        executor.triggerAll();
        assertThatThrownBy(failed::join).hasRootCauseInstanceOf(InvalidAlterTableException.class);

        gateway.publishWinner = true;
        CompletableFuture<TableInfo> retried = tableManager.ensureTableAsync();
        assertThat(tableManager.ensureTableAsync()).isSameAs(retried);
        executor.triggerAll();
        assertThat(retried)
                .succeedsWithin(Duration.ofSeconds(10))
                .extracting(TableInfo::getSchema)
                .isEqualTo(CURRENT_SCHEMA);
        publishTable(old);
        assertThat(tableManager.ensureTableAsync()).isSameAs(retried);
    }

    @Test
    void testWritesWaitForReplicaSchemaAfterUpgrade() throws Exception {
        int legacyId = zkClient.registerFirstSchema(CONSUMER_OFFSETS, LEGACY_SCHEMA);
        GroupId groupId = GroupId.of("upgrading");
        makeOffsetsLeader(groupId);

        // Discovery sees the completed ALTER before UpdateMetadata reaches the local leader.
        zkClient.registerSchema(CONSUMER_OFFSETS, CURRENT_SCHEMA, legacyId + 1);
        CompletableFuture<TableInfo> upgraded = tableManager.ensureTableAsync();
        executor.triggerAll();
        Replica replica = tableManager.validateGroupId(groupId);
        ConsumerGroupMetadataRecord record = managedGroup(groupId);
        assertThatThrownBy(() -> tableManager.persistGroupMetadata(record).join())
                .hasCauseInstanceOf(ConsumerGroupOwnerLoadingException.class);
        Map<TableBucket, ConsumerOffsetAndMetadata> offsets =
                singletonMap(SOURCE, new ConsumerOffsetAndMetadata(10L, null));
        assertThat(tableManager.handleCommitConsumerOffsets(groupId, replica, offsets, record))
                .isCompletedWithValue(LOADING);
        assertThat(
                        tableManager.handleDeleteConsumerOffsets(
                                groupId, replica, singletonList(SOURCE)))
                .isCompletedWithValue(LOADING);

        publishTable(upgraded.join());
        assertThat(tableManager.persistGroupMetadata(record))
                .succeedsWithin(Duration.ofSeconds(10));
        flushAndWait(replica.getKvTablet(), Long.MAX_VALUE);
        assertThat(tableManager.scanGroupMetadata(replica)).containsExactly(record);
    }

    @Test
    void testWriteRejectsReplacedReplicaWithSameSchemaId() throws Exception {
        TableInfo original = initializeTable();
        GroupId groupId = GroupId.of("recreated");
        makeOffsetsLeader(groupId);
        Replica replica = tableManager.validateGroupId(groupId);

        publishTable(currentTable(TABLE_ID + 1, original.getSchemaId()));
        assertThat(
                        tableManager.handleDeleteConsumerOffsets(
                                groupId, replica, singletonList(SOURCE)))
                .isCompletedWithValue(LOADING);
    }

    @Test
    void testRequestsShareCompleteTableMetadata() throws Exception {
        int schemaId = zkClient.registerFirstSchema(CONSUMER_OFFSETS, CURRENT_SCHEMA);

        CompletableFuture<TableInfo> first = tableManager.ensureTableAsync();
        assertThat(first).isNotDone();
        assertThat(tableManager.ensureTableAsync()).isSameAs(first);

        executor.triggerAll();

        TableInfo expected = metadataManager.getTable(CONSUMER_OFFSETS);
        assertThat(expected.getTableId()).isEqualTo(TABLE_ID);
        assertThat(expected.getSchemaId()).isEqualTo(schemaId);
        assertThat(expected.getNumBuckets()).isEqualTo(TEST_ROUTING_BUCKET_COUNT);
        assertThat(first).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(expected);
        assertThat(tableManager.ensureTableAsync()).isSameAs(first);
    }

    @Test
    void testFailedFindPreservesMetadataReceivedFromCoordinator() {
        CompletableFuture<TableInfo> pending = tableManager.ensureTableAsync();
        TableInfo published = currentTable(TABLE_ID, 1);
        TableMetadata update = new TableMetadata(published, emptyList());
        serverMetadataCache.updateTableMetadata(update);
        tableManager.onTableMetadataUpdate(singletonList(update));

        executor.triggerAll();
        assertThatThrownBy(pending::join)
                .hasCauseInstanceOf(ConsumerGroupOwnerNotAvailableException.class);
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(published);
        assertThat(executor.numQueuedRunnables()).isZero();
    }

    @Test
    void testIncompleteMetadataCanBeRetried() throws Exception {
        CompletableFuture<TableInfo> failed = tableManager.ensureTableAsync();
        executor.triggerAll();
        assertThatThrownBy(failed::get)
                .hasCauseInstanceOf(ConsumerGroupOwnerNotAvailableException.class);

        zkClient.registerFirstSchema(CONSUMER_OFFSETS, CURRENT_SCHEMA);
        CompletableFuture<TableInfo> retried = tableManager.ensureTableAsync();
        assertThat(retried).isNotSameAs(failed).isNotDone();
        executor.triggerAll();

        assertThat(retried)
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(metadataManager.getTable(CONSUMER_OFFSETS));
    }

    private static void publishUpgrade(AlterTableRequest request, int schemaId) {
        List<TableChange> changes = toAlterTableSchemaChanges(request);
        assertThat(changes).hasSize(5);
        TableChange.AddColumn members = (TableChange.AddColumn) changes.get(4);
        assertThat(members.getName()).isEqualTo("members");
        assertThat(members.getDataType()).isEqualTo(MEMBERS_TYPE);
        Schema evolved = SchemaUpdate.applySchemaChanges(LEGACY_SCHEMA, changes);
        try {
            zkClient.registerSchema(CONSUMER_OFFSETS, evolved, schemaId);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private void makeOffsetsLeader(GroupId groupId) {
        int bucketId = new ConsumerOffsetSchema().bucketFor(groupId, TEST_ROUTING_BUCKET_COUNT);
        makeKvTableAsLeader(TABLE_ID, CONSUMER_OFFSETS, bucketId);
    }

    private TableInfo initializeTable() throws Exception {
        zkClient.registerFirstSchema(CONSUMER_OFFSETS, CURRENT_SCHEMA);
        TableInfo table = metadataManager.getTable(CONSUMER_OFFSETS);
        publishTable(table);
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(table);
        return table;
    }

    private TableInfo currentTable(long tableId, int schemaId) {
        return TableInfo.of(
                CONSUMER_OFFSETS,
                tableId,
                schemaId,
                DESCRIPTOR,
                registration.remoteDataDir,
                registration.createdTime,
                registration.modifiedTime);
    }

    private void publishTable(TableInfo table) {
        publishUpdates(new TableMetadata(table, emptyList()));
    }

    private void publishUpdates(TableMetadata... updates) {
        UpdateMetadataRequest request =
                makeUpdateMetadataRequest(null, 0, emptySet(), Arrays.asList(updates), emptyList());
        ClusterMetadata metadata = getUpdateMetadataRequestData(request);
        serverMetadataCache.updateClusterMetadata(metadata);
        tableManager.onTableMetadataUpdate(metadata.getTableMetadataList());
    }
}
