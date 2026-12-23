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
import org.apache.fluss.metadata.SchemaInfo;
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
import org.apache.fluss.server.metadata.SystemTables;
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
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_ID;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getUpdateMetadataRequestData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toAlterTableSchemaChanges;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests initialization of complete consumer-offset table metadata. */
class ConsumerOffsetTableInitializationTest extends ReplicaTestBase {

    private static final long TABLE_ID = 100L;

    private final ManuallyTriggeredScheduledExecutorService executor =
            new ManuallyTriggeredScheduledExecutorService();
    private LakeCatalogDynamicLoader lakeCatalogLoader;
    private MetadataManager metadataManager;
    private ConsumerGroupManager tableManager;

    @BeforeEach
    void createTableManager() throws Exception {
        conf.set(ConfigOptions.OFFSETS_TABLE_NUM_BUCKETS, 50);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(ConsumerOffsetSchema.getTableSchema())
                        .distributedBy(
                                TEST_ROUTING_BUCKET_COUNT,
                                ConsumerOffsetSchema.getBucketKeyColumn())
                        .build();
        // The table exists before its schema is published.
        zkClient.registerTable(
                SystemTables.CONSUMER_OFFSETS,
                TableRegistration.newTable(
                        TABLE_ID, conf.get(ConfigOptions.REMOTE_DATA_DIR), descriptor));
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
        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());
        TableInfo original = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        TableInfo replacement = withTableId(original, TABLE_ID + 1);

        publishUpdates(new TableMetadata(original, Collections.emptyList()));
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(original);
        TableMetadata update = new TableMetadata(replacement, Collections.emptyList());
        TableMetadata staleDeletion = new TableMetadata(original, Collections.emptyList(), true);
        if (sameBatch) {
            publishUpdates(update, staleDeletion);
        } else {
            publishUpdates(update);
            publishUpdates(staleDeletion);
        }
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(replacement);
        assertThat(executor.numQueuedRunnables()).isZero();

        publishUpdates(new TableMetadata(replacement, Collections.emptyList(), true));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testLegacyDeletionInvalidatesOffsetsTableByName() throws Exception {
        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());
        TableInfo table = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        publishUpdates(new TableMetadata(table, Collections.emptyList()));
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(table);
        publishUpdates(
                new TableMetadata(withTableId(table, DELETED_TABLE_ID), Collections.emptyList()));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testLegacyReplacementInvalidatesInitializedGeneration() throws Exception {
        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchemaTest.legacySchema());
        TableInfo replacement = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        TableInfo previous =
                TableInfo.of(
                        SystemTables.CONSUMER_OFFSETS,
                        TABLE_ID - 1,
                        2,
                        TableDescriptor.builder(replacement.toTableDescriptor())
                                .schema(ConsumerOffsetSchema.getTableSchema())
                                .build(),
                        replacement.getRemoteDataDir(),
                        0L,
                        0L);
        publishUpdates(new TableMetadata(previous, Collections.emptyList()));
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(previous);
        publishUpdates(new TableMetadata(replacement, Collections.emptyList()));
        assertThat(tableManager.ensureTableAsync()).isNotDone();
    }

    @Test
    void testConcurrentAlterRequiresPublishedSchemaAndCanRetry() throws Exception {
        Schema legacy = ConsumerOffsetSchemaTest.legacySchema();
        int schemaId = zkClient.registerFirstSchema(SystemTables.CONSUMER_OFFSETS, legacy);
        TableMetadata old =
                new TableMetadata(
                        metadataManager.getTable(SystemTables.CONSUMER_OFFSETS),
                        Collections.emptyList());
        AtomicBoolean publishWinner = new AtomicBoolean();
        tableManager =
                newTableManager(
                        new TestCoordinatorGateway() {
                            /** {@inheritDoc} */
                            @Override
                            public CompletableFuture<AlterTableResponse> alterTable(
                                    AlterTableRequest request) {
                                if (publishWinner.get()) {
                                    // Another server applies the same append between our read and
                                    // the RPC error.
                                    Schema evolved = applyLegacyUpgrade(legacy, request);
                                    try {
                                        ConsumerOffsetTableInitializationTest.this.zkClient
                                                .registerSchema(
                                                        SystemTables.CONSUMER_OFFSETS,
                                                        evolved,
                                                        schemaId + 1);
                                    } catch (Exception e) {
                                        throw new AssertionError(e);
                                    }
                                }
                                return FutureUtils.completedExceptionally(
                                        new InvalidAlterTableException("Duplicate column"));
                            }
                        });
        publishUpdates(old);
        CompletableFuture<TableInfo> failed = tableManager.ensureTableAsync();
        executor.triggerAll();
        assertThatThrownBy(failed::join).hasRootCauseInstanceOf(InvalidAlterTableException.class);

        publishWinner.set(true);
        CompletableFuture<TableInfo> retried = tableManager.ensureTableAsync();
        assertThat(tableManager.ensureTableAsync()).isSameAs(retried);
        executor.triggerAll();
        assertThat(retried)
                .succeedsWithin(Duration.ofSeconds(10))
                .extracting(TableInfo::getSchema)
                .isEqualTo(ConsumerOffsetSchema.getTableSchema());
        publishUpdates(old);
        assertThat(tableManager.ensureTableAsync()).isSameAs(retried);
    }

    @Test
    void testWritesWaitForReplicaSchemaAfterUpgrade() throws Exception {
        int legacyId =
                zkClient.registerFirstSchema(
                        SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchemaTest.legacySchema());
        GroupId groupId = GroupId.of("upgrading");
        int bucketId = new ConsumerOffsetSchema().bucketFor(groupId, TEST_ROUTING_BUCKET_COUNT);
        makeKvTableAsLeader(TABLE_ID, SystemTables.CONSUMER_OFFSETS, bucketId);

        // Discovery sees the completed ALTER before UpdateMetadata reaches the local leader.
        zkClient.registerSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema(), legacyId + 1);
        CompletableFuture<TableInfo> upgraded = tableManager.ensureTableAsync();
        executor.triggerAll();
        Replica replica = tableManager.validateGroupId(groupId);
        TableBucket source = new TableBucket(1L, 0);
        ConsumerGroupMetadataRecord marker = ConsumerGroupMetadataRecord.simple(groupId);
        assertThatThrownBy(() -> tableManager.persistGroupMetadata(marker).join())
                .hasCauseInstanceOf(ConsumerGroupOwnerLoadingException.class);
        assertThat(
                        tableManager.handleCommitConsumerOffsets(
                                groupId,
                                replica,
                                Collections.singletonMap(
                                        source, new ConsumerOffsetAndMetadata(10L, null))))
                .isCompletedWithValue(
                        Collections.singletonMap(source, Errors.CONSUMER_GROUP_OWNER_LOADING));
        assertThat(
                        tableManager.handleDeleteConsumerOffsets(
                                groupId, replica, Collections.singletonList(source)))
                .isCompletedWithValue(
                        Collections.singletonMap(source, Errors.CONSUMER_GROUP_OWNER_LOADING));

        publishUpdates(new TableMetadata(upgraded.join(), Collections.emptyList()));
        assertThat(tableManager.persistGroupMetadata(marker))
                .succeedsWithin(Duration.ofSeconds(10));
    }

    @Test
    void testWriteRejectsReplacedReplicaWithSameSchemaId() throws Exception {
        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());
        TableInfo original = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        publishUpdates(new TableMetadata(original, Collections.emptyList()));
        GroupId groupId = GroupId.of("recreated");
        int bucketId = new ConsumerOffsetSchema().bucketFor(groupId, TEST_ROUTING_BUCKET_COUNT);
        makeKvTableAsLeader(TABLE_ID, SystemTables.CONSUMER_OFFSETS, bucketId);
        Replica replica = tableManager.validateGroupId(groupId);

        publishUpdates(
                new TableMetadata(withTableId(original, TABLE_ID + 1), Collections.emptyList()));
        TableBucket source = new TableBucket(1L, 0);
        assertThat(
                        tableManager.handleDeleteConsumerOffsets(
                                groupId, replica, Collections.singletonList(source)))
                .isCompletedWithValue(
                        Collections.singletonMap(source, Errors.CONSUMER_GROUP_OWNER_LOADING));
    }

    @Test
    void testRequestsShareCompleteTableMetadata() throws Exception {
        int schemaId =
                zkClient.registerFirstSchema(
                        SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());

        CompletableFuture<TableInfo> first = tableManager.ensureTableAsync();
        CompletableFuture<TableInfo> second = tableManager.ensureTableAsync();
        assertThat(first).isNotDone();
        assertThat(second).isSameAs(first);

        executor.triggerAll();

        TableInfo expected = metadataManager.getTable(SystemTables.CONSUMER_OFFSETS);
        assertThat(expected.getTableId()).isEqualTo(TABLE_ID);
        assertThat(expected.getSchemaId()).isEqualTo(schemaId);
        assertThat(expected.getNumBuckets()).isEqualTo(TEST_ROUTING_BUCKET_COUNT);
        assertThat(first).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(expected);
        assertThat(tableManager.ensureTableAsync()).isSameAs(first);
    }

    @Test
    void testFailedFindPreservesMetadataReceivedFromCoordinator() throws Exception {
        CompletableFuture<TableInfo> pending = tableManager.ensureTableAsync();
        TableInfo published =
                zkClient.getTable(SystemTables.CONSUMER_OFFSETS)
                        .get()
                        .toTableInfo(
                                SystemTables.CONSUMER_OFFSETS,
                                new SchemaInfo(ConsumerOffsetSchema.getTableSchema(), 1));
        TableMetadata update = new TableMetadata(published, Collections.emptyList());
        serverMetadataCache.updateTableMetadata(update);
        tableManager.onTableMetadataUpdate(Collections.singletonList(update));

        executor.triggerAll();
        assertThatThrownBy(pending::join)
                .cause()
                .isInstanceOf(ConsumerGroupOwnerNotAvailableException.class);
        assertThat(tableManager.ensureTableAsync()).isCompletedWithValue(published);
        assertThat(executor.numQueuedRunnables()).isZero();
    }

    @Test
    void testIncompleteMetadataCanBeRetried() throws Exception {
        CompletableFuture<TableInfo> failed = tableManager.ensureTableAsync();
        executor.triggerAll();
        assertThatThrownBy(failed::get)
                .cause()
                .isInstanceOf(ConsumerGroupOwnerNotAvailableException.class);

        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());
        CompletableFuture<TableInfo> retried = tableManager.ensureTableAsync();
        assertThat(retried).isNotSameAs(failed).isNotDone();
        executor.triggerAll();

        assertThat(retried)
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(metadataManager.getTable(SystemTables.CONSUMER_OFFSETS));
    }

    private static Schema applyLegacyUpgrade(Schema legacy, AlterTableRequest request) {
        List<TableChange> changes = toAlterTableSchemaChanges(request);
        assertThat(changes).hasSize(5);
        TableChange.AddColumn members = (TableChange.AddColumn) changes.get(4);
        assertThat(members.getName()).isEqualTo("members");
        assertThat(members.getDataType()).isEqualTo(ConsumerOffsetSchemaTest.MEMBERS_TYPE);
        return SchemaUpdate.applySchemaChanges(legacy, changes);
    }

    private static TableInfo withTableId(TableInfo info, long tableId) {
        return TableInfo.of(
                info.getTablePath(),
                tableId,
                info.getSchemaId(),
                info.toTableDescriptor(),
                info.getRemoteDataDir(),
                info.getCreatedTime(),
                info.getModifiedTime());
    }

    private void publishUpdates(TableMetadata... updates) {
        UpdateMetadataRequest request =
                makeUpdateMetadataRequest(
                        null,
                        0,
                        Collections.emptySet(),
                        Arrays.asList(updates),
                        Collections.emptyList());
        ClusterMetadata metadata = getUpdateMetadataRequestData(request);
        serverMetadataCache.updateClusterMetadata(metadata);
        tableManager.onTableMetadataUpdate(metadata.getTableMetadataList());
    }
}
