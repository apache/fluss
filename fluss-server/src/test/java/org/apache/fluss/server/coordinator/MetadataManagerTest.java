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
import org.apache.fluss.exception.CoordinatorEpochFencedException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.PartitionAlreadyExistsException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.entity.TablePropertyChanges;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionIdsZNode;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.testutils.common.CheckedThread;
import org.apache.fluss.testutils.common.OneShotLatch;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.indexedPartitionedTable;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests partition registration against concurrent table and database deletion. */
class MetadataManagerTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static final TablePath TABLE_PATH =
            TablePath.of("partition_registration", "test_table");
    private static final TableDescriptor TABLE_DESCRIPTOR =
            TableDescriptor.builder()
                    .schema(
                            Schema.newBuilder()
                                    .column("id", DataTypes.INT())
                                    .column("dt", DataTypes.STRING())
                                    .build())
                    .partitionedBy("dt")
                    .distributedBy(1)
                    .build();

    private ZooKeeperClient zookeeperClient;
    private MetadataManager metadataManager;
    private String remoteDataDir;
    private long tableId;

    @BeforeEach
    void beforeEach() {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        remoteDataDir = ZOO_KEEPER_EXTENSION.getCustomExtension().getRemoteDataDir();
        metadataManager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true));
        metadataManager.createDatabase(
                TABLE_PATH.getDatabaseName(), DatabaseDescriptor.EMPTY, false);
        tableId = createTable();
    }

    @AfterEach
    void afterEach() {
        ZOO_KEEPER_EXTENSION.getCustomExtension().cleanupRoot();
    }

    @Test
    void testAlterPropertiesWithLegacySequenceGroupOptions() {
        String reservedKey = "sequence-group.g.columns";
        String legacyKey = "fields.id.sequence-group";
        // Simulate metadata persisted before the option was reserved.
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "legacy_options");
        TableDescriptor legacy =
                TableDescriptor.builder(TABLE_DESCRIPTOR)
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                        .customProperty(reservedKey, "dt")
                        .customProperty(legacyKey, "dt")
                        .build();
        metadataManager.createTable(path, remoteDataDir, legacy, null, false);
        TablePropertyChanges.Builder changes = TablePropertyChanges.builder();
        changes.setCustomProperty("owner", "new-owner");
        alterProperties(path, changes.build());
        assertThat(metadataManager.getTableRegistration(path).customProperties)
                .containsEntry(reservedKey, "dt")
                .containsEntry(legacyKey, "dt")
                .containsEntry("owner", "new-owner");

        TablePropertyChanges.Builder set = TablePropertyChanges.builder();
        set.setCustomProperty(legacyKey, "other");
        assertThatThrownBy(() -> alterProperties(path, set.build()))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining(legacyKey)
                .hasMessageContaining("sequence-group.<name>.*");

        TablePropertyChanges.Builder reset = TablePropertyChanges.builder();
        reset.resetCustomProperty(legacyKey);
        alterProperties(path, reset.build());
        assertThat(metadataManager.getTableRegistration(path).customProperties)
                .doesNotContainKey(legacyKey)
                .containsEntry(reservedKey, "dt")
                .containsEntry("owner", "new-owner");
    }

    private void alterProperties(TablePath path, TablePropertyChanges changes) {
        metadataManager.alterTableProperties(
                path,
                Collections.emptyList(),
                changes,
                false,
                null,
                (current, updated) -> {},
                (current, updated) -> {},
                ZkVersion.MATCH_ANY_VERSION.getVersion());
    }

    @Test
    void testCreateFirstPartitionAndIgnoreExistingPartition() throws Exception {
        assertThat(zookeeperClient.getPartitions(TABLE_PATH)).isEmpty();
        assertThat(
                        zookeeperClient.getPartitionTombstones(
                                Collections.singletonMap(tableId, TABLE_PATH)))
                .isEmpty();
        createPartition(metadataManager, tableId, "p1", false);
        PartitionRegistration partition = zookeeperClient.getPartition(TABLE_PATH, "p1").get();
        assertThat(partition.getTableId()).isEqualTo(tableId);
        assertThat(
                        zookeeperClient
                                .getPartitionAssignment(partition.getPartitionId())
                                .get()
                                .getTableId())
                .isEqualTo(tableId);

        createPartition(metadataManager, tableId, "p1", true);
        assertThat(zookeeperClient.getPartition(TABLE_PATH, "p1")).contains(partition);
        assertThatThrownBy(() -> createPartition(metadataManager, tableId, "p1", false))
                .isInstanceOf(PartitionAlreadyExistsException.class);
    }

    @Test
    void testDropIndexesRetriesRecreatedTableBeforeFencing() throws Exception {
        createIndexedTableWithPartition();
        zookeeperClient.ensureEpochZnodeExists();
        int stale = zookeeperClient.getCurrentEpoch().getCoordinatorEpochZkVersion();
        zookeeperClient.fenceBecomeCoordinatorLeader("next");
        AtomicInteger schemaReads = new AtomicInteger();
        MetadataManager staleManager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true)) {
                    @Override
                    public SchemaInfo getLatestSchema(TablePath path) {
                        if (schemaReads.incrementAndGet() == 1) {
                            createIndexedTableWithPartition();
                        }
                        return super.getLatestSchema(path);
                    }
                };

        assertThatThrownBy(
                        () ->
                                staleManager.dropIndexes(
                                        TABLE_PATH,
                                        Collections.singletonList("by_id"),
                                        false,
                                        stale))
                .isInstanceOf(CoordinatorEpochFencedException.class);
        assertThat(schemaReads.get()).isGreaterThan(1);
        assertThat(zookeeperClient.getIndexRegistration(TABLE_PATH, "by_id")).isPresent();
    }

    @Test
    void testDropIndexes() throws Exception {
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "indexed_drop");
        metadataManager.dropIndexes(
                path,
                Collections.singletonList("by_a"),
                true,
                ZkVersion.MATCH_ANY_VERSION.getVersion());
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .index("by_a", "a")
                        .index("by_b", "b")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "id")
                        .build()
                        .withReplicationFactor(1);
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        Map<String, TableAssignment> assignments = new HashMap<>();
        assignments.put("by_a", assignment);
        assignments.put("by_b", assignment);
        int epoch = ZkVersion.MATCH_ANY_VERSION.getVersion();
        metadataManager.createTableWithIndexes(
                path, remoteDataDir, descriptor, assignment, assignments, epoch, false);
        TableInfo before = metadataManager.getTable(path);
        long indexId = zookeeperClient.getIndexRegistration(path, "by_a").get().getIndexTableId();
        assertThatThrownBy(
                        () ->
                                metadataManager.dropIndexes(
                                        path, Arrays.asList("by_a", "missing"), true, epoch))
                .isInstanceOf(InvalidAlterTableException.class);
        assertThatThrownBy(
                        () ->
                                metadataManager.dropIndexes(
                                        path, Arrays.asList("by_a", "by_a"), false, epoch))
                .isInstanceOf(InvalidAlterTableException.class);
        zookeeperClient.ensureEpochZnodeExists();
        int stale = zookeeperClient.getCurrentEpoch().getCoordinatorEpochZkVersion();
        zookeeperClient.fenceBecomeCoordinatorLeader("next");
        assertThatThrownBy(
                        () ->
                                metadataManager.dropIndexes(
                                        path, Collections.singletonList("by_a"), false, stale))
                .isInstanceOf(CoordinatorEpochFencedException.class);

        CompletableFuture<Void> start = new CompletableFuture<>();
        Runnable dropIndex =
                () ->
                        metadataManager.dropIndexes(
                                path, Collections.singletonList("by_a"), false, epoch);
        CompletableFuture<Void> first = start.thenRunAsync(dropIndex);
        CompletableFuture<Void> second = start.thenRunAsync(dropIndex);
        start.complete(null);
        assertThatThrownBy(() -> CompletableFuture.allOf(first, second).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidAlterTableException.class);
        assertThat(first.isCompletedExceptionally())
                .isNotEqualTo(second.isCompletedExceptionally());
        TableInfo after = metadataManager.getTable(path);
        assertThat(after.getSchemaId()).isEqualTo(before.getSchemaId() + 1);
        assertThat(after.getSchema().getColumns()).isEqualTo(before.getSchema().getColumns());
        assertThat(after.getSchema().getIndexes()).containsExactly(schema.getIndexes().get(1));
        assertThat(zookeeperClient.getIndexRegistration(path, "by_a")).isEmpty();
        assertThat(zookeeperClient.getIndexRegistration(path, "by_b")).isPresent();
        assertThat(zookeeperClient.getTableAssignment(indexId)).isPresent();

        CompletableFuture<Void> drop =
                CompletableFuture.runAsync(
                        () ->
                                metadataManager.dropIndexes(
                                        path, Collections.singletonList("by_b"), false, epoch));
        metadataManager.alterTableSchema(
                path,
                Collections.singletonList(
                        TableChange.addColumn(
                                "added", DataTypes.INT(), null, TableChange.ColumnPosition.last())),
                false,
                null);
        drop.get(10, TimeUnit.SECONDS);
        TableInfo evolved = metadataManager.getTable(path);
        assertThat(evolved.getSchemaId()).isEqualTo(after.getSchemaId() + 2);
        assertThat(evolved.getSchema().getColumnNames()).containsExactly("id", "a", "b", "added");
        assertThat(evolved.getSchema().getIndexes()).isEmpty();
    }

    @Test
    void testIndexBucketCountsSurviveMainTableAlter() throws Exception {
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "indexed_alter");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("dt", DataTypes.STRING())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id", "dt")
                        .index(
                                "by_a",
                                IndexType.SECONDARY,
                                Collections.singletonList("a"),
                                IndexVisibility.SYNC,
                                2)
                        .index("by_b", "b")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("dt")
                        .distributedBy(4, "id")
                        .build()
                        .withReplicationFactor(1);
        Map<String, TableAssignment> assignments = new HashMap<>();
        assignments.put(
                "by_a",
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(0))
                        .add(1, BucketAssignment.of(0))
                        .build());
        assignments.put(
                "by_b",
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(0))
                        .add(1, BucketAssignment.of(0))
                        .add(2, BucketAssignment.of(0))
                        .add(3, BucketAssignment.of(0))
                        .build());
        metadataManager.createTableWithIndexes(
                path,
                remoteDataDir,
                descriptor,
                null,
                assignments,
                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                false);
        metadataManager.alterBucketCount(
                path, 8, false, null, ZkVersion.MATCH_ANY_VERSION.getVersion());
        assertThat(metadataManager.getTable(path).getNumBuckets()).isEqualTo(8);
        Map<String, IndexRegistration> indexes =
                zookeeperClient.getIndexRegistrations(path, schema);
        assertThat(
                        metadataManager
                                .resolvePhysicalTableInfo(
                                        path, indexes.get("by_a").getIndexTableId())
                                .getNumBuckets())
                .isEqualTo(2);
        assertThat(
                        metadataManager
                                .resolvePhysicalTableInfo(
                                        path, indexes.get("by_b").getIndexTableId())
                                .getNumBuckets())
                .isEqualTo(4);
    }

    private static TableDescriptor indexedDescriptor() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .index("idx_value", "value")
                        .build();
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(1)
                .build()
                .withReplicationFactor(1);
    }

    @Test
    void testIncompleteMainTableAssignmentIsRejected() {
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "incomplete_assignment");
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        TableAssignment indexAssignment =
                TableAssignment.builder()
                        .add(0, BucketAssignment.of(0))
                        .add(1, BucketAssignment.of(0))
                        .add(2, BucketAssignment.of(0))
                        .build();
        assertThatThrownBy(
                        () ->
                                metadataManager.createTableWithIndexes(
                                        path,
                                        remoteDataDir,
                                        indexedDescriptor().withBucketCount(3),
                                        assignment,
                                        Collections.singletonMap("idx_value", indexAssignment),
                                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid bucket assignment for table");
    }

    @Test
    void testIgnoreIfExistsDoesNotSkipUninitializedTable() throws Exception {
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "uninitialized");
        TableDescriptor descriptor = indexedDescriptor();
        zookeeperClient.registerFirstSchema(path, descriptor.getSchema());
        assertThat(zookeeperClient.tableExist(path)).isFalse();
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        assertThatThrownBy(
                        () ->
                                metadataManager.createTableWithIndexes(
                                        path,
                                        remoteDataDir,
                                        descriptor,
                                        assignment,
                                        Collections.singletonMap("idx_value", assignment),
                                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                        true))
                .isInstanceOf(FlussRuntimeException.class)
                .hasCauseInstanceOf(KeeperException.NodeExistsException.class);
    }

    @Test
    void testResolvePhysicalIndexChecksMainTableGeneration() throws Exception {
        TablePath path = TablePath.of(TABLE_PATH.getDatabaseName(), "indexed");
        TableDescriptor descriptor = indexedDescriptor();
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        long mainId =
                metadataManager.createTableWithIndexes(
                        path,
                        remoteDataDir,
                        descriptor,
                        assignment,
                        Collections.singletonMap("idx_value", assignment),
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
        IndexRegistration index =
                zookeeperClient
                        .getIndexRegistrations(path, descriptor.getSchema())
                        .get("idx_value");
        long indexId = index.getIndexTableId();
        assertThat(metadataManager.resolvePhysicalTableInfo(path, mainId).isIndexTable()).isFalse();
        IndexTableInfo indexInfo =
                (IndexTableInfo) metadataManager.resolvePhysicalTableInfo(path, indexId);
        assertThat(indexInfo.getMainTableId()).isEqualTo(mainId);
        assertThat(indexInfo.getIndexName()).isEqualTo("idx_value");

        IndexRegistration stale =
                new IndexRegistration(
                        mainId + 100, indexId, 1, index.getProperties(), remoteDataDir);
        zookeeperClient
                .getCuratorClient()
                .setData()
                .forPath(IndexZNode.path(path, "idx_value"), IndexZNode.encode(stale));
        assertThatThrownBy(() -> metadataManager.resolvePhysicalTableInfo(path, indexId))
                .isInstanceOf(TableNotExistException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConcurrentIndexedPartitionDeletionKeepsMissingPartitionSemantics(boolean ignore)
            throws Exception {
        TableInfo table = createIndexedTableWithPartition();
        MetadataManager manager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true)) {
                    @Override
                    Optional<PartitionRegistration> getOptionalPartitionRegistration(
                            TablePath path, String name) {
                        Optional<PartitionRegistration> registered =
                                super.getOptionalPartitionRegistration(path, name);
                        metadataManager.dropPartition(table, p1(), false);
                        return registered;
                    }
                };
        if (ignore) {
            manager.dropPartition(table, p1(), true);
        } else {
            assertThatThrownBy(() -> manager.dropPartition(table, p1(), false))
                    .isInstanceOf(PartitionNotExistException.class);
        }
    }

    @Test
    void testIndexedDeletionRequiresBaselineAndCurrentTable() throws Exception {
        TableInfo previous = createIndexedTableWithPartition();
        String path = PartitionTombstoneZNode.path(TABLE_PATH, previous.getTableId());
        zookeeperClient.getCuratorClient().delete().forPath(path);
        assertThatThrownBy(() -> metadataManager.dropPartition(previous, p1(), true))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining(path);
        assertThat(zookeeperClient.getPartition(TABLE_PATH, "p1")).isPresent();

        TableInfo replacement = createIndexedTableWithPartition();
        assertThatThrownBy(() -> metadataManager.dropPartition(previous, p1(), true))
                .isInstanceOf(TableNotExistException.class);
        assertThat(zookeeperClient.getPartition(TABLE_PATH, "p1").get().getTableId())
                .isEqualTo(replacement.getTableId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLatePartitionRegistrationAfterDrop(boolean dropDatabase) throws Exception {
        dropTableOrDatabase(metadataManager, dropDatabase);

        for (boolean ignoreIfExists : new boolean[] {false, true}) {
            assertThatThrownBy(
                            () -> createPartition(metadataManager, tableId, "p1", ignoreIfExists))
                    .isInstanceOf(TableNotExistException.class);
        }
        assertThat(zookeeperClient.getTable(TABLE_PATH)).isEmpty();
        assertThat(zookeeperClient.getPartitions(TABLE_PATH)).isEmpty();
        assertThat(zookeeperClient.getChildren(PartitionIdsZNode.path())).isEmpty();
        assertThat(zookeeperClient.databaseExists(TABLE_PATH.getDatabaseName()))
                .isEqualTo(!dropDatabase);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLatePartitionRegistrationAfterTableRecreation(boolean ignoreIfExists)
            throws Exception {
        metadataManager.dropTable(TABLE_PATH, false);
        long newTableId = createTable();
        assertThat(newTableId).isNotEqualTo(tableId);

        assertThatThrownBy(() -> createPartition(metadataManager, tableId, "p1", ignoreIfExists))
                .isInstanceOf(TableNotExistException.class);
        assertThat(zookeeperClient.getPartitions(TABLE_PATH)).isEmpty();
        assertThat(zookeeperClient.getChildren(PartitionIdsZNode.path())).isEmpty();

        createPartition(metadataManager, newTableId, "p1", false);
        PartitionRegistration partition = zookeeperClient.getPartition(TABLE_PATH, "p1").get();
        List<String> assignments = zookeeperClient.getChildren(PartitionIdsZNode.path());
        // Validate the table identity before ignoreIfExists or PartitionAlreadyExists handling.
        assertThatThrownBy(() -> createPartition(metadataManager, tableId, "p1", ignoreIfExists))
                .isInstanceOf(TableNotExistException.class);
        assertThat(zookeeperClient.getPartition(TABLE_PATH, "p1")).contains(partition);
        assertThat(partition.getTableId()).isEqualTo(newTableId);
        assertThat(zookeeperClient.getChildren(PartitionIdsZNode.path()))
                .containsExactlyInAnyOrderElementsOf(assignments);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDropWaitsForValidatedPartitionRegistration(boolean dropDatabase) throws Exception {
        OneShotLatch tableValidated = new OneShotLatch();
        OneShotLatch continueRegistration = new OneShotLatch();
        MetadataManager blockingManager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true)) {
                    @Override
                    Optional<PartitionRegistration> getOptionalPartitionRegistration(
                            TablePath tablePath, String partitionName) {
                        Optional<PartitionRegistration> partition =
                                super.getOptionalPartitionRegistration(tablePath, partitionName);
                        // Table identity is already validated. Pause before writing the partition.
                        tableValidated.trigger();
                        continueRegistration.awaitQuietly();
                        return partition;
                    }
                };
        CheckedThread creation =
                new CheckedThread("partition-creation") {
                    @Override
                    public void go() {
                        createPartition(blockingManager, tableId, "p1", false);
                    }
                };
        CheckedThread deletion =
                new CheckedThread("table-deletion") {
                    @Override
                    public void go() throws Exception {
                        tableValidated.await(10, TimeUnit.SECONDS);
                        dropTableOrDatabase(blockingManager, dropDatabase);
                    }
                };
        creation.start();
        deletion.start();
        try {
            tableValidated.await(10, TimeUnit.SECONDS);
            // Wait for actual contention, rather than assuming the deletion thread has run.
            waitUntil(
                    () ->
                            deletion.getState() == Thread.State.TERMINATED
                                    || waitsForThread(deletion, creation),
                    Duration.ofSeconds(10),
                    "Deletion should wait for the partition registration to finish.");
            assertThat(waitsForThread(deletion, creation)).isTrue();
            assertThat(zookeeperClient.getTable(TABLE_PATH)).isPresent();
            assertThat(zookeeperClient.getPartitions(TABLE_PATH)).isEmpty();
        } finally {
            continueRegistration.trigger();
            try {
                creation.sync(10000);
            } finally {
                deletion.sync(10000);
            }
        }
        assertThat(zookeeperClient.getTable(TABLE_PATH)).isEmpty();
        assertThat(zookeeperClient.getPartitions(TABLE_PATH)).isEmpty();
        assertThat(zookeeperClient.databaseExists(TABLE_PATH.getDatabaseName()))
                .isEqualTo(!dropDatabase);
    }

    private long createTable() {
        return metadataManager.createTable(
                TABLE_PATH, remoteDataDir, TABLE_DESCRIPTOR, null, false);
    }

    private static ResolvedPartitionSpec p1() {
        return ResolvedPartitionSpec.fromPartitionName(Collections.singletonList("dt"), "p1");
    }

    private TableInfo createIndexedTableWithPartition() {
        metadataManager.dropTable(TABLE_PATH, false);
        TableAssignment indexAssignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        long indexedTableId =
                metadataManager.createTableWithIndexes(
                        TABLE_PATH,
                        remoteDataDir,
                        indexedPartitionedTable("dt"),
                        null,
                        Collections.singletonMap("by_id", indexAssignment),
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
        createPartition(metadataManager, indexedTableId, "p1", false);
        return metadataManager.getTable(TABLE_PATH);
    }

    private void createPartition(
            MetadataManager manager, long targetTableId, String name, boolean ignoreIfExists) {
        manager.createPartition(
                TABLE_PATH,
                targetTableId,
                remoteDataDir,
                new PartitionAssignment(
                        targetTableId, Collections.singletonMap(0, BucketAssignment.of(0))),
                new ResolvedPartitionSpec(
                        Collections.singletonList("dt"), Collections.singletonList(name)),
                ignoreIfExists,
                1);
    }

    private void dropTableOrDatabase(MetadataManager manager, boolean dropDatabase) {
        if (dropDatabase) {
            manager.dropDatabase(TABLE_PATH.getDatabaseName(), false, true);
        } else {
            manager.dropTable(TABLE_PATH, false);
        }
    }

    private static boolean waitsForThread(Thread waiting, Thread owner) {
        ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(waiting.getId());
        return threadInfo != null && threadInfo.getLockOwnerId() == owner.getId();
    }
}
