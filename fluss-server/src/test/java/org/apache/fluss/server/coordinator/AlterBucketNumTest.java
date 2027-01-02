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
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TooManyBucketsException;
import org.apache.fluss.lake.lakestorage.LakeCatalog;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.entity.TablePropertyChanges;
import org.apache.fluss.server.metadata.TabletServerResource;
import org.apache.fluss.server.zk.CuratorFrameworkWithUnhandledErrorListener;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.TabletServerRegistration;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.function.RunnableWithException;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.apache.fluss.config.ConfigOptions.DEFAULT_LISTENER_NAME;
import static org.apache.fluss.metadata.ResolvedPartitionSpec.fromPartitionName;
import static org.apache.fluss.server.utils.TableAssignmentUtils.generateAssignment;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for ALTER TABLE SET ('bucket.num' = 'N') per-partition bucket count rescale. */
class AlterBucketNumTest {

    private static final String DEFAULT_DB = "db";

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zookeeperClient;
    private static MetadataManager metadataManager;
    private static String remoteDataDir;

    @BeforeAll
    static void beforeAll() throws Exception {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        metadataManager =
                new MetadataManager(
                        zookeeperClient,
                        new Configuration(),
                        new LakeCatalogDynamicLoader(new Configuration(), null, true));

        // register coordinator server
        zookeeperClient.registerCoordinatorLeader(
                new CoordinatorAddress(
                        "1", Endpoint.fromListenersString("CLIENT://localhost:10012")));
        zookeeperClient.fenceBecomeCoordinatorLeader("1");

        // register 3 tablet servers
        for (int i = 0; i < 3; i++) {
            zookeeperClient.registerTabletServer(
                    i,
                    new TabletServerRegistration(
                            "rack" + i,
                            Collections.singletonList(
                                    new Endpoint("host" + i, 1000, DEFAULT_LISTENER_NAME)),
                            System.currentTimeMillis(),
                            TabletServerResource.unknown(),
                            null));
        }

        // create database
        metadataManager.createDatabase(DEFAULT_DB, DatabaseDescriptor.builder().build(), false);
        remoteDataDir = zookeeperClient.getDefaultRemoteDataDir();
    }

    // ====================== Lake Propagation Tests ======================

    @Test
    void testAlterBucketNumOnLakeTablePassesValidationButAbortsWithoutLakeCatalog()
            throws Exception {
        // A lake table is no longer rejected by validation; the ALTER proceeds to the lake
        // propagation, which aborts here because this harness wires no lake catalog. Covers the
        // lakeCatalog == null branch (distinct from a propagation call that fails, tested below).
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_lake_table_alter_allowed");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(metadataManager, tablePath, originalBucketCount);

        // Lake First: the ALTER validates and then attempts to propagate the new bucket count to
        // the lake side BEFORE the Fluss ZK commit. This unit-test harness has no real lake
        // catalog wired in, so the propagation step fails with a FlussRuntimeException whose
        // message clearly points at the propagation stage.
        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, 8))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("propagate ALTER bucket.num to the lake side");

        // The propagation failure aborts the ALTER BEFORE the Fluss ZK commit, so table-level and
        // pre-existing partition state must both be unchanged.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets())
                .isEqualTo(originalBucketCount);
        Optional<PartitionRegistration> pre = zookeeperClient.getPartition(tablePath, "2024-01");
        assertThat(pre).isPresent();
        assertThat(pre.get().getBucketCount()).isEqualTo(originalBucketCount);
    }

    @Test
    void testAlterBucketNumLakePropagationFailureAbortsAlter() throws Exception {
        CountingLakeCatalog stub = new CountingLakeCatalog(true);
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(stub);
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_lake_alter_persistent_fail");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(mm, tablePath, originalBucketCount);

        // A lake failure fails loud: the ALTER aborts BEFORE the Fluss ZK commit with a clear
        // error telling the operator nothing was changed on the Fluss side and to re-run the
        // ALTER once the lake is reachable.
        assertThatThrownBy(() -> alterBucketNum(mm, tablePath, 8))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("to the lake schema failed")
                .hasMessageContaining("The Fluss side was NOT changed")
                .hasMessageContaining("Re-run the same ALTER");

        // Propagation is attempted exactly once.
        assertThat(stub.attempts.get()).isEqualTo(1);

        // Lake First: the Fluss ZK commit never ran, so table-level bucket count and the
        // pre-existing partition are both unchanged.
        assertThat(mm.getTable(tablePath).getNumBuckets()).isEqualTo(originalBucketCount);
        Optional<PartitionRegistration> pre = zookeeperClient.getPartition(tablePath, "2024-01");
        assertThat(pre).isPresent();
        assertThat(pre.get().getBucketCount()).isEqualTo(originalBucketCount);
    }

    @Test
    void testAlterBucketNumLakePropagationSucceedsFirstTry() throws Exception {
        CountingLakeCatalog stub = new CountingLakeCatalog(false);
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(stub);
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_lake_alter_success");
        int newBucketCount = 8;
        createSeededLakePartitionedTable(mm, tablePath, 4);

        alterBucketNum(mm, tablePath, newBucketCount);

        // Propagation succeeded on the first attempt.
        assertThat(stub.attempts.get()).isEqualTo(1);
        assertThat(stub.lastBucketCount).isEqualTo(newBucketCount);
        assertThat(mm.getTable(tablePath).getNumBuckets()).isEqualTo(newBucketCount);
    }

    @Test
    void testAlterBucketNumSkipsLakePropagationForUnawareBucketTable() throws Exception {
        // A lake table WITHOUT bucket keys is an Unaware Bucket table in Paimon (BUCKET = -1
        // encodes the bucket MODE); propagating a positive BUCKET would flip its mode. The
        // propagation must be skipped entirely while the Fluss-side rescale still succeeds.
        CountingLakeCatalog stub = new CountingLakeCatalog(false);
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(stub);
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_lake_alter_unaware_skip");
        int originalBucketCount = 4;
        int newBucketCount = 8;
        TableDescriptor unawareLakeTable =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .build())
                        .distributedBy(originalBucketCount)
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT.key(), "paimon")
                        .build()
                        .withReplicationFactor(3);
        mm.createTable(
                tablePath,
                remoteDataDir,
                unawareLakeTable,
                generateAssignment(originalBucketCount, 3, getTabletServers()),
                false);

        alterBucketNum(mm, tablePath, newBucketCount);

        // no call ever reached the lake catalog, and the Fluss side still rescaled
        assertThat(stub.attempts.get()).isEqualTo(0);
        assertThat(mm.getTable(tablePath).getNumBuckets()).isEqualTo(newBucketCount);
    }

    private static MetadataManager buildMetadataManagerWithLakeCatalog(LakeCatalog catalog) {
        return buildMetadataManagerWithLakeCatalog(catalog, DataLakeFormat.PAIMON);
    }

    /** Builds a metadata manager with the catalog under test, independently of plugin discovery. */
    private static MetadataManager buildMetadataManagerWithLakeCatalog(
            LakeCatalog catalog, DataLakeFormat format) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.DATALAKE_ENABLED, true);
        conf.set(ConfigOptions.DATALAKE_FORMAT, format);

        LakeCatalogDynamicLoader.LakeCatalogContainer container =
                new LakeCatalogDynamicLoader.LakeCatalogContainer(conf, null, false) {
                    @Override
                    public LakeCatalog getLakeCatalog() {
                        return catalog;
                    }
                };
        LakeCatalogDynamicLoader loader =
                new LakeCatalogDynamicLoader(new Configuration(), null, true) {
                    @Override
                    public LakeCatalogContainer getLakeCatalogContainer() {
                        return container;
                    }
                };
        return new MetadataManager(zookeeperClient, conf, loader);
    }

    /**
     * Creates a lake-enabled, partitioned Fixed Bucket table with the given original bucket count
     * and seeds one pre-existing partition "2024-01" carrying that bucket count.
     */
    private static void createSeededLakePartitionedTable(
            MetadataManager mm, TablePath tablePath, int originalBucketCount) throws Exception {
        createSeededLakePartitionedTable(mm, tablePath, originalBucketCount, false);
    }

    private static void createSeededLakePartitionedTable(
            MetadataManager mm,
            TablePath tablePath,
            int originalBucketCount,
            boolean historicalPartitionEnabled)
            throws Exception {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .build())
                        .distributedBy(originalBucketCount, "a")
                        .partitionedBy("b")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT.key(), "paimon")
                        // the historical partition requires auto-partitioning
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "true")
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY.key(), "b")
                        .property(
                                ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT.key(),
                                AutoPartitionTimeUnit.DAY.toString());
        if (historicalPartitionEnabled) {
            builder.property(
                    ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED.key(), "true");
        }
        TableDescriptor lakeTable = builder.build().withReplicationFactor(3);
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        mm.createTable(tablePath, remoteDataDir, lakeTable, tableAssignment, false);
        TableInfo tableInfo = mm.getTable(tablePath);
        mm.createPartition(
                tablePath,
                tableInfo.getTableId(),
                remoteDataDir,
                new PartitionAssignment(
                        tableInfo.getTableId(), tableAssignment.getBucketAssignments()),
                fromPartitionName(tableInfo.getPartitionKeys(), "2024-01"),
                false,
                originalBucketCount);
    }

    /**
     * A stub lake catalog that counts bucket-count propagations and can simulate transient faults.
     */
    private static final class CountingLakeCatalog implements LakeCatalog {
        private final AtomicInteger attempts = new AtomicInteger();
        private final boolean failing;
        private volatile Integer lastBucketCount;

        CountingLakeCatalog(boolean failing) {
            this.failing = failing;
        }

        @Override
        public void createTable(
                TablePath tablePath, TableDescriptor tableDescriptor, Context context) {
            // not used by these tests
        }

        @Override
        public void alterTable(
                TablePath tablePath, List<TableChange> tableChanges, Context context) {
            for (TableChange change : tableChanges) {
                if (change instanceof TableChange.ModifyBucketCount) {
                    attempts.incrementAndGet();
                    if (failing) {
                        throw new RuntimeException("simulated transient lake failure");
                    }
                    lastBucketCount = ((TableChange.ModifyBucketCount) change).getNewBucketCount();
                }
            }
        }
    }

    @Test
    void testAlterBucketNumRejectedOnNonPartitionedTable() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_non_partitioned_reject");
        TableDescriptor logTable =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .build())
                        .distributedBy(4)
                        .build()
                        .withReplicationFactor(3);

        TableAssignment tableAssignment = generateAssignment(4, 3, getTabletServers());
        metadataManager.createTable(tablePath, remoteDataDir, logTable, tableAssignment, false);

        // ALTER bucket.num on non-partitioned table should be rejected
        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, 8))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Cannot alter 'bucket.num' on non-partitioned table");
    }

    @Test
    void testAlterBucketNumRejectedOnHistoricalPartitionTable() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_reject_rescale_on_historical");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(metadataManager, tablePath, originalBucketCount, true);

        // The rejection happens during validation, before the lake propagation, so the default
        // manager without a lake catalog never reaches the propagation failure.
        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, 8))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("with historical partition enabled")
                .hasMessageContaining("not supported yet");

        // The bucket layout is untouched: neither the count nor the epoch moved.
        TableInfo afterTableInfo = metadataManager.getTable(tablePath);
        assertThat(afterTableInfo.getNumBuckets()).isEqualTo(originalBucketCount);
        assertThat(afterTableInfo.getBucketCountEpoch()).isEqualTo(0L);
        Optional<PartitionRegistration> partition =
                zookeeperClient.getPartition(tablePath, "2024-01");
        assertThat(partition).isPresent();
        assertThat(partition.get().getBucketCount()).isEqualTo(originalBucketCount);
    }

    @Test
    void testEnableLakeAfterRescaleUsesBackfilledFormat() throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "test_backfill_lake_format_after_rescale");
        // A legacy log table without bucket keys can enable tiering after the cluster gains
        // a lake catalog. The table does not yet carry its own lake format.
        metadataManager.createTable(path, remoteDataDir, partitionedLogTable(3), null, false);
        alterBucketNum(metadataManager, path, 4);

        MetadataManager iceberg =
                buildMetadataManagerWithLakeCatalog(
                        new CountingLakeCatalog(false), DataLakeFormat.ICEBERG);
        AtomicInteger beforeUpdates = new AtomicInteger();
        assertThatThrownBy(() -> enableDataLake(iceberg, path, beforeUpdates))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Only Paimon");
        assertThat(beforeUpdates).hasValue(0);
        assertThat(iceberg.getTable(path).getTableConfig().isDataLakeEnabled()).isFalse();

        MetadataManager paimon =
                buildMetadataManagerWithLakeCatalog(new CountingLakeCatalog(false));
        enableDataLake(paimon, path, beforeUpdates);
        assertThat(beforeUpdates).hasValue(1);
        assertThat(paimon.getTable(path).getTableConfig().getDataLakeFormat())
                .contains(DataLakeFormat.PAIMON);
    }

    private static void enableDataLake(
            MetadataManager manager, TablePath path, AtomicInteger beforeUpdates) {
        String key = ConfigOptions.TABLE_DATALAKE_ENABLED.key();
        TablePropertyChanges.Builder builder = TablePropertyChanges.builder();
        builder.setTableProperty(key, "true");
        manager.alterTableProperties(
                path,
                Collections.singletonList(TableChange.set(key, "true")),
                builder.build(),
                false,
                null,
                (currentTable, updatedTable) -> beforeUpdates.incrementAndGet(),
                (currentTable, updatedTable) -> {},
                ZkVersion.MATCH_ANY_VERSION.getVersion());
    }

    @Test
    void testEnableHistoricalPartitionRejectedAfterRescale() throws Exception {
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(new CountingLakeCatalog(false));
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_reject_historical_after_rescale");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(mm, tablePath, originalBucketCount, false);

        // Rescale the table first, which advances the bucketCountEpoch.
        alterBucketNum(mm, tablePath, 8);
        assertThat(mm.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);

        // Enabling the historical partition on the rescaled table must be rejected.
        assertThatThrownBy(() -> alterHistoricalPartition(mm, tablePath, true))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Cannot enable historical partition")
                .hasMessageContaining("not supported yet");

        // The rejection left no side effects: no historical partition was created and the
        // bucket layout stays at the rescaled state.
        assertThat(zookeeperClient.getPartition(tablePath, "__historical__")).isEmpty();
        assertThat(mm.getTable(tablePath).getNumBuckets()).isEqualTo(8);
        assertThat(mm.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);
    }

    @Test
    void testEnableHistoricalPartitionRejectedAfterRescaleWhileDisabled() throws Exception {
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(new CountingLakeCatalog(false));
        TablePath tablePath =
                TablePath.of(DEFAULT_DB, "test_reject_historical_after_disable_rescale");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(mm, tablePath, originalBucketCount, true);

        // Disable the historical partition, then rescale: both steps succeed apart.
        alterHistoricalPartition(mm, tablePath, false);
        alterBucketNum(mm, tablePath, 8);
        assertThat(mm.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);

        // Re-enabling must still be rejected: the epoch never decreases, and the historical
        // partition would be created with the new count while retired lake data keeps the
        // pre-rescale layout.
        assertThatThrownBy(() -> alterHistoricalPartition(mm, tablePath, true))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Cannot enable historical partition")
                .hasMessageContaining("not supported yet");
        assertThat(mm.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);
    }

    @Test
    void testEnableHistoricalPartitionOnNeverRescaledTableSucceeds() throws Exception {
        MetadataManager mm = buildMetadataManagerWithLakeCatalog(new CountingLakeCatalog(false));
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_enable_historical_on_fresh_table");
        int originalBucketCount = 4;
        createSeededLakePartitionedTable(mm, tablePath, originalBucketCount, false);

        // A never-rescaled table (epoch 0) can still enable the historical partition.
        alterHistoricalPartition(mm, tablePath, true);
        assertThat(mm.getTable(tablePath).getTableConfig().isHistoricalPartitionEnabled()).isTrue();
    }

    @Test
    void testAlterBucketNumRejectedOnAggregationTable() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_reject_rescale_on_aggregation");
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedPrimaryKeyTable(originalBucketCount, MergeEngineType.AGGREGATION.name()),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        metadataManager.createPartition(
                tablePath,
                tableInfo.getTableId(),
                remoteDataDir,
                new PartitionAssignment(
                        tableInfo.getTableId(), tableAssignment.getBucketAssignments()),
                fromPartitionName(tableInfo.getPartitionKeys(), "2024-01"),
                false,
                originalBucketCount);

        // The rejection happens during validation, before the lake propagation, so the default
        // manager without a lake catalog never reaches the propagation step.
        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, 8))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("with merge engine 'aggregation'")
                .hasMessageContaining("not supported yet");

        // The bucket layout is untouched: neither the count nor the epoch moved.
        TableInfo afterTableInfo = metadataManager.getTable(tablePath);
        assertThat(afterTableInfo.getNumBuckets()).isEqualTo(originalBucketCount);
        assertThat(afterTableInfo.getBucketCountEpoch()).isEqualTo(0L);
        Optional<PartitionRegistration> partition =
                zookeeperClient.getPartition(tablePath, "2024-01");
        assertThat(partition).isPresent();
        assertThat(partition.get().getBucketCount()).isEqualTo(originalBucketCount);
    }

    @Test
    void testAlterMergeEngineToAggregationRejectedAfterRescale() throws Exception {
        // The reverse direction of the mutual exclusion: 'table.merge-engine' is not alterable,
        // so a rescaled table can never switch to the aggregation merge engine afterwards. If
        // altering the merge engine ever becomes supported, this test reminds that change to
        // keep rejecting the switch to aggregation on rescaled tables (epoch > 0).
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_reject_aggregation_after_rescale");
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedPrimaryKeyTable(originalBucketCount, null),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        metadataManager.createPartition(
                tablePath,
                tableInfo.getTableId(),
                remoteDataDir,
                new PartitionAssignment(
                        tableInfo.getTableId(), tableAssignment.getBucketAssignments()),
                fromPartitionName(tableInfo.getPartitionKeys(), "2024-01"),
                false,
                originalBucketCount);

        // Rescale the default-engine table first, which advances the bucketCountEpoch.
        alterBucketNum(metadataManager, tablePath, 8);
        assertThat(metadataManager.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);

        // Switching the rescaled table to the aggregation merge engine must be rejected.
        assertThatThrownBy(
                        () ->
                                alterMergeEngine(
                                        metadataManager,
                                        tablePath,
                                        MergeEngineType.AGGREGATION.name()))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("'table.merge-engine'")
                .hasMessageContaining("not supported to alter yet");

        // The merge engine is untouched and the bucket layout stays at the rescaled state.
        assertThat(metadataManager.getTable(tablePath).getTableConfig().getMergeEngineType())
                .isEmpty();
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
        assertThat(metadataManager.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);
    }

    // ========================== Success Tests ==========================

    @ParameterizedTest(name = "bucketNum {0} -> {1}")
    @CsvSource({"3, 6", "6, 3"})
    void testBackfillOnlyAffectsPartitionsWithoutBucketCount(
            int originalBucketCount, int newBucketCount) throws Exception {
        TablePath tablePath =
                TablePath.of(
                        DEFAULT_DB,
                        "test_backfill_idempotent_" + originalBucketCount + "_" + newBucketCount);
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        long tableId = tableInfo.getTableId();

        // Create two partitions with bucketCount = originalBucketCount
        PartitionAssignment partitionAssignment =
                new PartitionAssignment(tableId, tableAssignment.getBucketAssignments());
        metadataManager.createPartition(
                tablePath,
                tableId,
                remoteDataDir,
                partitionAssignment,
                fromPartitionName(tableInfo.getPartitionKeys(), "legacy"),
                false,
                originalBucketCount);
        metadataManager.createPartition(
                tablePath,
                tableId,
                remoteDataDir,
                partitionAssignment,
                fromPartitionName(tableInfo.getPartitionKeys(), "new"),
                false,
                originalBucketCount);

        // Simulate a legacy partition by overwriting its registration with null bucketCount.
        // This models a partition created before per-partition bucket count was introduced.
        Optional<PartitionRegistration> legacyReg =
                zookeeperClient.getPartition(tablePath, "legacy");
        assertThat(legacyReg).isPresent();
        PartitionRegistration nullBucketCountReg =
                new PartitionRegistration(
                        legacyReg.get().getTableId(),
                        legacyReg.get().getPartitionId(),
                        legacyReg.get().getRemoteDataDir(),
                        null);
        zookeeperClient.updatePartitionRegistration(tablePath, "legacy", nullBucketCountReg);

        // Verify: "legacy" has null bucketCount, "new" has originalBucketCount
        Optional<PartitionRegistration> beforeLegacy =
                zookeeperClient.getPartition(tablePath, "legacy");
        assertThat(beforeLegacy).isPresent();
        assertThat(beforeLegacy.get().getBucketCount()).isNull();

        Optional<PartitionRegistration> beforeNew = zookeeperClient.getPartition(tablePath, "new");
        assertThat(beforeNew).isPresent();
        assertThat(beforeNew.get().getBucketCount()).isEqualTo(originalBucketCount);

        // ALTER bucket.num in both directions (scale-up 3->6 and scale-down 6->3)
        alterBucketNum(metadataManager, tablePath, newBucketCount);

        // Verify: table-level bucket count was updated and persisted in ZK
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(newBucketCount);

        // Verify: "legacy" was backfilled with actual bucket count (from old table bucket count)
        Optional<PartitionRegistration> afterLegacy =
                zookeeperClient.getPartition(tablePath, "legacy");
        assertThat(afterLegacy).isPresent();
        assertThat(afterLegacy.get().getBucketCount()).isEqualTo(originalBucketCount);

        // Verify: "new" still has the original bucketCount (not overwritten to the new value)
        Optional<PartitionRegistration> afterNew = zookeeperClient.getPartition(tablePath, "new");
        assertThat(afterNew).isPresent();
        assertThat(afterNew.get().getBucketCount()).isEqualTo(originalBucketCount);
    }

    @Test
    void testPartitionCreatedInsideAlterWindowKeepsItsOwnBucketCount() throws Exception {
        // A partition created between the backfill enumeration and the commit is not part of the
        // backfill, so it must keep the bucket count of the assignment it was created with.
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_vs_create_occ");
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        long tableId = tableInfo.getTableId();

        // an existing partition created with the original bucket count (4)
        PartitionAssignment partitionAssignment =
                new PartitionAssignment(tableId, tableAssignment.getBucketAssignments());
        metadataManager.createPartition(
                tablePath,
                tableId,
                remoteDataDir,
                partitionAssignment,
                fromPartitionName(tableInfo.getPartitionKeys(), "2024-01"),
                false,
                originalBucketCount);

        // The concurrent partition is created with the original count, mirroring a creation that
        // read the table registration before the ALTER committed.
        MetadataManager alterManager =
                metadataManagerOver(
                        zkClientRunningBeforeFirstCommit(
                                () ->
                                        metadataManager.createPartition(
                                                tablePath,
                                                tableId,
                                                remoteDataDir,
                                                new PartitionAssignment(
                                                        tableId,
                                                        tableAssignment.getBucketAssignments()),
                                                fromPartitionName(
                                                        tableInfo.getPartitionKeys(), "2024-02"),
                                                false,
                                                originalBucketCount)));

        alterBucketNum(alterManager, tablePath, 8);

        // The ALTER committed the new table-level count.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);

        // Both partitions keep a count consistent with the assignment they were created with.
        assertPartitionCountMatchesAssignment(tablePath, "2024-01", originalBucketCount);
        assertPartitionCountMatchesAssignment(tablePath, "2024-02", originalBucketCount);
    }

    /**
     * Asserts the partition's persisted bucket count equals both its assignment size and {@code
     * expected}.
     */
    private static void assertPartitionCountMatchesAssignment(
            TablePath tablePath, String partitionName, int expected) throws Exception {
        Optional<PartitionRegistration> partition =
                zookeeperClient.getPartition(tablePath, partitionName);
        assertThat(partition).isPresent();
        Optional<PartitionAssignment> assignment =
                zookeeperClient.getPartitionAssignment(partition.get().getPartitionId());
        assertThat(assignment).isPresent();
        assertThat(partition.get().getBucketCount())
                .isEqualTo(assignment.get().getBucketAssignments().size())
                .isEqualTo(expected);
    }

    private enum StaleFence {
        TABLE_VERSION,
        PARTITION_VERSION,
        COORDINATOR_EPOCH
    }

    @ParameterizedTest
    @EnumSource(StaleFence.class)
    void testBackfillCommitRejectsStaleFence(StaleFence fence) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_fence_" + fence.name().toLowerCase());
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                tableAssignment,
                false);

        String partitionName = "2024-01";
        if (fence == StaleFence.PARTITION_VERSION) {
            TableInfo tableInfo = metadataManager.getTable(tablePath);
            metadataManager.createPartition(
                    tablePath,
                    tableInfo.getTableId(),
                    remoteDataDir,
                    new PartitionAssignment(
                            tableInfo.getTableId(), tableAssignment.getBucketAssignments()),
                    fromPartitionName(tableInfo.getPartitionKeys(), partitionName),
                    false,
                    originalBucketCount);
        }

        // Capture fresh versions, then make exactly the fenced dimension stale (simulating a
        // concurrent read-modify-write or a deposed coordinator).
        ZooKeeperClient.VersionedData<TableRegistration> table =
                zookeeperClient.getTableWithVersion(tablePath).get();
        int tableVersion = table.zkVersion();
        Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills =
                new HashMap<>();
        int epochVersion = ZkVersion.MATCH_ANY_VERSION.getVersion();
        switch (fence) {
            case TABLE_VERSION:
                zookeeperClient.updateTable(tablePath, table.data());
                break;
            case PARTITION_VERSION:
                ZooKeeperClient.VersionedData<PartitionRegistration> partition =
                        zookeeperClient.getPartitionWithVersion(tablePath, partitionName).get();
                zookeeperClient.updatePartitionRegistration(
                        tablePath, partitionName, partition.data());
                backfills.put(partitionName, partition);
                break;
            case COORDINATOR_EPOCH:
                epochVersion = zookeeperClient.getCurrentEpoch().getCoordinatorEpochZkVersion() + 1;
                break;
        }

        int staleEpochVersion = epochVersion;
        assertThatThrownBy(
                        () ->
                                zookeeperClient.updateTableWithPartitionBucketCountBackfill(
                                        tablePath,
                                        table.data().newBucketCount(8),
                                        tableVersion,
                                        backfills,
                                        staleEpochVersion))
                .isInstanceOf(KeeperException.BadVersionException.class);
        // The atomic transaction rejected everything: table-level unchanged.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets())
                .isEqualTo(originalBucketCount);

        // With every dimension fresh the same commit succeeds.
        ZooKeeperClient.VersionedData<TableRegistration> freshTable =
                zookeeperClient.getTableWithVersion(tablePath).get();
        Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> freshBackfills =
                new HashMap<>();
        if (fence == StaleFence.PARTITION_VERSION) {
            freshBackfills.put(
                    partitionName,
                    zookeeperClient.getPartitionWithVersion(tablePath, partitionName).get());
        }
        zookeeperClient.updateTableWithPartitionBucketCountBackfill(
                tablePath,
                freshTable.data().newBucketCount(8),
                freshTable.zkVersion(),
                freshBackfills,
                zookeeperClient.getCurrentEpoch().getCoordinatorEpochZkVersion());
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
    }

    @ParameterizedTest(name = "newBucketNum={0}")
    @MethodSource("outOfRangeBucketNums")
    void testAlterBucketNumRejectedOutOfRange(
            int newBucketNum, Class<? extends Throwable> expectedException, String message)
            throws Exception {
        TablePath tablePath =
                TablePath.of(DEFAULT_DB, "test_alter_bucket_num_out_of_range_" + newBucketNum);
        int originalBucketCount = 4;
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                generateAssignment(originalBucketCount, 3, getTabletServers()),
                false);

        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, newBucketNum))
                .isInstanceOf(expectedException)
                .hasMessageContaining(message);
        // table-level bucket count unchanged
        assertThat(metadataManager.getTable(tablePath).getNumBuckets())
                .isEqualTo(originalBucketCount);
    }

    private static Stream<Arguments> outOfRangeBucketNums() {
        return Stream.of(
                Arguments.of(0, InvalidAlterTableException.class, "at least 1"),
                Arguments.of(
                        ConfigOptions.MAX_BUCKET_NUM.defaultValue() + 1,
                        TooManyBucketsException.class,
                        "exceeding the maximum"));
    }

    @Test
    void testAlterBucketNumRetriesOnceThenSucceeds() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_bucket_num_retry_success");
        int originalBucketCount = 4;
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                generateAssignment(originalBucketCount, 3, getTabletServers()),
                false);

        // A ZK client that throws BadVersion on the first bucket-count commit, then delegates.
        // This deterministically exercises the retry loop in alterTableProperties: attempt 1
        // hits BadVersion, attempt 2 re-reads a fresh version and commits successfully.
        AtomicInteger commitCalls = new AtomicInteger();
        MetadataManager retryMetadataManager =
                metadataManagerOver(zkClientFailingCommits(1, commitCalls));

        alterBucketNum(retryMetadataManager, tablePath, 8);

        // The retry loop must have re-invoked the commit exactly once after the injected failure.
        assertThat(commitCalls.get()).isEqualTo(2);
        // Table-level bucket count is now the new value, confirming the retried attempt succeeded.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
    }

    @Test
    void testAlterBucketNumFailsAfterMaxRetries() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_bucket_num_retry_exhaust");
        int originalBucketCount = 4;
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                generateAssignment(originalBucketCount, 3, getTabletServers()),
                false);

        // Every commit throws BadVersion so the retry loop exhausts its budget and wraps the
        // failure into FlussRuntimeException with the "after 3 retries" message.
        AtomicInteger commitCalls = new AtomicInteger();
        MetadataManager exhaustRetryManager =
                metadataManagerOver(zkClientFailingCommits(Integer.MAX_VALUE, commitCalls));

        assertThatThrownBy(() -> alterBucketNum(exhaustRetryManager, tablePath, 8))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("after 3 retries")
                .hasCauseInstanceOf(KeeperException.BadVersionException.class);
        // Commit was attempted exactly MAX_ALTER_TABLE_RETRIES=3 times.
        assertThat(commitCalls.get()).isEqualTo(3);
        // Nothing was persisted.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets())
                .isEqualTo(originalBucketCount);
    }

    @Test
    void testAlterBackfillUsesOldTableCountWithoutAssignmentLookup() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_bucket_num_no_assign_lookup");
        int originalBucketCount = 4;
        String legacyPartition = "2024-02";
        createTableWithLegacyPartition(tablePath, legacyPartition);

        AtomicInteger assignmentReads = new AtomicInteger();
        Configuration wrapperConfig = new Configuration();
        wrapperConfig.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        ZooKeeperClient noAssignmentReadClient =
                new ZooKeeperClient(sharedZkWrapper(), wrapperConfig) {
                    @Override
                    public Optional<PartitionAssignment> getPartitionAssignment(long partitionId) {
                        assignmentReads.incrementAndGet();
                        return Optional.empty();
                    }
                };
        MetadataManager manager = metadataManagerOver(noAssignmentReadClient);

        alterBucketNum(manager, tablePath, 8);

        assertThat(assignmentReads).hasValue(0);
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
        assertPartitionCountMatchesAssignment(tablePath, legacyPartition, originalBucketCount);
    }

    @Test
    void testAlterRejectsMissingPartitionCountAfterEpochAdvanced() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_missing_count_after_rescale");
        String partitionName = "2024-03";
        createTableWithLegacyPartition(tablePath, partitionName);

        alterBucketNum(metadataManager, tablePath, 8);
        assertThat(metadataManager.getTable(tablePath).getBucketCountEpoch()).isEqualTo(1L);

        PartitionRegistration registration =
                zookeeperClient.getPartition(tablePath, partitionName).get();
        zookeeperClient.updatePartitionRegistration(
                tablePath,
                partitionName,
                new PartitionRegistration(
                        registration.getTableId(),
                        registration.getPartitionId(),
                        registration.getRemoteDataDir(),
                        null));

        assertThatThrownBy(() -> alterBucketNum(metadataManager, tablePath, 16))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("has no persisted bucket count after bucket count epoch 1");
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
    }

    @Test
    void testAlterRetriesOnConcurrentPartitionDeleteNoNode() throws Exception {
        // A partition deleted after the backfill enumeration but before the transaction commit
        // makes the commit fail with NoNode. The ALTER must re-read the metadata, skip the
        // vanished partition on retry, and succeed — not fail permanently.
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_no_node_retry");
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        long tableId = tableInfo.getTableId();

        String victimPartition = "2024-01";
        metadataManager.createPartition(
                tablePath,
                tableId,
                remoteDataDir,
                new PartitionAssignment(tableId, tableAssignment.getBucketAssignments()),
                fromPartitionName(tableInfo.getPartitionKeys(), victimPartition),
                false,
                originalBucketCount);

        MetadataManager noNodeManager =
                metadataManagerOver(
                        zkClientNoNodeOnce(
                                () -> {
                                    try {
                                        // The concurrent delete wins the race just before commit.
                                        metadataManager.dropPartition(
                                                tableInfo,
                                                ResolvedPartitionSpec.fromPartitionName(
                                                        tableInfo.getPartitionKeys(),
                                                        victimPartition),
                                                true);
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                }));

        alterBucketNum(noNodeManager, tablePath, 8);

        // The retry re-enumerated without the deleted partition and committed successfully.
        assertThat(metadataManager.getTable(tablePath).getNumBuckets()).isEqualTo(8);
        assertThat(zookeeperClient.getPartition(tablePath, victimPartition)).isEmpty();
    }

    @Test
    void testAlterFailsCleanlyWhenTableDeletedMidAlter() throws Exception {
        // When the table itself is dropped while an ALTER is in flight, the next retry must
        // surface a clear TableNotExistException instead of an opaque ZK error.
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test_alter_table_gone");
        int originalBucketCount = 4;
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                generateAssignment(originalBucketCount, 3, getTabletServers()),
                false);

        MetadataManager tableGoneManager =
                metadataManagerOver(
                        zkClientNoNodeOnce(
                                () -> {
                                    try {
                                        metadataManager.dropTable(tablePath, true);
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                }));

        assertThatThrownBy(() -> alterBucketNum(tableGoneManager, tablePath, 8))
                .isInstanceOf(TableNotExistException.class);
    }

    // ========================== Helpers ==========================

    private static TabletServerInfo[] getTabletServers() {
        return new TabletServerInfo[] {
            new TabletServerInfo(0, "rack0"),
            new TabletServerInfo(1, "rack1"),
            new TabletServerInfo(2, "rack2")
        };
    }

    /** A partitioned log table: INT column "a", STRING partition key "dt". */
    private static TableDescriptor partitionedLogTable(int bucketCount) {
        return TableDescriptor.builder()
                .schema(
                        Schema.newBuilder()
                                .column("a", DataTypes.INT())
                                .column("dt", DataTypes.STRING())
                                .build())
                .distributedBy(bucketCount)
                .partitionedBy("dt")
                .build()
                .withReplicationFactor(3);
    }

    /**
     * A partitioned primary key table: INT key "a", STRING partition key "b" (also part of the
     * primary key); the merge engine property is set only when the given value is not null.
     */
    private static TableDescriptor partitionedPrimaryKeyTable(int bucketCount, String mergeEngine) {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .primaryKey("a", "b")
                                        .build())
                        .distributedBy(bucketCount)
                        .partitionedBy("b");
        if (mergeEngine != null) {
            builder.property(ConfigOptions.TABLE_MERGE_ENGINE.key(), mergeEngine);
        }
        return builder.build().withReplicationFactor(3);
    }

    private static void alterMergeEngine(
            MetadataManager manager, TablePath tablePath, String mergeEngine) {
        String key = ConfigOptions.TABLE_MERGE_ENGINE.key();
        TablePropertyChanges.Builder builder = TablePropertyChanges.builder();
        builder.setTableProperty(key, mergeEngine);
        manager.alterTableProperties(
                tablePath,
                Collections.singletonList(TableChange.set(key, mergeEngine)),
                builder.build(),
                false,
                null,
                (currentTable, updatedTable) -> {},
                (currentTable, updatedTable) -> {},
                ZkVersion.MATCH_ANY_VERSION.getVersion());
    }

    private static void alterBucketNum(
            MetadataManager manager, TablePath tablePath, int newBucketCount) {
        manager.alterBucketCount(
                tablePath, newBucketCount, false, null, ZkVersion.MATCH_ANY_VERSION.getVersion());
    }

    private static void alterHistoricalPartition(
            MetadataManager manager, TablePath tablePath, boolean enable) {
        String key = ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED.key();
        TablePropertyChanges.Builder builder = TablePropertyChanges.builder();
        List<TableChange> changes = new ArrayList<>();
        if (enable) {
            builder.setTableProperty(key, "true");
            changes.add(TableChange.set(key, "true"));
        } else {
            builder.resetTableProperty(key);
            changes.add(TableChange.reset(key));
        }
        manager.alterTableProperties(
                tablePath,
                changes,
                builder.build(),
                false,
                null,
                (currentTable, updatedTable) -> {},
                (currentTable, updatedTable) -> {},
                ZkVersion.MATCH_ANY_VERSION.getVersion());
    }

    /**
     * Creates a partitioned log table with one partition whose persisted bucket count is then
     * cleared, so an ALTER bucket.num must enter the backfill path for it. Returns the partition
     * id.
     */
    private static long createTableWithLegacyPartition(TablePath tablePath, String partitionName)
            throws Exception {
        int originalBucketCount = 4;
        TableAssignment tableAssignment =
                generateAssignment(originalBucketCount, 3, getTabletServers());
        metadataManager.createTable(
                tablePath,
                remoteDataDir,
                partitionedLogTable(originalBucketCount),
                tableAssignment,
                false);
        TableInfo tableInfo = metadataManager.getTable(tablePath);
        metadataManager.createPartition(
                tablePath,
                tableInfo.getTableId(),
                remoteDataDir,
                new PartitionAssignment(
                        tableInfo.getTableId(), tableAssignment.getBucketAssignments()),
                fromPartitionName(tableInfo.getPartitionKeys(), partitionName),
                false,
                originalBucketCount);
        ZooKeeperClient.VersionedData<PartitionRegistration> versioned =
                zookeeperClient.getPartitionWithVersion(tablePath, partitionName).get();
        zookeeperClient.updatePartitionRegistration(
                tablePath,
                partitionName,
                new PartitionRegistration(
                        versioned.data().getTableId(),
                        versioned.data().getPartitionId(),
                        versioned.data().getRemoteDataDir(),
                        null));
        return versioned.data().getPartitionId();
    }

    /** Builds a MetadataManager over a decorated ZK client sharing the test cluster. */
    private static MetadataManager metadataManagerOver(ZooKeeperClient decoratedClient) {
        return new MetadataManager(
                decoratedClient,
                new Configuration(),
                new LakeCatalogDynamicLoader(new Configuration(), null, true));
    }

    /** Shares the test ZK connection so decorating subclasses can override single methods. */
    private static CuratorFrameworkWithUnhandledErrorListener sharedZkWrapper() {
        return zookeeperClient.getCuratorFrameworkWrapper();
    }

    /**
     * A ZK client sharing the test connection whose bucket-count commit throws BadVersion for the
     * first {@code failures} calls (counted in {@code commitCalls}) and delegates afterwards.
     */
    private static ZooKeeperClient zkClientFailingCommits(int failures, AtomicInteger commitCalls)
            throws Exception {
        Configuration wrapperConfig = new Configuration();
        wrapperConfig.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        return new ZooKeeperClient(sharedZkWrapper(), wrapperConfig) {
            @Override
            public void updateTableWithPartitionBucketCountBackfill(
                    TablePath tp,
                    TableRegistration reg,
                    int expectedTableZkVersion,
                    Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills,
                    int expectedCoordinatorEpochZkVersion)
                    throws Exception {
                if (commitCalls.getAndIncrement() < failures) {
                    throw new KeeperException.BadVersionException();
                }
                super.updateTableWithPartitionBucketCountBackfill(
                        tp,
                        reg,
                        expectedTableZkVersion,
                        backfills,
                        expectedCoordinatorEpochZkVersion);
            }
        };
    }

    /**
     * A ZK client sharing the test connection whose first bucket-count commit performs {@code
     * beforeFirstCommit} and then throws NoNode, simulating a concurrent delete winning the race
     * just before the commit; later calls delegate.
     */
    private static ZooKeeperClient zkClientNoNodeOnce(Runnable beforeFirstCommit) throws Exception {
        Configuration wrapperConfig = new Configuration();
        wrapperConfig.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        return new ZooKeeperClient(sharedZkWrapper(), wrapperConfig) {
            private boolean failed;

            @Override
            public void updateTableWithPartitionBucketCountBackfill(
                    TablePath tp,
                    TableRegistration reg,
                    int expectedTableZkVersion,
                    Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills,
                    int expectedCoordinatorEpochZkVersion)
                    throws Exception {
                if (!failed) {
                    failed = true;
                    beforeFirstCommit.run();
                    throw new KeeperException.NoNodeException(ZkData.TableZNode.path(tp));
                }
                super.updateTableWithPartitionBucketCountBackfill(
                        tp,
                        reg,
                        expectedTableZkVersion,
                        backfills,
                        expectedCoordinatorEpochZkVersion);
            }
        };
    }

    /**
     * A ZK client sharing the test connection that runs {@code beforeFirstCommit} right before the
     * first bucket-count commit and then delegates, giving a deterministic interleaving without
     * injecting a failure.
     */
    private static ZooKeeperClient zkClientRunningBeforeFirstCommit(RunnableWithException action)
            throws Exception {
        Configuration wrapperConfig = new Configuration();
        wrapperConfig.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        return new ZooKeeperClient(sharedZkWrapper(), wrapperConfig) {
            private boolean ran;

            @Override
            public void updateTableWithPartitionBucketCountBackfill(
                    TablePath tp,
                    TableRegistration reg,
                    int expectedTableZkVersion,
                    Map<String, ZooKeeperClient.VersionedData<PartitionRegistration>> backfills,
                    int expectedCoordinatorEpochZkVersion)
                    throws Exception {
                if (!ran) {
                    ran = true;
                    action.run();
                }
                super.updateTableWithPartitionBucketCountBackfill(
                        tp,
                        reg,
                        expectedTableZkVersion,
                        backfills,
                        expectedCoordinatorEpochZkVersion);
            }
        };
    }
}
