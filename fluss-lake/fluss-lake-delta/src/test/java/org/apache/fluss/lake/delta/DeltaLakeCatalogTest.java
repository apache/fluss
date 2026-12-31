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

package org.apache.fluss.lake.delta;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.TableAlreadyExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.lake.delta.testutils.TestingFailingLogStore;
import org.apache.fluss.lake.delta.utils.FlussDataTypeToDeltaDataType;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.utils.CloseableIterable;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.BUCKET_NUM;
import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.creatingFlussTable;
import static org.apache.fluss.lake.delta.testutils.DeltaTestUtils.logTableDescriptor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeltaLakeCatalog}. */
class DeltaLakeCatalogTest {

    private @TempDir File tempWarehouseDir;
    private Configuration configuration;
    private Engine engine;

    @BeforeEach
    void beforeEach() {
        configuration = new Configuration();
        configuration.setString(DeltaConfig.WAREHOUSE, tempWarehouseDir.toString());
        engine = DeltaConfig.createEngine(configuration);
    }

    @Test
    void testCreateTable() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "create");
        TableDescriptor base = logTableDescriptor(false);
        // a custom property without the delta. prefix is mirrored like the Fluss options
        TableDescriptor descriptor =
                base.withProperties(
                        base.getProperties(), Collections.singletonMap("owner", "fluss-team"));

        catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        Snapshot snapshot =
                TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                        .build(engine);
        assertThat(snapshot.getVersion()).isEqualTo(0L);
        assertThat(snapshot.getSchema().fieldNames()).containsExactly("a", "b", "c", "tags", "ts");
        assertThat(snapshot.getProtocol().getWriterFeatures()).contains("domainMetadata");
        // Fluss properties are mirrored with the fluss. prefix, like Paimon and Iceberg do
        assertThat(snapshot.getTableProperties())
                .containsEntry("fluss." + ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "true")
                .containsEntry("fluss.owner", "fluss-team")
                .doesNotContainKeys(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "owner");

        // creating the same table again is a no-op
        catalog.createTable(tablePath, descriptor, new TestingLakeCatalogContext());
        assertThat(
                        TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                                .build(engine)
                                .getVersion())
                .isEqualTo(0L);

        // but a different schema at the same path fails
        TableDescriptor otherSchema =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("x", DataTypes.INT()).build())
                        .distributedBy(1)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath, otherSchema, new TestingLakeCatalogContext()))
                .isInstanceOf(TableAlreadyExistException.class);
    }

    @Test
    void testCreateUnsupportedTables() {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);

        TableDescriptor pkTable =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .primaryKey("a")
                                        .build())
                        .distributedBy(1)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "pk"),
                                        pkTable,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("primary key");

        TableDescriptor bytesPartition =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("p", DataTypes.BYTES())
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(1)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "bytes_partition"),
                                        bytesPartition,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("doesn't support partition key 'p' of type BYTES");

        TableDescriptor onlyPartitionKeys =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("p1", DataTypes.STRING())
                                        .column("p2", DataTypes.STRING())
                                        .build())
                        .partitionedBy("p1", "p2")
                        .distributedBy(1)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "only_partition_keys"),
                                        onlyPartitionKeys,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("all columns");

        TableDescriptor timeColumn =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("t", DataTypes.TIME()).build())
                        .distributedBy(1)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "time"),
                                        timeColumn,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("TIME");

        TableDescriptor autoCompaction =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION, true)
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "auto_compaction"),
                                        autoCompaction,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key());

        TableDescriptor unknownDeltaProperty =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .customProperty("delta.targetFileSize", "128mb")
                        .build();
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "unknown_delta_property"),
                                        unknownDeltaProperty,
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("delta.targetFileSize");

        // Kernel knows the property but can't parse the value
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        TablePath.of("fluss", "invalid_delta_property"),
                                        deltaPropertyDescriptor("delta.checkpointInterval", "abc"),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("abc");
    }

    @Test
    void testCreateTableOnExistingTableWithoutDomainMetadata() {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "no_domain_metadata");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .build();
        TableManager.buildCreateTableTransaction(
                        DeltaConfig.tablePath(configuration, tablePath),
                        FlussDataTypeToDeltaDataType.toDeltaSchema(
                                descriptor.getSchema().getRowType()),
                        "external")
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable());

        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath, descriptor, new TestingLakeCatalogContext()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("domainMetadata");
    }

    @Test
    void testCreateTableOnExistingTableWithOtherDeltaProperties() {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "other_delta_properties");
        catalog.createTable(
                tablePath,
                deltaPropertyDescriptor("delta.logRetentionDuration", "interval 7 days"),
                new TestingLakeCatalogContext());

        // Kernel normalizes the case of delta.* keys
        catalog.createTable(
                tablePath,
                deltaPropertyDescriptor("delta.logretentionduration", "interval 7 days"),
                new TestingLakeCatalogContext());
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath,
                                        deltaPropertyDescriptor(
                                                "delta.logRetentionDuration", "interval 30 days"),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("delta.logRetentionDuration=interval 7 days");
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath,
                                        deltaPropertyDescriptor(
                                                "delta.feature.deletionVectors", "supported"),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("deletionVectors");

        // Kernel ignores the case of feature names too, so a retry finds the same feature
        TablePath featurePath = TablePath.of("fluss", "feature_name_case");
        TableDescriptor feature =
                deltaPropertyDescriptor("delta.feature.deletionvectors", "supported");
        catalog.createTable(featurePath, feature, new TestingLakeCatalogContext());
        catalog.createTable(featurePath, feature, new TestingLakeCatalogContext());
    }

    @Test
    void testCreateFlussTableReusesEmptyTable() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "create_retry");
        TableDescriptor descriptor = logTableDescriptor(false);

        catalog.createTable(tablePath, descriptor, creatingFlussTable());
        // a retry finds the empty table left by the first attempt
        catalog.createTable(tablePath, descriptor, creatingFlussTable());
        assertThat(
                        TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                                .build(engine)
                                .getVersion())
                .isEqualTo(0L);
    }

    @Test
    void testCreateTableNonEmptyTable() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "non_empty");
        TableDescriptor descriptor = logTableDescriptor(false);
        catalog.createTable(tablePath, descriptor, creatingFlussTable());
        // a tiering commit of a dropped table with the same name
        Transaction transaction =
                TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                        .build(engine)
                        .buildUpdateTableTransaction("test", Operation.WRITE)
                        .build(engine);
        transaction.addDomainMetadata(DeltaConfig.FLUSS_DOMAIN, "{}");
        transaction.commit(engine, CloseableIterable.emptyIterable());

        assertThatThrownBy(() -> catalog.createTable(tablePath, descriptor, creatingFlussTable()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("not empty");
        // turning on tiering before Fluss registered a snapshot fails as well
        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath, descriptor, new TestingLakeCatalogContext()))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("not empty");

        // turning tiering back on keeps the data Fluss registered before
        catalog.createTable(
                tablePath,
                descriptor,
                new TestingLakeCatalogContext() {
                    @Override
                    public Optional<Long> getCurrentLakeSnapshotId() {
                        return Optional.of(1L);
                    }
                });
    }

    @Test
    void testCreateTableOnRecreatedTable() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "recreated");
        TableDescriptor descriptor = logTableDescriptor(false);
        // the recreated Delta table starts again at version 0
        catalog.createTable(tablePath, descriptor, creatingFlussTable());

        assertThatThrownBy(() -> catalog.createTable(tablePath, descriptor, registeredSnapshot(1L)))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("was recreated after");
    }

    @Test
    void testCreateTableOnRecreatedTableWithNewCommits() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "recreated");
        TableDescriptor descriptor = logTableDescriptor(false);
        catalog.createTable(tablePath, descriptor, creatingFlussTable());
        // a commit of another engine brings the recreated Delta table to version 1
        TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                .build(engine)
                .buildUpdateTableTransaction("other-engine", Operation.WRITE)
                .build(engine)
                .commit(engine, CloseableIterable.emptyIterable());

        assertThatThrownBy(() -> catalog.createTable(tablePath, descriptor, registeredSnapshot(1L)))
                .isInstanceOf(TableAlreadyExistException.class)
                .hasMessageContaining("was recreated after");
    }

    @Test
    void testCreateTableOnDeletedTable() {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "deleted");
        TableDescriptor descriptor = logTableDescriptor(false);

        // Fluss has a registered snapshot, but Delta table doesn't exist
        assertThatThrownBy(() -> catalog.createTable(tablePath, descriptor, registeredSnapshot(1L)))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("doesn't exist anymore");
        assertThat(tempWarehouseDir).isEmptyDirectory();
    }

    @ParameterizedTest
    @CsvSource({
        "delta.columnMapping.mode, name",
        "delta.columnMapping.mode, id",
        "delta.enableIcebergCompatV2, true"
    })
    void testCreateTableRejectsColumnMapping(String key, String value) {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "column_mapping");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .customProperty(key, value)
                        .build();

        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath, descriptor, new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("column mapping");
        assertThat(new File(DeltaConfig.tablePath(configuration, tablePath))).doesNotExist();
    }

    @ParameterizedTest
    @ValueSource(strings = {"100k", "-100"})
    void testCreateTableRejectsInvalidWriteBatchSize(String value) {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "invalid_write_batch_size");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .customProperty(DeltaConfig.WRITE_BATCH_SIZE, value)
                        .build();

        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath, descriptor, new TestingLakeCatalogContext()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(DeltaConfig.WRITE_BATCH_SIZE);
        assertThat(new File(DeltaConfig.tablePath(configuration, tablePath))).doesNotExist();
    }

    @Test
    void testConcurrentCreateTable() throws Exception {
        // The checksummed local file system can read a log file before its .crc file is written
        configuration.setString("fs.file.impl", RawLocalFileSystem.class.getName());
        configuration.setString("fs.file.impl.disable.cache", "true");
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TableDescriptor descriptor = logTableDescriptor(false);
        int threads = 4;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int i = 0; i < threads; i++) {
                TablePath tablePath = TablePath.of("fluss", "concurrent_state_" + i);
                CyclicBarrier barrier = new CyclicBarrier(threads);
                List<Future<?>> futures = new ArrayList<>();
                for (int j = 0; j < threads; j++) {
                    futures.add(
                            executor.submit(
                                    () -> {
                                        barrier.await();
                                        catalog.createTable(
                                                tablePath, descriptor, creatingFlussTable());
                                        return null;
                                    }));
                }
                for (Future<?> future : futures) {
                    // rethrows the failure of any createTable
                    future.get();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCreateTableStopsRetrying() {
        configuration.setString(
                "io.delta.kernel.logStore.file.impl", TestingFailingLogStore.class.getName());
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "create_retries");

        assertThatThrownBy(
                        () ->
                                catalog.createTable(
                                        tablePath,
                                        logTableDescriptor(false),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(MaxCommitRetryLimitReachedException.class)
                .hasMessageContaining("maximum number of retries (3)");
    }

    @Test
    void testAlterTableStopsRetrying() {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "alter_retries");
        catalog.createTable(tablePath, logTableDescriptor(false), new TestingLakeCatalogContext());
        configuration.setString(
                "io.delta.kernel.logStore.file.impl", TestingFailingLogStore.class.getName());

        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        tablePath,
                                        Collections.singletonList(
                                                TableChange.set("owner", "fluss-team")),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(MaxCommitRetryLimitReachedException.class)
                .hasMessageContaining("maximum number of retries (3)");
    }

    @Test
    void testAlterTableProperties() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "alter_properties");
        catalog.createTable(tablePath, logTableDescriptor(false), new TestingLakeCatalogContext());

        String freshnessKey = "fluss." + ConfigOptions.TABLE_DATALAKE_FRESHNESS.key();
        String enabledKey = "fluss." + ConfigOptions.TABLE_DATALAKE_ENABLED.key();

        // Fluss-side options are mirrored as fluss.* in one metadata-only commit, a key set and
        // reset in the same request is not written
        catalog.alterTable(
                tablePath,
                Arrays.asList(
                        TableChange.set(ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(), "1min"),
                        TableChange.reset(ConfigOptions.TABLE_DATALAKE_FRESHNESS.key()),
                        TableChange.set(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "false"),
                        TableChange.set("owner", "fluss-team")),
                new TestingLakeCatalogContext());
        Snapshot snapshot =
                TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                        .build(engine);
        assertThat(snapshot.getVersion()).isEqualTo(1L);
        assertThat(snapshot.getTableProperties())
                .containsEntry(enabledKey, "false")
                .containsEntry("fluss.owner", "fluss-team")
                .doesNotContainKey(freshnessKey);
        // the metadata-only commit keeps the table feature the committer relies on
        assertThat(snapshot.getProtocol().getWriterFeatures()).contains("domainMetadata");

        // reset removes the mirrored property, a set after reset keeps the last value
        catalog.alterTable(
                tablePath,
                Arrays.asList(
                        TableChange.reset("owner"),
                        TableChange.reset(ConfigOptions.TABLE_DATALAKE_FRESHNESS.key()),
                        TableChange.set(ConfigOptions.TABLE_DATALAKE_FRESHNESS.key(), "3min")),
                new TestingLakeCatalogContext());
        snapshot =
                TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                        .build(engine);
        assertThat(snapshot.getVersion()).isEqualTo(2L);
        assertThat(snapshot.getTableProperties())
                .containsEntry(freshnessKey, "3min")
                .containsEntry(enabledKey, "false")
                .doesNotContainKey("fluss.owner");

        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        TablePath.of("fluss", "missing"),
                                        Collections.singletonList(
                                                TableChange.set(
                                                        ConfigOptions.TABLE_DATALAKE_FRESHNESS
                                                                .key(),
                                                        "1min")),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(TableNotExistException.class);
    }

    @Test
    void testAlterTableDeltaProperties() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "alter_delta_properties");
        String retentionKey = "delta.logRetentionDuration";
        String retention = "interval 7 days";
        String featureKey = "delta.feature.deletionVectors";
        catalog.createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                        .distributedBy(1)
                        .customProperty(retentionKey, retention)
                        .customProperty(featureKey, "supported")
                        .build(),
                new TestingLakeCatalogContext());

        // replayed when datalake is enabled together with a property createTable already applied,
        // nothing to mirror so no commit is made
        catalog.alterTable(
                tablePath,
                Arrays.asList(
                        TableChange.set(retentionKey, retention),
                        TableChange.set("delta.logretentionduration", retention),
                        TableChange.set(featureKey, "supported"),
                        TableChange.set("delta.feature.deletionvectors", "supported"),
                        TableChange.reset("delta.checkpointInterval"),
                        TableChange.reset("delta.feature.rowTracking")),
                new TestingLakeCatalogContext());
        assertThat(
                        TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                                .build(engine)
                                .getVersion())
                .isEqualTo(0L);

        for (TableChange change :
                Arrays.asList(
                        TableChange.set(retentionKey, "interval 8 days"),
                        TableChange.reset(retentionKey),
                        TableChange.reset("delta.logretentionduration"),
                        TableChange.set("delta.checkpointInterval", "5"),
                        TableChange.reset(featureKey),
                        TableChange.set("delta.feature.rowTracking", "supported"))) {
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            tablePath,
                                            Collections.singletonList(change),
                                            new TestingLakeCatalogContext()))
                    .isInstanceOf(InvalidAlterTableException.class)
                    .hasMessageContaining("delta.");
        }
    }

    @Test
    void testAlterTableRejectsUnsupportedChanges() throws Exception {
        DeltaLakeCatalog catalog = new DeltaLakeCatalog(configuration);
        TablePath tablePath = TablePath.of("fluss", "alter_unsupported");
        catalog.createTable(tablePath, logTableDescriptor(false), new TestingLakeCatalogContext());

        for (TableChange change :
                Arrays.asList(
                        TableChange.addColumn(
                                "d", DataTypes.INT(), null, TableChange.ColumnPosition.last()),
                        TableChange.dropColumn("a"),
                        TableChange.set(ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key(), "other"),
                        TableChange.reset(ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key()),
                        TableChange.set(DeltaConfig.WRITE_BATCH_SIZE, "100k"),
                        TableChange.set(
                                ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(), "TRUE"))) {
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            tablePath,
                                            Collections.singletonList(change),
                                            new TestingLakeCatalogContext()))
                    .isInstanceOf(InvalidAlterTableException.class);
        }
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        tablePath,
                                        Collections.singletonList(
                                                TableChange.modifyBucketCount(BUCKET_NUM + 1)),
                                        new TestingLakeCatalogContext()))
                .isInstanceOf(UnsupportedOperationException.class);

        // disabling auto-compaction is accepted and mirrored like any other Fluss option
        catalog.alterTable(
                tablePath,
                Collections.singletonList(
                        TableChange.set(
                                ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(), "false")),
                new TestingLakeCatalogContext());
        assertThat(
                        TableManager.loadSnapshot(DeltaConfig.tablePath(configuration, tablePath))
                                .build(engine)
                                .getTableProperties())
                .containsEntry(
                        "fluss." + ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(), "false");
    }

    private static TestingLakeCatalogContext registeredSnapshot(long snapshotId) {
        return new TestingLakeCatalogContext() {
            @Override
            public Optional<Long> getCurrentLakeSnapshotId() {
                return Optional.of(snapshotId);
            }
        };
    }

    private static TableDescriptor deltaPropertyDescriptor(String key, String value) {
        return TableDescriptor.builder()
                .schema(Schema.newBuilder().column("a", DataTypes.INT()).build())
                .distributedBy(1)
                .customProperty(key, value)
                .build();
    }
}
