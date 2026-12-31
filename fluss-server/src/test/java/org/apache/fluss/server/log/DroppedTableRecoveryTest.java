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

package org.apache.fluss.server.log;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogTestBase;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.file.Files;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for handling recovery from residual data of already dropped tables. */
final class DroppedTableRecoveryTest extends LogTestBase {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zkClient;
    private @TempDir File tempDir;
    private TablePath tablePath;
    private TableBucket tableBucket;
    private LocalDiskManager localDiskManager;
    private LogManager logManager;
    private KvManager kvManager;

    @BeforeAll
    static void baseBeforeAll() {
        zkClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @BeforeEach
    public void setup() throws Exception {
        super.before();
        conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath());
        conf.set(ConfigOptions.TABLET_SERVER_ID, 1);

        String dbName = "test_db";
        tablePath = TablePath.of(dbName, "dropped_table");
        tableBucket = new TableBucket(DATA1_TABLE_ID, 1);

        registerTableInZkClient();
        localDiskManager = LocalDiskManager.create(conf);
        logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        logManager.startup();

        kvManager =
                KvManager.create(
                        conf,
                        zkClient,
                        logManager,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        kvManager.startup();
    }

    private void registerTableInZkClient() throws Exception {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
        zkClient.registerTable(
                tablePath,
                TableRegistration.newTable(
                        DATA1_TABLE_ID, DEFAULT_REMOTE_DATA_DIR, DATA1_TABLE_DESCRIPTOR));
        zkClient.registerFirstSchema(tablePath, DATA1_SCHEMA);
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (kvManager != null) {
            kvManager.shutdown();
        }
        if (logManager != null) {
            logManager.shutdown();
        }
        if (localDiskManager != null) {
            localDiskManager.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testUnreadableIndexRegistrationPreservesLocalTablets(boolean missing) throws Exception {
        tablePath = TablePath.of(tablePath.getDatabaseName(), "indexed");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id")
                        .index("by_value", "value")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .build()
                        .withReplicationFactor(1);
        zkClient.registerTable(
                tablePath,
                TableRegistration.newTable(DATA1_TABLE_ID, DEFAULT_REMOTE_DATA_DIR, descriptor));
        zkClient.registerFirstSchema(tablePath, schema);
        PhysicalTablePath path = PhysicalTablePath.of(tablePath);
        TableBucket index = new TableBucket(DATA1_TABLE_ID + 1, 0);
        File logDir =
                logManager
                        .getOrCreateLog(tempDir, path, index, LogFormat.ARROW, 1, false)
                        .getLogDir();
        File kvDir = FlussPaths.kvTabletDir(tempDir, path, index);
        Files.createDirectories(kvDir.toPath());
        kvManager.shutdown();
        kvManager = null;
        logManager.shutdown();
        if (!missing) {
            zkClient.getCuratorClient()
                    .create()
                    .creatingParentsIfNeeded()
                    .forPath(IndexZNode.path(tablePath, "by_value"), new byte[] {'{'});
        }
        logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        assertThatThrownBy(logManager::startup)
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("Failed to recover logs");
        assertThat(logDir).isDirectory();
        assertThat(kvDir).isDirectory();
    }

    @Test
    void testMultipleLogTabletResidualDataDirectoriesCleanup() throws Exception {
        // Create multiple logs for the same table
        TableBucket tableBucket1 = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket tableBucket2 = new TableBucket(DATA1_TABLE_ID, 2);

        LogTablet log1 =
                logManager.getOrCreateLog(
                        tempDir,
                        PhysicalTablePath.of(tablePath),
                        tableBucket1,
                        LogFormat.ARROW,
                        1,
                        false);
        LogTablet log2 =
                logManager.getOrCreateLog(
                        tempDir,
                        PhysicalTablePath.of(tablePath),
                        tableBucket2,
                        LogFormat.ARROW,
                        1,
                        false);

        // Write some data to both logs
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        log1.appendAsLeader(records);
        log2.appendAsLeader(records);
        log1.flush(false);
        log2.flush(false);

        // Get log directories before shutdown
        String logDir1 = log1.getLogDir().getAbsolutePath();
        String logDir2 = log2.getLogDir().getAbsolutePath();

        // Shutdown log manager first
        logManager.shutdown();
        localDiskManager.close();

        // Simulate table drop: remove metadata from ZooKeeper
        zkClient.deleteTable(tablePath);

        // Start LogManager again
        localDiskManager = LocalDiskManager.create(conf);
        LogManager newLogManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newLogManager.startup();

        // Verify that both residual data directories were cleaned up
        assertThat(new File(logDir1)).doesNotExist();
        assertThat(new File(logDir2)).doesNotExist();

        newLogManager.shutdown();
    }

    @Test
    void testLogTabletResidualDataCleanupWithPartitionedTable() throws Exception {
        // Create a partitioned table log
        TableBucket partitionedTableBucket = new TableBucket(DATA1_TABLE_ID, 2024L, 1);
        PhysicalTablePath partitionedTablePath =
                PhysicalTablePath.of(tablePath.getDatabaseName(), tablePath.getTableName(), "2024");

        LogTablet log =
                logManager.getOrCreateLog(
                        tempDir,
                        partitionedTablePath,
                        partitionedTableBucket,
                        LogFormat.ARROW,
                        1,
                        false);

        // Write some data to the log
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        log.appendAsLeader(records);
        log.flush(false);

        String logDir = log.getLogDir().getAbsolutePath();

        // Shutdown log manager first
        logManager.shutdown();
        localDiskManager.close();

        // Simulate table drop: remove metadata from ZooKeeper
        zkClient.deleteTable(tablePath);

        // Start LogManager again
        localDiskManager = LocalDiskManager.create(conf);
        LogManager newLogManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newLogManager.startup();

        // Verify that the residual data directory was cleaned up
        assertThat(new File(logDir)).doesNotExist();

        newLogManager.shutdown();
    }

    @Test
    void testMultipleKvTabletResidualDataDirectoriesCleanup() throws Exception {
        // Create multiple logs and KV tablets for the same table
        TableBucket tableBucket1 = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket tableBucket2 = new TableBucket(DATA1_TABLE_ID, 2);

        LogTablet log1 =
                logManager.getOrCreateLog(
                        tempDir,
                        PhysicalTablePath.of(tablePath),
                        tableBucket1,
                        LogFormat.ARROW,
                        1,
                        false);
        LogTablet log2 =
                logManager.getOrCreateLog(
                        tempDir,
                        PhysicalTablePath.of(tablePath),
                        tableBucket2,
                        LogFormat.ARROW,
                        1,
                        false);

        // Write some data to both logs
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        log1.appendAsLeader(records);
        log2.appendAsLeader(records);
        log1.flush(false);
        log2.flush(false);

        // Create KV tablets
        KvTablet kvTablet1 =
                kvManager.getOrCreateKv(
                        PhysicalTablePath.of(tablePath),
                        tableBucket1,
                        log1,
                        KvManager.getTableInfo(zkClient, tablePath),
                        new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, 0)),
                        null,
                        null,
                        null);
        KvTablet kvTablet2 =
                kvManager.getOrCreateKv(
                        PhysicalTablePath.of(tablePath),
                        tableBucket2,
                        log2,
                        KvManager.getTableInfo(zkClient, tablePath),
                        new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA_PK, 0)),
                        null,
                        null,
                        null);

        // Get directories before shutdown
        String kvDir1 = kvTablet1.getKvTabletDir().getAbsolutePath();
        String kvDir2 = kvTablet2.getKvTabletDir().getAbsolutePath();
        String logDir1 = log1.getLogDir().getAbsolutePath();
        String logDir2 = log2.getLogDir().getAbsolutePath();

        // Shutdown managers first
        kvManager.shutdown();
        logManager.shutdown();
        localDiskManager.close();

        // Simulate table drop: remove metadata from ZooKeeper
        zkClient.deleteTable(tablePath);

        // Start managers again
        localDiskManager = LocalDiskManager.create(conf);
        LogManager newLogManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newLogManager.startup(); // Should clean up log directories

        KvManager newKvManager =
                KvManager.create(
                        conf,
                        zkClient,
                        newLogManager,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newKvManager.startup();

        // KV tablet directories should be cleaned up by LogManager automatically

        newKvManager.shutdown();
        newLogManager.shutdown();

        // Verify that all residual data directories were cleaned up
        assertThat(new File(logDir1)).doesNotExist();
        assertThat(new File(logDir2)).doesNotExist();
        assertThat(new File(kvDir1)).doesNotExist(); // Also cleaned by LogManager
        assertThat(new File(kvDir2)).doesNotExist();
    }

    @Test
    void testKvTabletResidualDataCleanupWithPartitionedTable() throws Exception {
        // Create a partitioned table KV tablet
        TableBucket partitionedTableBucket = new TableBucket(DATA1_TABLE_ID, 2024L, 1);
        PhysicalTablePath partitionedTablePath =
                PhysicalTablePath.of(tablePath.getDatabaseName(), tablePath.getTableName(), "2024");

        LogTablet log =
                logManager.getOrCreateLog(
                        tempDir,
                        partitionedTablePath,
                        partitionedTableBucket,
                        LogFormat.ARROW,
                        1,
                        false);

        // Write some data to the log
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        log.appendAsLeader(records);
        log.flush(false);

        // Create KV tablet
        KvTablet kvTablet =
                kvManager.getOrCreateKv(
                        partitionedTablePath,
                        partitionedTableBucket,
                        log,
                        KvManager.getTableInfo(zkClient, partitionedTablePath.getTablePath()),
                        new TestingSchemaGetter(new SchemaInfo(DATA1_SCHEMA, 0)),
                        null,
                        null,
                        null);

        String kvDir = kvTablet.getKvTabletDir().getAbsolutePath();
        String logDir = log.getLogDir().getAbsolutePath();

        // Shutdown managers first
        kvManager.shutdown();
        logManager.shutdown();
        localDiskManager.close();

        // Simulate table drop: remove metadata from ZooKeeper
        zkClient.deleteTable(tablePath);

        // Start managers again
        localDiskManager = LocalDiskManager.create(conf);
        LogManager newLogManager =
                LogManager.create(
                        conf,
                        zkClient,
                        new FlussScheduler(1),
                        SystemClock.getInstance(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newLogManager.startup();

        KvManager newKvManager =
                KvManager.create(
                        conf,
                        zkClient,
                        newLogManager,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        newKvManager.startup();

        // KV tablet directory should be cleaned up by LogManager automatically

        newKvManager.shutdown();
        newLogManager.shutdown();

        // Verify that both residual data directories were cleaned up
        assertThat(new File(logDir)).doesNotExist();
        assertThat(new File(kvDir)).doesNotExist(); // Also cleaned by LogManager
    }
}
