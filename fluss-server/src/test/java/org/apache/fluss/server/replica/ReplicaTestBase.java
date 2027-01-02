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

package org.apache.fluss.server.replica;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.KvFlushScheduler;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.scan.ScannerManager;
import org.apache.fluss.server.kv.snapshot.CompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshotJsonSerde;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataDownloader;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataUploader;
import org.apache.fluss.server.kv.snapshot.SnapshotContext;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.log.remote.TestingRemoteLogStorage;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.BucketMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.testutils.ServerTestTags;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.function.FunctionWithException;
import org.apache.fluss.utils.function.ThrowingRunnable;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.record.TestData.DATA2_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA2_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA2_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA3_SCHEMA_PK_AUTO_INC;
import static org.apache.fluss.record.TestData.DATA3_TABLE_DESCRIPTOR_PK_AUTO_INC;
import static org.apache.fluss.record.TestData.DATA3_TABLE_ID_PK_AUTO_INC;
import static org.apache.fluss.record.TestData.DATA3_TABLE_PATH_PK_AUTO_INC;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.utils.FlussPaths.remoteLogDir;
import static org.apache.fluss.utils.FlussPaths.remoteLogTabletDir;

/**
 * Test base class for {@link Replica}, {@link ReplicaManager} and related operations related
 * function managed by {@link ReplicaManager}.
 */
public class ReplicaTestBase {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    protected static final int TABLET_SERVER_ID = 1;
    protected static final TablePath INDEXED_PATH =
            TablePath.of(DATA1_TABLE_PATH_PK.getDatabaseName(), "indexed");
    protected static final long INDEXED_ID = 700001L;
    protected static final long INDEX_ID = INDEXED_ID + 1;
    private static final String TABLET_SERVER_RACK = "rack1";
    protected static ZooKeeperClient zkClient;
    protected static String remoteDataDir;

    // to register all should be closed after each test
    private final CloseableRegistry closeableRegistry = new CloseableRegistry();

    protected @TempDir File tempDir;
    protected ManualClock manualClock;
    protected LocalDiskManager localDiskManager;
    protected LogManager logManager;
    protected KvManager kvManager;
    protected ReplicaManager replicaManager;
    protected ScannerManager scannerManager;
    protected RpcClient rpcClient;
    protected Configuration conf;
    protected TabletServerMetadataCache serverMetadataCache;
    protected TestingCompletedKvSnapshotCommitter snapshotReporter;
    protected TestCoordinatorGateway testCoordinatorGateway;
    private TabletServerMetricGroup tabletServerMetricGroup;
    private FlussScheduler scheduler;
    private ExecutorService ioExecutor;

    // remote log related
    protected TestingRemoteLogStorage remoteLogStorage;
    protected RemoteLogManager remoteLogManager;
    protected ManuallyTriggeredScheduledExecutorService remoteLogTaskScheduler;

    protected Configuration getServerConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ofMillis(0L));
        return conf;
    }

    /**
     * Returns the KV flush scheduler to install into the {@link KvManager}, or {@code null} to let
     * the manager create its own. Subclasses override this to gain deterministic control over when
     * the asynchronous KV flush runs.
     */
    @Nullable
    protected KvFlushScheduler createTestKvFlushScheduler(Configuration conf) {
        return null;
    }

    @BeforeAll
    static void baseBeforeAll() {
        zkClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        remoteDataDir = zkClient.getDefaultRemoteDataDir();
    }

    @BeforeEach
    public void setup(TestInfo testInfo) throws Exception {
        conf = getServerConf();
        tabletServerMetricGroup =
                new TabletServerMetricGroup(
                        NOPMetricRegistry.INSTANCE,
                        "fluss",
                        "host",
                        TABLET_SERVER_RACK,
                        TABLET_SERVER_ID);
        conf.set(ConfigOptions.TABLET_SERVER_ID, TABLET_SERVER_ID);
        // Keep unrelated tests independent of the host machine's actual disk usage.
        conf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        if (testInfo != null && testInfo.getTags().contains(ServerTestTags.JBOD_MULTI_DIR_TAG)) {
            conf.set(
                    ConfigOptions.DATA_DIRS,
                    Arrays.asList(
                            new File(tempDir, "data-1").getAbsolutePath(),
                            new File(tempDir, "data-2").getAbsolutePath()));
        } else {
            conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath());
        }
        conf.setString(ConfigOptions.COORDINATOR_HOST, "localhost");
        conf.set(ConfigOptions.REMOTE_DATA_DIR, tempDir.getAbsolutePath() + "/remote_data_dir");
        conf.set(ConfigOptions.SERVER_IO_POOL_SIZE, 2);
        // set snapshot interval to 1 seconds for test purpose
        conf.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofSeconds(1));

        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("10kb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, MemorySize.parse("512b"));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, MemorySize.parse("1kb"));

        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofHours(12));

        scheduler = new FlussScheduler(2);
        scheduler.startup();
        ioExecutor = Executors.newSingleThreadExecutor();

        manualClock = new ManualClock(System.currentTimeMillis());
        localDiskManager = LocalDiskManager.create(conf);
        logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        scheduler,
                        manualClock,
                        tabletServerMetricGroup,
                        localDiskManager);
        logManager.startup();

        kvManager =
                KvManager.create(
                        conf,
                        zkClient,
                        logManager,
                        tabletServerMetricGroup,
                        localDiskManager,
                        createTestKvFlushScheduler(conf),
                        manualClock);
        kvManager.startup();

        serverMetadataCache =
                new TabletServerMetadataCache(
                        new MetadataManager(
                                zkClient,
                                conf,
                                new LakeCatalogDynamicLoader(new Configuration(), null, true)));
        initMetadataCache(serverMetadataCache);

        rpcClient = RpcClient.create(conf, TestingClientMetricGroup.newInstance());

        snapshotReporter = new TestingCompletedKvSnapshotCommitter();

        testCoordinatorGateway = new TestCoordinatorGateway(zkClient);
        initRemoteLogEnv();

        // init replica manager
        replicaManager = buildReplicaManager(testCoordinatorGateway);
        replicaManager.startup();

        // We will register all tables in TestData in zk client previously.
        registerTableInZkClient();
    }

    // Kept for subclasses that still define @BeforeEach setup() and call super.setup().
    // The actual initialization already happens in setup(TestInfo).
    protected void setup() throws Exception {}

    private void initMetadataCache(TabletServerMetadataCache metadataCache) {
        metadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        new ServerInfo(
                                0,
                                null,
                                Endpoint.fromListenersString("CLIENT://localhost:1234"),
                                ServerType.COORDINATOR),
                        new HashSet<>(
                                Arrays.asList(
                                        new ServerInfo(
                                                TABLET_SERVER_ID,
                                                TABLET_SERVER_RACK,
                                                Endpoint.fromListenersString(
                                                        "CLIENT://localhost:90"),
                                                ServerType.TABLET_SERVER),
                                        new ServerInfo(
                                                2,
                                                "rack2",
                                                Endpoint.fromListenersString(
                                                        "CLIENT://localhost:91"),
                                                ServerType.TABLET_SERVER),
                                        new ServerInfo(
                                                3,
                                                "rack3",
                                                Endpoint.fromListenersString(
                                                        "CLIENT://localhost:92"),
                                                ServerType.TABLET_SERVER)))));
    }

    private void registerTableInZkClient() throws Exception {
        TableDescriptor data1NonPkTableDescriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(3).build();
        zkClient.registerTable(
                DATA1_TABLE_PATH,
                TableRegistration.newTable(
                        DATA1_TABLE_ID,
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        data1NonPkTableDescriptor));
        zkClient.registerFirstSchema(DATA1_TABLE_PATH, DATA1_SCHEMA);
        zkClient.registerTable(
                DATA1_TABLE_PATH_PK,
                TableRegistration.newTable(
                        DATA1_TABLE_ID_PK,
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        DATA1_TABLE_DESCRIPTOR_PK));
        zkClient.registerFirstSchema(DATA1_TABLE_PATH_PK, DATA1_SCHEMA_PK);

        zkClient.registerTable(
                DATA2_TABLE_PATH,
                TableRegistration.newTable(
                        DATA2_TABLE_ID,
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        DATA2_TABLE_DESCRIPTOR));
        zkClient.registerFirstSchema(DATA2_TABLE_PATH, DATA2_SCHEMA);

        zkClient.registerTable(
                DATA3_TABLE_PATH_PK_AUTO_INC,
                TableRegistration.newTable(
                        DATA3_TABLE_ID_PK_AUTO_INC,
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        DATA3_TABLE_DESCRIPTOR_PK_AUTO_INC));
        zkClient.registerFirstSchema(DATA3_TABLE_PATH_PK_AUTO_INC, DATA3_SCHEMA_PK_AUTO_INC);
    }

    protected long registerTableInZkClient(
            TablePath tablePath,
            Schema schema,
            long tableId,
            List<String> bucketKeys,
            Map<String, String> properties)
            throws Exception {
        TableDescriptor.Builder builder =
                TableDescriptor.builder().schema(schema).distributedBy(3, bucketKeys);
        properties.forEach(builder::property);
        TableDescriptor tableDescriptor = builder.build();
        // if exists, drop it firstly
        if (zkClient.tableExist(tablePath)) {
            zkClient.deleteTable(tablePath);
        }
        zkClient.registerTable(
                tablePath,
                TableRegistration.newTable(
                        tableId, conf.get(ConfigOptions.REMOTE_DATA_DIR), tableDescriptor));
        zkClient.registerFirstSchema(tablePath, schema);
        return tableId;
    }

    protected ReplicaManager buildReplicaManager(CoordinatorGateway coordinatorGateway)
            throws Exception {
        return buildReplicaManager(coordinatorGateway, zkClient);
    }

    protected ReplicaManager buildReplicaManager(
            CoordinatorGateway coordinatorGateway, ZooKeeperClient client) throws Exception {
        if (scannerManager == null) {
            scannerManager = new ScannerManager(conf, scheduler);
        }
        return new ReplicaManager(
                conf,
                scheduler,
                logManager,
                kvManager,
                client,
                TABLET_SERVER_ID,
                serverMetadataCache,
                rpcClient,
                coordinatorGateway,
                snapshotReporter,
                NOPErrorHandler.INSTANCE,
                tabletServerMetricGroup,
                TestingMetricGroups.USER_METRICS,
                remoteLogManager,
                scannerManager,
                manualClock,
                ioExecutor,
                localDiskManager,
                null) {
            @Override
            void truncateToHighWatermark(Replica replica) {
                beforeFollowerTruncation(replica);
                super.truncateToHighWatermark(replica);
                afterFollowerTruncation(replica);
            }
        };
    }

    /** Allows recovery tests to coordinate the real truncation boundary. */
    protected void beforeFollowerTruncation(Replica replica) {}

    /** Allows recovery tests to observe completion of the real truncation boundary. */
    protected void afterFollowerTruncation(Replica replica) {}

    @AfterEach
    void tearDown() throws Exception {
        closeableRegistry.close();

        if (logManager != null) {
            logManager.shutdown();
        }

        if (remoteLogStorage != null) {
            remoteLogStorage.close();
        }

        if (remoteLogManager != null) {
            remoteLogManager.close();
        }

        if (kvManager != null) {
            kvManager.shutdown();
        }

        if (replicaManager != null) {
            replicaManager.shutdown();
        }

        if (scannerManager != null) {
            scannerManager.close();
        }

        if (rpcClient != null) {
            rpcClient.close();
        }

        if (scheduler != null) {
            scheduler.shutdown();
        }

        if (localDiskManager != null) {
            localDiskManager.close();
        }

        if (ioExecutor != null) {
            ioExecutor.shutdown();
        }

        if (tabletServerMetricGroup != null) {
            tabletServerMetricGroup.close();
        }

        // clear zk environment.
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
    }

    // TODO this is only for single tablet server unit test.
    // TODO add more test cases for partition table which make leader by this method.
    protected void makeLogTableAsLeader(int bucketId) {
        makeLogTableAsLeader(new TableBucket(DATA1_TABLE_ID, bucketId), false);
    }

    /** If partitionTable is true, the partitionId of input TableBucket tb can not be null. */
    protected void makeLogTableAsLeader(TableBucket tb, boolean partitionTable) {
        makeLogTableAsLeader(
                tb,
                Collections.singletonList(TABLET_SERVER_ID),
                Collections.singletonList(TABLET_SERVER_ID),
                partitionTable);
    }

    protected void makeLogTableAsLeader(
            TableBucket tb, List<Integer> replicas, List<Integer> isr, boolean partitionTable) {
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                partitionTable
                                        ? DATA1_PHYSICAL_TABLE_PATH_PA_2024
                                        : DATA1_PHYSICAL_TABLE_PATH,
                                tb,
                                replicas,
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        isr,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH),
                                // all test tables are created distributedBy(3)
                                TEST_ROUTING_BUCKET_COUNT,
                                0L)));
    }

    protected void registerIndexedTable(IndexVisibility visibility) throws Exception {
        registerIndexedTable(
                zkClient,
                INDEXED_PATH,
                INDEXED_ID,
                indexedSchema(visibility),
                conf.get(ConfigOptions.REMOTE_DATA_DIR),
                TABLET_SERVER_ID);
    }

    public static void registerIndexedTable(
            ZooKeeperClient client,
            TablePath path,
            long tableId,
            Schema schema,
            String dir,
            Integer... replicas)
            throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(3, "a")
                        .property(ConfigOptions.TABLE_REPLICATION_FACTOR, replicas.length)
                        .build();
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(replicas)).build();
        Map<String, Tuple2<IndexRegistration, TableAssignment>> indexes = new HashMap<>();
        long indexId = tableId + 1;
        for (Schema.Index index : schema.getIndexes()) {
            indexes.put(
                    index.getIndexName(),
                    Tuple2.of(
                            IndexRegistration.newIndex(tableId, indexId++, descriptor, index, dir),
                            assignment));
        }
        int any = ZkVersion.MATCH_ANY_VERSION.getVersion();
        client.registerTableWithIndexes(
                path,
                any,
                any,
                schema,
                TableRegistration.newTable(tableId, dir, descriptor),
                assignment,
                indexes);
    }

    /** Creates a main replica with a separately addressable physical index. */
    protected Replica makeIndexedLeader() throws Exception {
        registerIndexedTable(IndexVisibility.ASYNC);
        TableBucket bucket = new TableBucket(INDEXED_ID, 0);
        makeKvTableAsLeader(
                bucket,
                INDEXED_PATH,
                Arrays.asList(TABLET_SERVER_ID, 2),
                Collections.singletonList(TABLET_SERVER_ID),
                INITIAL_LEADER_EPOCH,
                false);
        return replicaManager.getReplicaOrException(bucket);
    }

    /** Adds a secondary index to the standard KV schema. */
    public static Schema indexedSchema(IndexVisibility visibility) {
        return Schema.newBuilder()
                .fromSchema(DATA1_SCHEMA_PK)
                .index(
                        "by_b",
                        IndexType.SECONDARY,
                        Collections.singletonList("b"),
                        visibility,
                        null)
                .build();
    }

    // TODO this is only for single tablet server unit test.
    // TODO add more test cases for partition table which make leader by this method.
    protected void makeKvTableAsLeader(long tableId, TablePath tablePath, int bucketId) {
        makeKvTableAsLeader(
                new TableBucket(tableId, bucketId), tablePath, INITIAL_LEADER_EPOCH, false);
    }

    protected void makeKvTableAsLeader(
            TableBucket tb, TablePath tablePath, int leaderEpoch, boolean partitionTable) {
        makeKvTableAsLeader(
                tb,
                tablePath,
                Collections.singletonList(TABLET_SERVER_ID),
                Collections.singletonList(TABLET_SERVER_ID),
                leaderEpoch,
                partitionTable);
    }

    protected void makeKvTableAsLeader(
            TableBucket tb,
            TablePath tablePath,
            List<Integer> replicas,
            List<Integer> isr,
            int leaderEpoch,
            boolean partitionTable) {
        LeaderAndIsr role =
                new LeaderAndIsr(
                        TABLET_SERVER_ID,
                        leaderEpoch,
                        isr,
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        leaderEpoch);
        try {
            int coordinatorVersion = ZkVersion.MATCH_ANY_VERSION.getVersion();
            Optional<LeaderAndIsr> current = zkClient.getLeaderAndIsr(tb);
            if (current.isPresent()) {
                zkClient.updateLeaderAndIsr(tb, role, coordinatorVersion);
            } else {
                zkClient.registerLeaderAndIsr(tb, role, coordinatorVersion);
            }
        } catch (Exception e) {
            throw new AssertionError("Could not publish the test role for " + tb, e);
        }
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                partitionTable
                                        ? DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024
                                        : PhysicalTablePath.of(tablePath),
                                tb,
                                replicas,
                                role,
                                // all test tables are created distributedBy(3)
                                TEST_ROUTING_BUCKET_COUNT,
                                0L)));
    }

    /** The routing bucket count carried by test notifications; test tables are distributedBy(3). */
    protected static final Integer TEST_ROUTING_BUCKET_COUNT = 3;

    protected void makeLeaderAndFollower(List<NotifyLeaderAndIsrData> notifyLeaderAndIsrDataList) {
        replicaManager.becomeLeaderOrFollower(0, notifyLeaderAndIsrDataList, result -> {});
    }

    protected void updateTableConfig(
            Replica replica, ConfigOption<?> configOption, String newConfigValue) {
        updateTableConfig(replica, Collections.singletonMap(configOption.key(), newConfigValue));
    }

    protected void updateTableConfig(Replica replica, Map<String, String> configUpdates) {
        TableInfo currentTableInfo = replica.getTableInfo();
        Map<String, String> properties =
                new HashMap<>(currentTableInfo.toTableDescriptor().getProperties());
        properties.putAll(configUpdates);
        replica.updateTableInfo(
                TableInfo.of(
                        currentTableInfo.getTablePath(),
                        currentTableInfo.getTableId(),
                        currentTableInfo.getSchemaId(),
                        currentTableInfo.toTableDescriptor().withProperties(properties),
                        currentTableInfo.getRemoteDataDir(),
                        currentTableInfo.getCreatedTime(),
                        currentTableInfo.getModifiedTime()));
    }

    protected Replica makeLogReplica(PhysicalTablePath physicalTablePath, TableBucket tableBucket)
            throws Exception {
        return makeReplica(physicalTablePath, tableBucket, false, null);
    }

    protected Replica makeKvReplica(
            PhysicalTablePath physicalTablePath,
            TableBucket tableBucket,
            SnapshotContext snapshotContext)
            throws Exception {
        return makeReplica(physicalTablePath, tableBucket, true, snapshotContext);
    }

    protected Replica makeKvReplica(PhysicalTablePath physicalTablePath, TableBucket tableBucket)
            throws Exception {
        return makeReplica(physicalTablePath, tableBucket, true, null);
    }

    private Replica makeReplica(
            PhysicalTablePath physicalTablePath,
            TableBucket tableBucket,
            boolean isPkTable,
            @Nullable SnapshotContext snapshotContext)
            throws Exception {
        return makeReplica(
                physicalTablePath, tableBucket, isPkTable, snapshotContext, DATA1_TABLE_INFO);
    }

    /** Creates a replica with the given initial table metadata. */
    protected Replica makeReplica(
            PhysicalTablePath physicalTablePath,
            TableBucket tableBucket,
            boolean isPkTable,
            @Nullable SnapshotContext snapshotContext,
            TableInfo tableInfo)
            throws Exception {
        if (snapshotContext == null) {
            snapshotContext =
                    new TestSnapshotContext(conf.getString(ConfigOptions.REMOTE_DATA_DIR));
        }
        BucketMetricGroup metricGroup =
                replicaManager
                        .getServerMetricGroup()
                        .addTableBucketMetricGroup(physicalTablePath, tableBucket, isPkTable);
        File dataDir = localDiskManager.selectDataDirForNewBucket(isPkTable);
        return new Replica(
                dataDir,
                physicalTablePath,
                tableBucket,
                logManager,
                isPkTable ? kvManager : null,
                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis(),
                () -> conf.get(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER),
                TABLET_SERVER_ID,
                new ReplicaWatermarkCheckpoints(dataDir).newReader(),
                replicaManager.getDelayedWriteManager(),
                replicaManager.getDelayedFetchLogManager(),
                replicaManager.getAdjustIsrManager(),
                snapshotContext,
                serverMetadataCache,
                NOPErrorHandler.INSTANCE,
                metricGroup,
                tableInfo,
                remoteDataDir,
                manualClock,
                remoteLogManager,
                scannerManager,
                null);
    }

    private void initRemoteLogEnv() throws Exception {
        remoteLogStorage = new TestingRemoteLogStorage(conf, ioExecutor);
        remoteLogTaskScheduler = new ManuallyTriggeredScheduledExecutorService();
        remoteLogManager =
                new RemoteLogManager(
                        conf,
                        zkClient,
                        testCoordinatorGateway,
                        localDiskManager,
                        logManager,
                        remoteLogStorage,
                        remoteLogTaskScheduler,
                        manualClock);
    }

    protected void addMultiSegmentsToLogTablet(LogTablet logTablet, int numSegments)
            throws Exception {
        addMultiSegmentsToLogTablet(logTablet, numSegments, true);
    }

    /**
     * Add multi segments to log tablet. The segments including four none-active segments and one
     * active segment.
     */
    protected void addMultiSegmentsToLogTablet(
            LogTablet logTablet, int numSegments, boolean advanceClock) throws Exception {
        if (logTablet.activeLogSegment().getSizeInBytes() > 0) {
            // roll active segment if it is not empty.
            logTablet.roll(Optional.empty());
        }

        int batchSequence = 0;
        for (int i = 0; i < numSegments; i++) {
            // write 10 batches per segment.
            for (int j = 0; j < DATA1.size(); j++) {
                // use clock to mock a unique writer id at a time.
                long writerId = manualClock.milliseconds();
                MemoryLogRecords records =
                        genMemoryLogRecordsWithWriterId(
                                Collections.singletonList(DATA1.get(j)),
                                writerId,
                                batchSequence++,
                                i * 10L + j);
                if (advanceClock) {
                    manualClock.advanceTime(10, TimeUnit.MILLISECONDS);
                    batchSequence = 0;
                }

                logTablet.appendAsLeader(records);
            }
            logTablet.flush(true);

            // For the last segment, do not roll to leave an active segment.
            if (i != numSegments - 1) {
                logTablet.roll(Optional.empty());
            }
        }
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
    }

    protected Set<String> listRemoteLogFiles(TableBucket tableBucket) throws IOException {
        FsPath dir =
                remoteLogTabletDir(
                        remoteLogDir(conf),
                        tableBucket.getPartitionId() == null
                                ? DATA1_PHYSICAL_TABLE_PATH
                                : DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                        tableBucket);
        return Arrays.stream(dir.getFileSystem().listStatus(dir))
                .map(f -> f.getPath().getName())
                .filter(f -> !f.equals("metadata"))
                .collect(Collectors.toSet());
    }

    protected TableBucket makeTableBucket(boolean partitionTable) throws Exception {
        return makeTableBucket(DATA1_TABLE_ID, partitionTable);
    }

    protected TableBucket makeTableBucket(boolean partitionTable, boolean kvTable)
            throws Exception {
        long tableId = kvTable ? DATA1_TABLE_ID_PK : DATA1_TABLE_ID;
        Long partitionId = partitionTable ? 0L : null;
        return makeTableBucket(tableId, partitionId, kvTable);
    }

    protected TableBucket makeTableBucket(long tableId, boolean partitionTable) throws Exception {
        Long partitionId = partitionTable ? 0L : null;
        return makeTableBucket(tableId, partitionId, false);
    }

    protected TableBucket makeTableBucket(long tableId, Long partitionId, boolean kvTable)
            throws Exception {
        int bucketId = 0;
        boolean partitionTable = partitionId != null;
        if (partitionTable) {
            if (kvTable) {
                zkClient.registerPartitionAssignmentAndMetadata(
                        partitionId,
                        DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024.getPartitionName(),
                        new PartitionAssignment(tableId, Collections.emptyMap()),
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        DATA1_TABLE_PATH_PK,
                        tableId,
                        TEST_ROUTING_BUCKET_COUNT);
            } else {
                zkClient.registerPartitionAssignmentAndMetadata(
                        partitionId,
                        DATA1_PHYSICAL_TABLE_PATH_PA_2024.getPartitionName(),
                        new PartitionAssignment(tableId, Collections.emptyMap()),
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        DATA1_TABLE_PATH,
                        tableId,
                        TEST_ROUTING_BUCKET_COUNT);
            }
            return new TableBucket(tableId, partitionId, bucketId);
        } else {
            return new TableBucket(tableId, bucketId);
        }
    }

    /** An implementation of {@link SnapshotContext} for test purpose. */
    protected class TestSnapshotContext implements SnapshotContext {

        private final FsPath remoteKvTabletDir;
        protected ManuallyTriggeredScheduledExecutorService scheduledExecutorService;
        protected final TestingCompletedKvSnapshotCommitter testKvSnapshotStore;
        protected final ExecutorService executorService;

        public TestSnapshotContext(
                String remoteKvTabletDir, TestingCompletedKvSnapshotCommitter testKvSnapshotStore)
                throws Exception {
            this(
                    remoteKvTabletDir,
                    testKvSnapshotStore,
                    new ManuallyTriggeredScheduledExecutorService());
        }

        public TestSnapshotContext(String remoteKvTabletDir) throws Exception {
            this(remoteKvTabletDir, new TestingCompletedKvSnapshotCommitter());
        }

        public TestSnapshotContext(
                String remoteKvTabletDir,
                ManuallyTriggeredScheduledExecutorService manuallyTriggeredScheduledExecutorService)
                throws Exception {
            this(
                    remoteKvTabletDir,
                    new TestingCompletedKvSnapshotCommitter(),
                    manuallyTriggeredScheduledExecutorService);
        }

        public TestSnapshotContext(
                String remoteKvTabletDir,
                TestingCompletedKvSnapshotCommitter testKvSnapshotStore,
                ManuallyTriggeredScheduledExecutorService manuallyTriggeredScheduledExecutorService)
                throws Exception {
            this.remoteKvTabletDir = new FsPath(remoteKvTabletDir);
            this.testKvSnapshotStore = testKvSnapshotStore;
            this.executorService = Executors.newFixedThreadPool(1);
            this.scheduledExecutorService = manuallyTriggeredScheduledExecutorService;
            closeableRegistry.registerCloseable(
                    manuallyTriggeredScheduledExecutorService::shutdownNow);
        }

        @Override
        public ZooKeeperClient getZooKeeperClient() {
            return zkClient;
        }

        @Override
        public ExecutorService getAsyncOperationsThreadPool() {
            ExecutorService executorService = Executors.newFixedThreadPool(1);

            unchecked(() -> closeableRegistry.registerCloseable(executorService::shutdownNow));
            return executorService;
        }

        @Override
        public KvSnapshotDataUploader getSnapshotDataUploader() {
            return new KvSnapshotDataUploader(executorService);
        }

        @Override
        public KvSnapshotDataDownloader getSnapshotDataDownloader() {
            return new KvSnapshotDataDownloader(executorService);
        }

        @Override
        public ScheduledExecutorService getSnapshotScheduler() {
            return scheduledExecutorService;
        }

        @Override
        public CompletedKvSnapshotCommitter getCompletedSnapshotReporter() {
            return testKvSnapshotStore;
        }

        @Override
        public long getSnapshotIntervalMs() {
            return 100;
        }

        @Override
        public int getSnapshotFsWriteBufferSize() {
            return 1024;
        }

        @Override
        public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                getLatestCompletedSnapshotProvider() {
            return tableBucket -> {
                CompletedSnapshot snapshot =
                        testKvSnapshotStore.getLatestCompletedSnapshot(tableBucket);
                return snapshot == null
                        ? null
                        : CompletedSnapshotJsonSerde.fromJson(
                                CompletedSnapshotJsonSerde.toJson(snapshot));
            };
        }

        @Override
        public int maxFetchLogSizeInRecoverKv() {
            return 1024;
        }

        private void unchecked(ThrowingRunnable<?> throwingRunnable) {
            ThrowingRunnable.unchecked(throwingRunnable).run();
        }

        @Override
        public void handleSnapshotBroken(CompletedSnapshot snapshot) throws Exception {
            // Remove the broken snapshot from the snapshot store (simulating ZK metadata removal)
            testKvSnapshotStore.removeSnapshot(snapshot.getTableBucket(), snapshot.getSnapshotID());
            // Discard the snapshot files async (similar to DefaultSnapshotContext implementation)
            snapshot.discardAsync(executorService);
        }
    }

    protected class CountingZooKeeperClient extends ZooKeeperClient {
        int tableReads;

        CountingZooKeeperClient() {
            super(ReplicaTestBase.zkClient.getCuratorFrameworkWrapper(), ReplicaTestBase.this.conf);
        }

        @Override
        public Optional<TableRegistration> getTable(TablePath path) throws Exception {
            tableReads++;
            return super.getTable(path);
        }
    }
}
