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

package org.apache.fluss.server.testutils;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.fs.local.LocalFileSystem;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.MetadataResponse;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrReqForBucket;
import org.apache.fluss.rpc.messages.StopReplicaRequest;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.server.ServerBase;
import org.apache.fluss.server.authorizer.Authorizer;
import org.apache.fluss.server.authorizer.DefaultAuthorizer;
import org.apache.fluss.server.coordinator.CoordinatorServer;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.coordinator.rebalance.RebalanceManager;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshotHandle;
import org.apache.fluss.server.kv.snapshot.PeriodicSnapshotManager;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.utils.ServerRpcMessageUtils;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperTestUtils;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.RemoteLogManifestHandle;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;

import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropDatabaseRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropTableRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyBucketLeaderAndIsr;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeStopBucketReplica;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toServerNode;
import static org.apache.fluss.server.zk.ZooKeeperTestUtils.createZooKeeperClient;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.function.FunctionUtils.uncheckedFunction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * A Junit {@link Extension} which starts a Fluss Cluster.
 *
 * <p>After each test, drops all databases and tables unless system tables are configured to be
 * preserved. Tests that preserve system tables must clean up their own system-table records.
 */
public final class FlussClusterExtension
        implements BeforeAllCallback, AfterAllCallback, BeforeEachCallback, AfterEachCallback {

    public static final String BUILTIN_DATABASE = "fluss";

    private final int initialNumOfTabletServers;
    private final String tabletServerListeners;
    private final String coordinatorServerListeners;

    private CoordinatorServer coordinatorServer;
    private ServerInfo coordinatorServerInfo;
    private TestingServer zooKeeperServer;
    private ZooKeeperClient zooKeeperClient;
    private RpcClient rpcClient;
    private MetadataManager metadataManager;

    private File tempDir;

    private final Map<Integer, TabletServer> tabletServers;
    private final Map<Integer, ServerInfo> tabletServerInfos;
    private final Configuration clusterConf;
    private final Clock clock;
    private final String[] racks;
    private final List<String> remoteDirNames;
    private final boolean useRemoteDataDir;
    private final boolean preserveSystemTables;

    /** Creates a new {@link Builder} for {@link FlussClusterExtension}. */
    public static Builder builder() {
        return new Builder();
    }

    private FlussClusterExtension(
            int numOfTabletServers,
            String coordinatorServerListeners,
            String tabletServerListeners,
            Configuration clusterConf,
            Clock clock,
            String[] racks,
            List<String> remoteDirNames,
            boolean useRemoteDataDir,
            boolean preserveSystemTables) {
        this.initialNumOfTabletServers = numOfTabletServers;
        this.tabletServers = new HashMap<>(numOfTabletServers);
        this.coordinatorServerListeners = coordinatorServerListeners;
        this.tabletServerListeners = tabletServerListeners;
        this.tabletServerInfos = new HashMap<>();
        this.clusterConf = clusterConf;
        this.clock = clock;
        checkArgument(
                racks != null && racks.length == numOfTabletServers,
                "racks must be not null and have the same length as numOfTabletServers");
        this.racks = racks;
        this.remoteDirNames = remoteDirNames;
        this.useRemoteDataDir = useRemoteDataDir;
        this.preserveSystemTables = preserveSystemTables;
    }

    @Override
    public void beforeAll(ExtensionContext extensionContext) throws Exception {
        start();
    }

    @Override
    public void afterAll(ExtensionContext extensionContext) throws Exception {
        close();
    }

    @Override
    public void beforeEach(ExtensionContext extensionContext) {
        // currently, do nothing
    }

    @Override
    public void afterEach(ExtensionContext extensionContext) throws Exception {
        List<String> dbs = metadataManager.listDatabases();
        CoordinatorGateway coordinatorGateway = newCoordinatorClient();
        List<CompletableFuture<?>> dropFutures = new ArrayList<>();
        for (String db : dbs) {
            if (preserveSystemTables && SystemTables.SYSTEM_DATABASE.equals(db)) {
                // Cached system-table metadata remains valid for the lifetime of the servers.
                continue;
            }
            if (BUILTIN_DATABASE.equals(db)) {
                // if it's built-in database, we just drop all tables in it but not drop the
                // database itself.
                List<String> tables = metadataManager.listTables(BUILTIN_DATABASE);
                for (String table : tables) {
                    dropFutures.add(
                            coordinatorGateway.dropTable(
                                    newDropTableRequest(BUILTIN_DATABASE, table, true)));
                }
            } else {
                dropFutures.add(
                        coordinatorGateway.dropDatabase(newDropDatabaseRequest(db, true, true)));
            }
        }
        CompletableFuture.allOf(dropFutures.toArray(new CompletableFuture[0])).join();
    }

    public void start() throws Exception {
        tempDir = Files.createTempDirectory("fluss-testing-cluster").toFile();
        Configuration conf = new Configuration();
        setRemoteDataDir(conf);
        setRemoteDataDirs(conf);
        zooKeeperServer = ZooKeeperTestUtils.createAndStartZookeeperTestingServer();
        zooKeeperClient =
                createZooKeeperClient(
                        conf, zooKeeperServer.getConnectString(), NOPErrorHandler.INSTANCE);
        metadataManager =
                new MetadataManager(
                        zooKeeperClient,
                        clusterConf,
                        new LakeCatalogDynamicLoader(clusterConf, null, true));

        // The helper client reaches the servers through whichever listener the test helpers
        // pick: the first configured one by default, the internal one in collectAllRpcGateways.
        // It takes the cluster's client TLS settings so that it can talk to those listeners when
        // they are TLS, as in TlsDataPathITCase, whose only listener is TLS, or mTLS, as in
        // TlsAuthenticationITCase.
        copyClientSecurityConfig(conf);
        rpcClient =
                RpcClient.create(
                        conf,
                        new ClientMetricGroup(
                                MetricRegistry.create(conf, null), "fluss-cluster-extension"));
        startCoordinatorServer();
        startTabletServers();
        // wait coordinator knows all tablet servers to make cluster
        // have enough replication factor when creating table.
        waitUntilAllGatewayHasSameMetadata();
    }

    public void close() throws Exception {
        if (rpcClient != null) {
            rpcClient.close();
            rpcClient = null;
        }
        for (TabletServer tabletServer : tabletServers.values()) {
            tabletServer.close();
        }
        tabletServers.clear();
        tabletServerInfos.clear();
        if (coordinatorServer != null) {
            coordinatorServer.close();
            coordinatorServer = null;
        }
        if (zooKeeperClient != null) {
            zooKeeperClient.close();
            zooKeeperClient = null;
        }
        if (zooKeeperServer != null) {
            zooKeeperServer.close();
            zooKeeperServer = null;
        }
        if (tempDir != null) {
            FileUtils.deleteDirectoryQuietly(tempDir);
            tempDir = null;
        }
    }

    /** Start a coordinator server. start a new one if no coordinator server exists. */
    public void startCoordinatorServer() throws Exception {
        startCoordinatorServer(coordinatorServerListeners);
    }

    /** Start a coordinator server with the given listeners. */
    public void startCoordinatorServer(String bindListeners) throws Exception {
        if (coordinatorServer == null) {
            // if no coordinator server exists, create a new coordinator server and start
            Configuration conf = new Configuration(clusterConf);
            conf.setString(ConfigOptions.ZOOKEEPER_ADDRESS, zooKeeperServer.getConnectString());
            conf.setString(ConfigOptions.BIND_LISTENERS, bindListeners);
            setRemoteDataDir(conf);
            setRemoteDataDirs(conf);
            coordinatorServer = new CoordinatorServer(conf, clock);
            coordinatorServer.start();
            waitUntilCoordinatorServerElected();
            coordinatorServerInfo =
                    // TODO, Currently, we use 0 as coordinator server id.
                    new ServerInfo(
                            0,
                            null,
                            coordinatorServer.getRpcServer().getBindEndpoints(),
                            ServerType.COORDINATOR);
        } else {
            // start the existing coordinator server
            coordinatorServer.start();
            waitUntilCoordinatorServerElected();
            coordinatorServerInfo =
                    new ServerInfo(
                            0,
                            null,
                            coordinatorServer.getRpcServer().getBindEndpoints(),
                            ServerType.COORDINATOR);
        }
    }

    public void stopCoordinatorServer() throws Exception {
        coordinatorServer.close();
        coordinatorServer = null;
    }

    private void startTabletServers() throws Exception {
        // add tablet server to make generate assignment for table possible
        for (int i = 0; i < initialNumOfTabletServers; i++) {
            startTabletServer(i);
        }
    }

    /** Start a new tablet server. */
    public void startTabletServer(int serverId) throws Exception {
        startTabletServer(serverId, false);
    }

    /** Start a new tablet server with the given listeners. */
    public void startTabletServer(int serverId, String bindListeners) throws Exception {
        if (tabletServers.containsKey(serverId)) {
            throw new IllegalArgumentException("Tablet server " + serverId + " already exists.");
        }
        Configuration overwriteConfig = new Configuration();
        overwriteConfig.setString(ConfigOptions.BIND_LISTENERS, bindListeners);
        startTabletServer(serverId, overwriteConfig);
    }

    public void startTabletServer(int serverId, boolean forceStartIfExists) throws Exception {
        if (tabletServers.containsKey(serverId)) {
            if (!forceStartIfExists) {
                throw new IllegalArgumentException(
                        "Tablet server " + serverId + " already exists.");
            }
        }
        startTabletServer(serverId, (Configuration) null);
    }

    private void startTabletServer(int serverId, @Nullable Configuration overwriteConfig)
            throws Exception {
        String rackName;
        if (racks.length <= serverId) {
            rackName = "rack-" + serverId;
        } else {
            rackName = racks[serverId];
        }

        String dataDir = getDataDir(serverId);
        Configuration tabletServerConf = new Configuration(clusterConf);
        tabletServerConf.set(ConfigOptions.TABLET_SERVER_ID, serverId);
        tabletServerConf.set(ConfigOptions.TABLET_SERVER_RACK, rackName);
        tabletServerConf.set(ConfigOptions.DATA_DIR, dataDir);
        tabletServerConf.setString(
                ConfigOptions.ZOOKEEPER_ADDRESS, zooKeeperServer.getConnectString());
        tabletServerConf.setString(ConfigOptions.BIND_LISTENERS, tabletServerListeners);
        tabletServerConf.setDouble(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        if (overwriteConfig != null) {
            tabletServerConf.addAll(overwriteConfig);
        }

        setRemoteDataDir(tabletServerConf);
        setRemoteDataDirs(tabletServerConf);

        TabletServer tabletServer = new TabletServer(tabletServerConf, clock);
        tabletServer.start();
        ServerInfo serverInfo =
                new ServerInfo(
                        serverId,
                        rackName,
                        tabletServer.getRpcServer().getBindEndpoints(),
                        ServerType.TABLET_SERVER);

        tabletServers.put(serverId, tabletServer);
        tabletServerInfos.put(serverId, serverInfo);
    }

    public void restartTabletServer(int serverId, Configuration overwriteConfig) throws Exception {
        stopTabletServer(serverId);
        startTabletServer(serverId, overwriteConfig);
    }

    public void assertHasTabletServerNumber(int tabletServerNumber) {
        CoordinatorGateway coordinatorGateway = newCoordinatorClient();
        retry(
                Duration.ofMinutes(2),
                () ->
                        assertThat(
                                        coordinatorGateway
                                                .metadata(new MetadataRequest())
                                                .get()
                                                .getTabletServersCount())
                                .as("Tablet server number should be " + tabletServerNumber)
                                .isEqualTo(tabletServerNumber));
    }

    private String getDataDir(int serverId) {
        return tempDir.getAbsolutePath() + File.separator + "tablet-server-" + serverId;
    }

    private void setRemoteDataDir(Configuration conf) {
        if (useRemoteDataDir) {
            conf.set(ConfigOptions.REMOTE_DATA_DIR, getRemoteDataDir());
        } else {
            conf.removeConfig(ConfigOptions.REMOTE_DATA_DIR);
        }
    }

    private void setRemoteDataDirs(Configuration conf) {
        if (!remoteDirNames.isEmpty()) {
            List<String> remoteDataDirs =
                    remoteDirNames.stream()
                            .map(this::getRemoteDataDir)
                            .collect(Collectors.toList());
            conf.set(ConfigOptions.REMOTE_DATA_DIRS, remoteDataDirs);
        }
    }

    public String getRemoteDataDir() {
        return getRemoteDataDir("remote-data-dir");
    }

    public String getRemoteDataDir(String dirName) {
        return LocalFileSystem.getLocalFsURI().getScheme()
                + "://"
                + tempDir.getAbsolutePath()
                + File.separator
                + dirName;
    }

    /** Stop a tablet server. */
    public void stopTabletServer(int serverId) throws Exception {
        if (!tabletServers.containsKey(serverId)) {
            throw new IllegalArgumentException("Tablet server " + serverId + " does not exist.");
        }
        tabletServers.remove(serverId).close();
        tabletServerInfos.remove(serverId);
    }

    public Configuration getClientConfig() {
        return getClientConfig(null);
    }

    public String getBootstrapServers() {
        return String.join(",", getClientConfig().get(ConfigOptions.BOOTSTRAP_SERVERS));
    }

    public Configuration getClientConfig(@Nullable String listenerName) {
        Configuration flussConf = new Configuration();
        // now, just use the coordinator server as the bootstrap server
        flussConf.set(
                ConfigOptions.BOOTSTRAP_SERVERS,
                Collections.singletonList(
                        String.format(
                                "%s:%d",
                                getCoordinatorServerNode(listenerName).host(),
                                getCoordinatorServerNode(listenerName).port())));

        // set a small memory buffer for testing.
        flussConf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("2mb"));
        flussConf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, MemorySize.parse("256kb"));
        flussConf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, MemorySize.parse("1kb"));
        copyClientSecurityConfig(flussConf);
        return flussConf;
    }

    /**
     * Carries the cluster's {@code client.security.ssl.*} options and {@code
     * client.security.protocol} over, if it has any. An mTLS listener needs both.
     */
    private void copyClientSecurityConfig(Configuration target) {
        clusterConf.toMap().entrySet().stream()
                .filter(
                        e ->
                                e.getKey().startsWith("client.security.ssl.")
                                        || e.getKey()
                                                .equals(
                                                        ConfigOptions.CLIENT_SECURITY_PROTOCOL
                                                                .key()))
                .forEach(e -> target.setString(e.getKey(), e.getValue()));
    }

    public TabletServer getTabletServerById(int serverId) {
        return tabletServers.get(serverId);
    }

    public ServerInfo getCoordinatorServerInfo() {
        return coordinatorServerInfo;
    }

    public List<ServerInfo> getTabletServerInfos() {
        return new ArrayList<>(tabletServerInfos.values());
    }

    public ServerNode getCoordinatorServerNode() {
        return getCoordinatorServerNode(null);
    }

    public ServerNode getCoordinatorServerNode(@Nullable String listenerName) {
        Endpoint endpoint =
                listenerName != null
                        ? coordinatorServerInfo.endpoint(listenerName)
                        : coordinatorServerInfo.endpoints().get(0);
        return new ServerNode(
                coordinatorServerInfo.id(),
                endpoint.getHost(),
                endpoint.getPort(),
                ServerType.COORDINATOR);
    }

    public Set<TabletServer> getTabletServers() {
        return new HashSet<>(tabletServers.values());
    }

    public List<ServerNode> getTabletServerNodes() {
        return getTabletServerNodes(null);
    }

    public List<ServerNode> getTabletServerNodes(@Nullable String listenerName) {
        return tabletServerInfos.values().stream()
                .map(
                        node -> {
                            Endpoint endpoint =
                                    listenerName != null
                                            ? node.endpoint(listenerName)
                                            : node.endpoints().get(0);
                            return new ServerNode(
                                    node.id(),
                                    endpoint.getHost(),
                                    endpoint.getPort(),
                                    ServerType.TABLET_SERVER,
                                    node.rack());
                        })
                .collect(Collectors.toList());
    }

    /** Returns the cluster's metadata manager. */
    public MetadataManager getMetadataManager() {
        return metadataManager;
    }

    public ZooKeeperClient getZooKeeperClient() {
        return zooKeeperClient;
    }

    public RebalanceManager getRebalanceManager() {
        return coordinatorServer.getRebalanceManager();
    }

    public RpcClient getRpcClient() {
        return rpcClient;
    }

    public CoordinatorGateway newCoordinatorClient() {
        return GatewayClientProxy.createGatewayProxy(
                this::getCoordinatorServerNode, rpcClient, CoordinatorGateway.class);
    }

    public CoordinatorGateway newCoordinatorClient(String listenerName) {
        return GatewayClientProxy.createGatewayProxy(
                () -> getCoordinatorServerNode(listenerName), rpcClient, CoordinatorGateway.class);
    }

    public TabletServerGateway newTabletServerClientForNode(int serverId) {
        final ServerNode serverNode =
                getTabletServerNodes().stream()
                        .filter(n -> n.id() == serverId)
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Tablet server " + serverId + " does not exist."));
        return newTabletServerClientForNode(serverNode);
    }

    private TabletServerGateway newTabletServerClientForNode(ServerNode serverNode) {
        return GatewayClientProxy.createGatewayProxy(
                () -> serverNode, rpcClient, TabletServerGateway.class);
    }

    /**
     * Wait until coordinator server and all the tablet servers have the same metadata (Only need to
     * make sure same server info not to make sure table metadata). This method needs to be called
     * in advance for those ITCase which need to get metadata from server.
     */
    public void waitUntilAllGatewayHasSameMetadata() {
        for (AdminReadOnlyGateway gateway : collectAllRpcGateways()) {
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        MetadataResponse response = gateway.metadata(new MetadataRequest()).get();
                        assertThat(response.hasCoordinatorServer()).isTrue();
                        // check coordinator server node
                        ServerNode coordinatorNode =
                                toServerNode(
                                        response.getCoordinatorServer(), ServerType.COORDINATOR);
                        assertThat(coordinatorNode)
                                .isEqualTo(
                                        getCoordinatorServerNode(
                                                clusterConf.get(
                                                        ConfigOptions.INTERNAL_LISTENER_NAME)));
                        // check tablet server nodes
                        List<ServerNode> tsNodes =
                                response.getTabletServersList().stream()
                                        .map(n -> toServerNode(n, ServerType.TABLET_SERVER))
                                        .collect(Collectors.toList());
                        assertThat(tsNodes)
                                .containsExactlyInAnyOrderElementsOf(getTabletServerNodes());
                    });
        }
    }

    /** Wait until all assigned table buckets have online replicas, metadata, and a ready leader. */
    public void waitUntilTableReady(long tableId) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> {
                    Optional<TableAssignment> tableAssignmentOpt =
                            zkClient.getTableAssignment(tableId);
                    assertThat(tableAssignmentOpt).isPresent();
                    assertReplicasInAssignmentReady(
                            zkClient, tableAssignmentOpt.get(), tableId, null);
                });
    }

    /**
     * Wait until a table is ready using the table or partition assignment waits. For
     * auto-partitioned tables, waits for the configured precreated partitions. Manual partitions
     * must have been created before calling this method.
     */
    public void waitUntilTableReady(TablePath tablePath) throws Exception {
        Optional<TableRegistration> tableRegistration = zooKeeperClient.getTable(tablePath);
        assertThat(tableRegistration).isPresent();
        TableRegistration table = tableRegistration.get();
        if (table.isPartitioned()) {
            Configuration tableConf = Configuration.fromMap(table.properties);
            Map<String, Long> partitions;
            if (tableConf.get(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED)) {
                partitions =
                        waitUntilPartitionsCreated(
                                tablePath,
                                tableConf.get(ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE));
            } else {
                partitions =
                        zooKeeperClient.getPartitionRegistrations(tablePath).entrySet().stream()
                                .collect(
                                        Collectors.toMap(
                                                Map.Entry::getKey,
                                                e -> e.getValue().getPartitionId()));
            }
            for (long partitionId : partitions.values()) {
                waitUntilTablePartitionReady(table.tableId, partitionId);
            }
        } else {
            waitUntilTableReady(table.tableId);
        }
    }

    /**
     * Wait until all authorization are synchronized to all tablet servers.
     *
     * @param aclBindings aclBindings to be synchronized.
     * @param exist whether aclBinding exist.
     */
    public void waitUntilAuthenticationSync(Collection<AclBinding> aclBindings, boolean exist) {
        retry(
                Duration.ofMinutes(1),
                () -> {
                    Set<ServerBase> servers = new HashSet<>(getTabletServers());
                    servers.add(getCoordinatorServer());
                    servers.forEach(
                            ts -> {
                                Authorizer authorizer = ts.getAuthorizer();
                                assertThat(authorizer).isNotNull();
                                for (AclBinding aclBinding : aclBindings) {
                                    AccessControlEntry accessControlEntry =
                                            aclBinding.getAccessControlEntry();
                                    assertThat(
                                                    ((DefaultAuthorizer) authorizer)
                                                            .aclsAllowAccess(
                                                                    aclBinding.getResource(),
                                                                    accessControlEntry
                                                                            .getPrincipal(),
                                                                    accessControlEntry
                                                                            .getOperationType(),
                                                                    accessControlEntry.getHost()))
                                            .isEqualTo(exist);
                                }
                            });
                });
    }

    /** Wait until all partition buckets have online replicas, metadata, and a ready leader. */
    public void waitUntilTablePartitionReady(long tableId, long partitionId) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> {
                    Optional<PartitionAssignment> partitionAssignmentOpt =
                            zkClient.getPartitionAssignment(partitionId);
                    assertThat(partitionAssignmentOpt).isPresent();
                    assertReplicasInAssignmentReady(
                            zkClient, partitionAssignmentOpt.get(), tableId, partitionId);
                });
    }

    private void assertReplicasInAssignmentReady(
            ZooKeeperClient zkClient,
            TableAssignment tableAssignment,
            long tableId,
            Long partitionId)
            throws Exception {
        for (int bucketId : tableAssignment.getBucketAssignments().keySet()) {
            assertAllReplicasReady(zkClient, new TableBucket(tableId, partitionId, bucketId));
        }
    }

    /** Wait until the input replica is kicked out of isr. */
    public void waitUntilReplicaShrinkFromIsr(TableBucket tableBucket, int replicaId) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> {
                    Optional<LeaderAndIsr> leaderAndIsrOpt = zkClient.getLeaderAndIsr(tableBucket);
                    assertThat(leaderAndIsrOpt).isPresent();
                    List<Integer> isr = leaderAndIsrOpt.get().isr();
                    assertThat(isr.contains(replicaId)).isFalse();
                });
    }

    /** Wait until the input replica is expended into isr. */
    public void waitUntilReplicaExpandToIsr(TableBucket tableBucket, int replicaId) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(1),
                () -> {
                    Optional<LeaderAndIsr> leaderAndIsrOpt = zkClient.getLeaderAndIsr(tableBucket);
                    assertThat(leaderAndIsrOpt).isPresent();
                    List<Integer> isr = leaderAndIsrOpt.get().isr();
                    assertThat(isr.contains(replicaId)).isTrue();
                });
    }

    /** Wait until a bucket has online ISR replicas, table metadata, and a ready local leader. */
    public void waitUntilAllReplicaReady(TableBucket tableBucket) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(Duration.ofMinutes(1), () -> assertAllReplicasReady(zkClient, tableBucket));
    }

    private void assertAllReplicasReady(ZooKeeperClient zkClient, TableBucket tableBucket)
            throws Exception {
        Optional<LeaderAndIsr> leaderAndIsrOpt = zkClient.getLeaderAndIsr(tableBucket);
        assertThat(leaderAndIsrOpt).isPresent();
        LeaderAndIsr leaderAndIsr = leaderAndIsrOpt.get();
        for (int replicaId : leaderAndIsr.isr()) {
            TabletServer tabletServer = getTabletServerById(replicaId);
            assertThat(tabletServer)
                    .as("Tablet server %s should be available.", replicaId)
                    .isNotNull();
            ReplicaManager replicaManager = tabletServer.getReplicaManager();
            assertThat(replicaManager.getReplica(tableBucket))
                    .isInstanceOf(ReplicaManager.OnlineReplica.class);

            TabletServerMetadataCache serverMetadataCache = tabletServer.getMetadataCache();
            assertThat(serverMetadataCache.getTablePath(tableBucket.getTableId())).isPresent();
        }

        TabletServer leaderServer = getTabletServerById(leaderAndIsr.leader());
        assertThat(leaderServer)
                .as("Leader tablet server %s should be available.", leaderAndIsr.leader())
                .isNotNull();
        ReplicaManager.HostedReplica leaderReplica =
                leaderServer.getReplicaManager().getReplica(tableBucket);
        assertThat(leaderReplica).isInstanceOf(ReplicaManager.OnlineReplica.class);
        assertThat(((ReplicaManager.OnlineReplica) leaderReplica).getReplica().isLeader()).isTrue();
    }

    /**
     * Wait until some log segments copy to remote. This method can only ensure that there are at
     * least one log segment has been copied to remote, but it does not ensure that all log segments
     * have been copied to remote.
     */
    public void waitUntilSomeLogSegmentsCopyToRemote(TableBucket tableBucket) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(2),
                () -> {
                    Optional<RemoteLogManifestHandle> remoteLogManifestHandle;
                    remoteLogManifestHandle = zkClient.getRemoteLogManifestHandle(tableBucket);
                    assertThat(remoteLogManifestHandle).isPresent();
                });
    }

    /** Wait until the remote log end offset reaches the expected offset. */
    public void waitUntilRemoteLogEndOffset(TableBucket tableBucket, long expectedEndOffset) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        retry(
                Duration.ofMinutes(2),
                () -> {
                    Optional<RemoteLogManifestHandle> remoteLogManifestHandle;
                    remoteLogManifestHandle = zkClient.getRemoteLogManifestHandle(tableBucket);
                    assertThat(remoteLogManifestHandle).isPresent();
                    assertThat(remoteLogManifestHandle.get().getRemoteLogEndOffset())
                            .isGreaterThanOrEqualTo(expectedEndOffset);
                });
    }

    public void triggerAndWaitSnapshot(TablePath tablePath) throws Exception {
        Optional<TableRegistration> table = zooKeeperClient.getTable(tablePath);
        //noinspection SimplifyOptionalCallChains (Java 8 compatibility)
        if (!table.isPresent()) {
            throw new IllegalStateException("Table not found for table path " + tablePath);
        }

        TableRegistration tableRegistration = table.get();
        long tableId = tableRegistration.tableId;
        int bucketCount = tableRegistration.bucketCount;

        List<TableBucket> tableBuckets = new ArrayList<>();
        if (!tableRegistration.isPartitioned()) {
            for (int bucketId = 0; bucketId < bucketCount; bucketId++) {
                tableBuckets.add(new TableBucket(tableId, null, bucketId));
            }
        } else {
            Map<String, PartitionRegistration> partitions =
                    zooKeeperClient.getPartitionRegistrations(tablePath);
            for (PartitionRegistration partition : partitions.values()) {
                // partitions diverge from the table-level count after ALTER bucket.num
                int partitionBucketCount =
                        partition.getBucketCountOrDefault(
                                bucketCount, tableRegistration.bucketCountEpoch);
                for (int bucketId = 0; bucketId < partitionBucketCount; bucketId++) {
                    tableBuckets.add(
                            new TableBucket(tableId, partition.getPartitionId(), bucketId));
                }
            }
        }

        // trigger and wait all snapshots finished
        triggerAndWaitSnapshots(tableBuckets);
    }

    public void triggerAndWaitSnapshots(Collection<TableBucket> tableBuckets) {
        Map<TableBucket, Long> snapshotMap = new HashMap<>();
        for (TableBucket tableBucket : tableBuckets) {
            Long snapshotId = triggerSnapshot(tableBucket);
            if (snapshotId != null) {
                snapshotMap.put(tableBucket, snapshotId);
            }
        }
        // wait all snapshots finished
        for (Map.Entry<TableBucket, Long> entry : snapshotMap.entrySet()) {
            waitUntilSnapshotFinished(entry.getKey(), entry.getValue());
        }
    }

    public CompletedSnapshot triggerAndWaitSnapshot(TableBucket tableBucket) {
        Long snapshotId = triggerSnapshot(tableBucket);
        if (snapshotId != null) {
            return waitUntilSnapshotFinished(tableBucket, snapshotId);
        } else {
            fail("No new snapshot triggered for table bucket " + tableBucket);
            return null;
        }
    }

    private Long triggerSnapshot(TableBucket tableBucket) {
        for (TabletServer ts : tabletServers.values()) {
            ReplicaManager.HostedReplica replica = ts.getReplicaManager().getReplica(tableBucket);
            if (replica instanceof ReplicaManager.OnlineReplica) {
                Replica r = ((ReplicaManager.OnlineReplica) replica).getReplica();
                PeriodicSnapshotManager kvSnapshotManager = r.getKvSnapshotManager();
                if (r.isLeader() && kvSnapshotManager != null) {
                    long snapshotId = kvSnapshotManager.currentSnapshotId();
                    // KvTablet#getGuardedExecutor runs the submitted task synchronously
                    // on the calling thread inside the kv write lock, so initSnapshot()
                    // has already completed by the time triggerSnapshot() returns. The
                    // counter is either bumped (a new snapshot was scheduled) or left
                    // unchanged (no new data since the last snapshot — legitimate no-op).
                    kvSnapshotManager.triggerSnapshot();
                    if (kvSnapshotManager.currentSnapshotId() > snapshotId) {
                        return snapshotId;
                    }
                    return null;
                }
            }
        }
        fail("No KV snapshot manager found for table bucket " + tableBucket);
        return null;
    }

    public CompletedSnapshot waitUntilSnapshotFinished(TableBucket tableBucket, long snapshotId) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        return waitValue(
                () -> {
                    Optional<BucketSnapshot> optSnapshot =
                            zkClient.getTableBucketSnapshot(tableBucket, snapshotId);
                    return optSnapshot
                            .map(BucketSnapshot::toCompletedSnapshotHandle)
                            .map(
                                    uncheckedFunction(
                                            CompletedSnapshotHandle::retrieveCompleteSnapshot));
                },
                Duration.ofSeconds(30),
                String.format(
                        "Fail to wait bucket %s snapshot %d finished", tableBucket, snapshotId));
    }

    public Replica waitAndGetLeaderReplica(TableBucket tableBucket) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        return waitValue(
                () -> {
                    Optional<LeaderAndIsr> leaderAndIsrOpt = zkClient.getLeaderAndIsr(tableBucket);
                    if (!leaderAndIsrOpt.isPresent()) {
                        return Optional.empty();
                    } else {
                        int leader = leaderAndIsrOpt.get().leader();
                        return getReplica(tableBucket, leader, true);
                    }
                },
                Duration.ofMinutes(1),
                "Fail to wait leader replica ready");
    }

    public Replica waitAndGetFollowerReplica(TableBucket tableBucket, int replica) {
        return waitValue(
                () -> getReplica(tableBucket, replica, false),
                Duration.ofMinutes(1),
                "Fail to wait " + replica + " ready");
    }

    public void stopReplica(int tabletServerId, TableBucket tableBucket, int leaderEpoch)
            throws Exception {
        TabletServerGateway followerGateway = newTabletServerClientForNode(tabletServerId);
        // send stop replica request to the follower
        followerGateway
                .stopReplica(
                        new StopReplicaRequest()
                                .setCoordinatorEpoch(0)
                                .addAllStopReplicasReqs(
                                        Collections.singleton(
                                                makeStopBucketReplica(
                                                        tableBucket, false, false, leaderEpoch))))
                .get();
    }

    public void notifyLeaderAndIsr(
            int tabletServerId,
            TablePath tablePath,
            TableBucket tableBucket,
            LeaderAndIsr leaderAndIsr,
            List<Integer> replicas) {
        TabletServerGateway followerGateway = newTabletServerClientForNode(tabletServerId);
        PbNotifyLeaderAndIsrReqForBucket reqForBucket =
                makeNotifyBucketLeaderAndIsr(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(tablePath),
                                tableBucket,
                                replicas,
                                leaderAndIsr,
                                3,
                                0L));
        NotifyLeaderAndIsrRequest notifyLeaderAndIsrRequest =
                ServerRpcMessageUtils.makeNotifyLeaderAndIsrRequest(
                        0, Collections.singletonList(reqForBucket));
        followerGateway.notifyLeaderAndIsr(notifyLeaderAndIsrRequest);
    }

    private Optional<Replica> getReplica(TableBucket tableBucket, int replica, boolean isLeader) {
        TabletServer tabletServer = getTabletServerById(replica);
        if (tabletServer == null) {
            // The leader may temporarily be NO_LEADER, or the corresponding server may have been
            // removed locally while a failover is still in progress. Let waitValue retry instead
            // of failing with a NullPointerException.
            return Optional.empty();
        }

        ReplicaManager replicaManager = tabletServer.getReplicaManager();
        if (replicaManager.getReplica(tableBucket) instanceof ReplicaManager.OnlineReplica) {
            ReplicaManager.OnlineReplica onlineReplica =
                    (ReplicaManager.OnlineReplica) replicaManager.getReplica(tableBucket);
            if (onlineReplica.getReplica().isLeader() == isLeader) {
                return Optional.of(onlineReplica.getReplica());
            } else {
                return Optional.empty();
            }
        } else {
            return Optional.empty();
        }
    }

    public Map<String, Long> waitUntilPartitionAllReady(TablePath tablePath) {
        int preCreatePartitions = ConfigOptions.TABLE_AUTO_PARTITION_NUM_PRECREATE.defaultValue();
        // wait until table partition is created
        return waitUntilPartitionsCreated(tablePath, preCreatePartitions);
    }

    public Map<String, Long> waitUntilPartitionAllReady(TablePath tablePath, int expectCount) {
        return waitUntilPartitionsCreated(tablePath, expectCount);
    }

    public Map<String, Long> waitUntilPartitionsCreated(TablePath tablePath, int expectCount) {
        return waitValue(
                () -> {
                    Map<String, PartitionRegistration> partitions =
                            zooKeeperClient.getPartitionRegistrations(tablePath);
                    Map<String, Long> partitionIdAndNames =
                            partitions.entrySet().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    Map.Entry::getKey,
                                                    e -> e.getValue().getPartitionId()));
                    if (partitions.size() == expectCount) {
                        return Optional.of(partitionIdAndNames);
                    } else {
                        return Optional.empty();
                    }
                },
                Duration.ofMinutes(1),
                "Fail to wait " + expectCount + " partitions created");
    }

    public void waitUntilPartitionsDropped(TablePath tablePath, List<String> droppedPartitions) {
        waitUntil(
                () -> {
                    Map<String, PartitionRegistration> partitions =
                            zooKeeperClient.getPartitionRegistrations(tablePath);
                    for (String droppedPartition : droppedPartitions) {
                        if (partitions.containsKey(droppedPartition)) {
                            return false;
                        }
                    }
                    return true;
                },
                Duration.ofMinutes(1),
                "Fail to wait partitions dropped");
    }

    /** Wait until the assigned replica is ready as the local leader and return its server id. */
    public int waitAndGetLeader(TableBucket tb) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        return waitValue(
                () -> {
                    Optional<LeaderAndIsr> leaderAndIsrOpt = zkClient.getLeaderAndIsr(tb);
                    if (!leaderAndIsrOpt.isPresent()) {
                        return Optional.empty();
                    }

                    int leader = leaderAndIsrOpt.get().leader();
                    return getReplica(tb, leader, true).map(ignored -> leader);
                },
                Duration.ofMinutes(1),
                "Fail to wait leader replica ready for " + tb);
    }

    public int waitAndGetStandby(TableBucket tb) {
        List<Integer> standbyReplicas = waitLeaderAndIsrReady(tb).standbyReplicas();
        return standbyReplicas.get(0);
    }

    public LeaderAndIsr waitLeaderAndIsrReady(TableBucket tb) {
        ZooKeeperClient zkClient = getZooKeeperClient();
        return waitValue(
                () -> zkClient.getLeaderAndIsr(tb), Duration.ofMinutes(1), "leader is not ready");
    }

    private List<AdminReadOnlyGateway> collectAllRpcGateways() {
        String internalListenerName = clusterConf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        List<AdminReadOnlyGateway> rpcServiceBases = new ArrayList<>();
        rpcServiceBases.add(newCoordinatorClient(internalListenerName));
        rpcServiceBases.addAll(
                getTabletServerNodes(internalListenerName).stream()
                        .map(this::newTabletServerClientForNode)
                        .collect(Collectors.toList()));
        return rpcServiceBases;
    }

    public CoordinatorServer getCoordinatorServer() {
        return coordinatorServer;
    }

    private void waitUntilCoordinatorServerElected() {
        waitUntil(
                () -> zooKeeperClient.getCoordinatorLeaderAddress().isPresent(),
                Duration.ofSeconds(10),
                "Fail to wait coordinator server elected");
        // we need to wait some time for the coordinator leader start services after election
        waitUntil(
                () -> coordinatorServer.getCoordinatorService().isLeader(),
                Duration.ofSeconds(10),
                "Coordinator leader did not recognize itself as leader");
    }

    // --------------------------------------------------------------------------------------------

    /** Builder for {@link FlussClusterExtension}. */
    public static class Builder {
        private static final String DEFAULT_LISTENERS = "FLUSS://localhost:0";
        private int numOfTabletServers = 1;
        private String tabletServerListeners = DEFAULT_LISTENERS;
        private String coordinatorServerListeners = DEFAULT_LISTENERS;
        private Clock clock = SystemClock.getInstance();
        private String[] racks = new String[] {"rack-0"};
        private List<String> remoteDirNames = Collections.emptyList();
        private boolean useRemoteDataDir = true;
        private boolean preserveSystemTables;

        private final Configuration clusterConf = new Configuration();

        public Builder() {
            // reduce testing resources
            clusterConf.set(ConfigOptions.NETTY_SERVER_NUM_NETWORK_THREADS, 1);
            clusterConf.set(ConfigOptions.NETTY_SERVER_NUM_WORKER_THREADS, 3);
            // Keep pending work available for tests that inspect or cancel a running rebalance.
            clusterConf.set(ConfigOptions.COORDINATOR_REBALANCE_MAX_INFLIGHT_TASKS, 1);
            // Use short cleanup timeouts so that a slow in-flight drop does not block
            // subsequent drops beyond the test's retry window.
            clusterConf.set(
                    ConfigOptions.COORDINATOR_LIFECYCLE_THROTTLER_INFLIGHT_TIMEOUT,
                    Duration.ofSeconds(2));
            clusterConf.set(
                    ConfigOptions.COORDINATOR_LIFECYCLE_THROTTLER_TIMEOUT_CHECK_INTERVAL,
                    Duration.ofSeconds(1));
            // Set a high data disk write limit ratio to avoid disk write limit when testing
            clusterConf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 0.99);
        }

        /** Sets the number of tablet servers. */
        public Builder setNumOfTabletServers(int numOfTabletServers) {
            this.numOfTabletServers = numOfTabletServers;
            return this;
        }

        /** Sets the base cluster configuration for TabletServer and CoordinatorServer. */
        public Builder setClusterConf(Configuration clusterConf) {
            clusterConf.toMap().forEach(this.clusterConf::setString);
            return this;
        }

        /** Sets the listeners of tablet servers. */
        public Builder setTabletServerListeners(String tabletServerListeners) {
            this.tabletServerListeners = tabletServerListeners;
            return this;
        }

        /** Sets the listeners of coordinator servers. */
        public Builder setCoordinatorServerListeners(String coordinatorServerListeners) {
            this.coordinatorServerListeners = coordinatorServerListeners;
            return this;
        }

        /** Sets the clock of fluss cluster. */
        public Builder setClock(Clock clock) {
            this.clock = clock;
            return this;
        }

        /** Sets the racks of tablet servers. */
        public Builder setRacks(String[] racks) {
            this.racks = racks;
            return this;
        }

        public Builder setRemoteDirNames(List<String> remoteDirNames) {
            this.remoteDirNames = remoteDirNames;
            return this;
        }

        /** Controls whether the cluster supplies the remote.data.dir configuration. */
        public Builder setUseRemoteDataDir(boolean useRemoteDataDir) {
            this.useRemoteDataDir = useRemoteDataDir;
            return this;
        }

        /**
         * Preserves system tables between tests while the servers keep running. Tests must clean up
         * their own system-table records when this is enabled.
         */
        public Builder setPreserveSystemTables(boolean preserveSystemTables) {
            this.preserveSystemTables = preserveSystemTables;
            return this;
        }

        public FlussClusterExtension build() {
            if (numOfTabletServers > 1 && racks.length == 1) {
                String[] racks = new String[numOfTabletServers];
                for (int i = 0; i < numOfTabletServers; i++) {
                    racks[i] = "rack-" + i;
                }
                this.racks = racks;
            }

            return new FlussClusterExtension(
                    numOfTabletServers,
                    coordinatorServerListeners,
                    tabletServerListeners,
                    clusterConf,
                    clock,
                    racks,
                    remoteDirNames,
                    useRemoteDataDir,
                    preserveSystemTables);
        }
    }
}
