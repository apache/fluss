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

package org.apache.fluss.client.security.acl;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.admin.KvSnapshotLease;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.cluster.AlterConfig;
import org.apache.fluss.config.cluster.AlterConfigOpType;
import org.apache.fluss.config.cluster.ConfigEntry;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.KvSnapshotNotExistException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.exception.TableNotPartitionedException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestData;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ControlledShutdownRequest;
import org.apache.fluss.rpc.messages.DescribeClusterRequest;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.GetKvSnapshotMetadataRequest;
import org.apache.fluss.rpc.messages.InitWriterRequest;
import org.apache.fluss.rpc.messages.InitWriterResponse;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.PbFetchLogReqForBucket;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.ReleaseKvSnapshotLeaseRequest;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AccessControlEntryFilter;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.AclBindingFilter;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.security.acl.ResourceFilter;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Lists;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.config.ConfigOptions.DATALAKE_FORMAT;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.security.acl.AccessControlEntry.WILD_CARD_HOST;
import static org.apache.fluss.security.acl.FlussPrincipal.WILD_CARD_PRINCIPAL;
import static org.apache.fluss.security.acl.OperationType.READ;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newProduceLogRequest;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** It case to test authorization of admin operation, read and write operation. */
public class FlussAuthorizationITCase {
    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setCoordinatorServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setTabletServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setClusterConf(initConfig())
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    private final TablePath data1TablePath = tableNames.tablePath(TestData.DATA1_TABLE_PATH);
    private final TablePath data1TablePathPk = tableNames.tablePath(TestData.DATA1_TABLE_PATH_PK);

    private Connection rootConn;
    private Admin rootAdmin;
    private Connection guestConn;
    private Admin guestAdmin;
    private FlussPrincipal guestPrincipal;
    private Configuration guestConf;

    @BeforeEach
    protected void setup() throws Exception {
        Configuration conf = FLUSS_CLUSTER_EXTENSION.getClientConfig("CLIENT");
        conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "sasl");
        conf.set(ConfigOptions.CLIENT_SASL_MECHANISM, "plain");
        Configuration rootConf = new Configuration(conf);
        rootConf.setString("client.security.sasl.username", "root");
        rootConf.setString("client.security.sasl.password", "password");
        rootConn = ConnectionFactory.createConnection(rootConf);
        rootAdmin = rootConn.getAdmin();

        guestConf = new Configuration(conf);
        guestConf.setString("client.security.sasl.username", "guest");
        guestConf.setString("client.security.sasl.password", "password2");
        guestConn = ConnectionFactory.createConnection(guestConf);
        guestAdmin = guestConn.getAdmin();
        guestPrincipal = new FlussPrincipal("guest", "User");

        // prepare default database and table
        FLUSS_CLUSTER_EXTENSION.assertHasTabletServerNumber(3);
        rootAdmin
                .createDatabase(data1TablePathPk.getDatabaseName(), DatabaseDescriptor.EMPTY, true)
                .get();
        rootAdmin.createTable(data1TablePathPk, DATA1_TABLE_DESCRIPTOR_PK, true).get();
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(
                new TableBucket(tableInfo.getTableId(), 0));
    }

    @AfterEach
    protected void teardown() throws Exception {
        if (rootAdmin != null) {
            rootAdmin.dropAcls(Collections.singletonList(AclBindingFilter.ANY)).all().get();
            rootAdmin.close();
            rootAdmin = null;
        }

        if (rootConn != null) {
            rootConn.close();
            rootConn = null;
        }

        if (guestAdmin != null) {
            guestAdmin.close();
            guestAdmin = null;
        }

        if (guestConn != null) {
            guestConn.close();
            guestConn = null;
        }
    }

    @Test
    void testNoAuthorizer() throws Exception {
        Configuration configuration = initConfig();
        configuration.removeConfig(ConfigOptions.AUTHORIZER_ENABLED);

        FlussClusterExtension flussClusterExtension =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(1)
                        .setCoordinatorServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                        .setTabletServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                        .setClusterConf(configuration)
                        .build();

        try {
            flussClusterExtension.start();
            Configuration conf = new Configuration(flussClusterExtension.getClientConfig("CLIENT"));
            conf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "sasl");
            conf.set(ConfigOptions.CLIENT_SASL_MECHANISM, "plain");
            conf.setString("client.security.sasl.username", "root");
            conf.setString("client.security.sasl.password", "password");
            try (Connection connection = ConnectionFactory.createConnection(conf);
                    Admin admin = connection.getAdmin()) {
                assertThatThrownBy(() -> admin.listAcls(AclBindingFilter.ANY).get())
                        .hasMessageContaining("No Authorizer is configured.");
                assertThatThrownBy(
                                () ->
                                        admin.createAcls(
                                                        Collections.singletonList(
                                                                new AclBinding(
                                                                        Resource.cluster(),
                                                                        new AccessControlEntry(
                                                                                WILD_CARD_PRINCIPAL,
                                                                                WILD_CARD_HOST,
                                                                                OperationType
                                                                                        .CREATE,
                                                                                PermissionType
                                                                                        .ALLOW))))
                                                .all()
                                                .get())
                        .hasMessageContaining("No Authorizer is configured.");
                assertThatThrownBy(
                                () ->
                                        admin.dropAcls(
                                                        Collections.singletonList(
                                                                AclBindingFilter.ANY))
                                                .all()
                                                .get())
                        .hasMessageContaining("No Authorizer is configured.");

                // test initWriter without authorizer and empty table paths
                FlussConnection flussConnection = (FlussConnection) connection;
                TabletServerGateway tabletServerGateway =
                        flussConnection.getMetadataUpdater().newTabletServerClientForNode(0);
                InitWriterResponse response =
                        tabletServerGateway.initWriter(new InitWriterRequest()).get();
                assertThat(response.getWriterId()).isGreaterThanOrEqualTo(0);
            }

        } finally {
            flussClusterExtension.close();
        }
    }

    @Test
    void testAclOperation() throws Exception {
        // Test whether the user has authorization to perform the "list ACLs" operation.
        assertThat(guestAdmin.listAcls(AclBindingFilter.ANY).get()).isEmpty();
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.cluster(),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        WILD_CARD_HOST,
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        assertThat(guestAdmin.listAcls(AclBindingFilter.ANY).get()).hasSize(1);

        // test whether the user have authorization to operate create and drop acls.
        FlussPrincipal user1 = new FlussPrincipal("user1", "User");
        AclBinding user1AclBinding =
                new AclBinding(
                        Resource.table("test_db", "test_table"),
                        new AccessControlEntry(
                                user1, "*", OperationType.CREATE, PermissionType.ALLOW));
        List<AclBinding> noAuthorizationAclBinding =
                Arrays.asList(
                        user1AclBinding,
                        new AclBinding(
                                Resource.database("test_db2"),
                                new AccessControlEntry(
                                        new FlussPrincipal("ROLE", "test_role"),
                                        "127.0.0.1",
                                        OperationType.DROP,
                                        PermissionType.ANY)),
                        new AclBinding(
                                Resource.cluster(),
                                new AccessControlEntry(
                                        new FlussPrincipal("ROLE", "test_role"),
                                        "127.0.0.1",
                                        OperationType.DROP,
                                        PermissionType.ALLOW)));
        assertThatThrownBy(() -> guestAdmin.createAcls(noAuthorizationAclBinding).all().get())
                .hasMessageContaining(
                        "Principal %s have no authorization to operate ALL on resource",
                        guestPrincipal);

        aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.cluster(),
                                new AccessControlEntry(
                                        WILD_CARD_PRINCIPAL,
                                        WILD_CARD_HOST,
                                        OperationType.ALL,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        guestAdmin.createAcls(noAuthorizationAclBinding).all().get();

        assertThat(
                        guestAdmin
                                .listAcls(
                                        new AclBindingFilter(
                                                ResourceFilter.ANY,
                                                new AccessControlEntryFilter(
                                                        user1,
                                                        null,
                                                        OperationType.ANY,
                                                        PermissionType.ALLOW)))
                                .get())
                .containsExactlyInAnyOrderElementsOf(Collections.singleton(user1AclBinding));

        Collection<AclBinding> allAclBinds = rootAdmin.listAcls(AclBindingFilter.ANY).get();
        assertThat(guestAdmin.dropAcls(Collections.singletonList(AclBindingFilter.ANY)).all().get())
                .containsExactlyInAnyOrderElementsOf(allAclBinds);
        assertThat(rootAdmin.listAcls(AclBindingFilter.ANY).get()).isEmpty();
    }

    @Test
    void testCreatePartitionWithExplicitBucketCountRequiresWriteAndAlter() throws Exception {
        TablePath path = tableNames.tablePath(TestData.PARTITION_TABLE_PATH);
        rootAdmin
                .createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .distributedBy(3)
                                .partitionedBy("b")
                                .build(),
                        false)
                .get();
        PartitionSpec first = new PartitionSpec(Collections.singletonMap("b", "first"));
        PartitionSpec second = new PartitionSpec(Collections.singletonMap("b", "second"));
        assertThatThrownBy(() -> guestAdmin.createPartition(path, first, 3, false).get())
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("WRITE");

        grantTablePermission(path, OperationType.WRITE);
        guestAdmin.createPartition(path, first, false).get();
        assertThatThrownBy(() -> guestAdmin.createPartition(path, first, 3, true).get())
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("ALTER");
        assertThatThrownBy(() -> guestAdmin.createPartition(path, second, 4, false).get())
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("ALTER");

        grantTablePermission(path, OperationType.ALTER);
        guestAdmin.createPartition(path, first, 3, true).get();
        guestAdmin.createPartition(path, second, 4, false).get();
    }

    private void grantTablePermission(TablePath path, OperationType operation) throws Exception {
        AclBinding binding =
                new AclBinding(
                        Resource.table(path),
                        new AccessControlEntry(
                                guestPrincipal, WILD_CARD_HOST, operation, PermissionType.ALLOW));
        rootAdmin.createAcls(Collections.singletonList(binding)).all().get();
    }

    @Test
    void testAlterDatabase() throws Exception {
        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .createDatabase(
                                                "test-database1", DatabaseDescriptor.EMPTY, false)
                                        .get())
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate CREATE on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.cluster(),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.CREATE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        guestAdmin.createDatabase("test-database2", DatabaseDescriptor.EMPTY, false).get();
        assertThat(rootAdmin.databaseExists("test-database1").get()).isFalse();
        assertThat(rootAdmin.databaseExists("test-database2").get()).isTrue();
    }

    @Test
    void testImpersonationUsesTargetAcls() throws Exception {
        String targetUser = "tenant_a_guest";
        Configuration serviceConf = FLUSS_CLUSTER_EXTENSION.getClientConfig("CLIENT");
        serviceConf.set(ConfigOptions.CLIENT_SECURITY_PROTOCOL, "SASL");
        serviceConf.set(ConfigOptions.CLIENT_SASL_JAAS_USERNAME, "proxy");
        serviceConf.set(ConfigOptions.CLIENT_SASL_JAAS_PASSWORD, "password3");
        Configuration proxyConf = new Configuration(serviceConf);
        proxyConf.set(ConfigOptions.CLIENT_SASL_AUTHORIZATION_ID, targetUser);
        FlussPrincipal targetPrincipal = new FlussPrincipal(targetUser, "User");
        FlussPrincipal servicePrincipal = new FlussPrincipal("proxy", "User");
        try (Connection serviceConn = ConnectionFactory.createConnection(serviceConf);
                Admin serviceAdmin = serviceConn.getAdmin();
                Connection proxyConn = ConnectionFactory.createConnection(proxyConf);
                Admin proxyAdmin = proxyConn.getAdmin()) {
            List<AclBinding> serviceAcls =
                    Collections.singletonList(
                            new AclBinding(
                                    Resource.table(data1TablePathPk),
                                    new AccessControlEntry(
                                            servicePrincipal,
                                            WILD_CARD_HOST,
                                            OperationType.DESCRIBE,
                                            PermissionType.ALLOW)));
            rootAdmin.createAcls(serviceAcls).all().get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(serviceAcls, true);
            assertThat(serviceAdmin.getTableInfo(data1TablePathPk).get().getTablePath())
                    .isEqualTo(data1TablePathPk);
            assertThatThrownBy(() -> proxyAdmin.getTableInfo(data1TablePathPk).get())
                    .cause()
                    .isInstanceOf(AuthorizationException.class)
                    .hasMessageContaining(
                            "Principal " + targetPrincipal + " have no authorization");

            List<AclBinding> aclBindings =
                    Collections.singletonList(
                            new AclBinding(
                                    Resource.table(data1TablePathPk),
                                    new AccessControlEntry(
                                            targetPrincipal,
                                            WILD_CARD_HOST,
                                            OperationType.DESCRIBE,
                                            PermissionType.ALLOW)));
            rootAdmin.createAcls(aclBindings).all().get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
            assertThat(proxyAdmin.getTableInfo(data1TablePathPk).get().getTablePath())
                    .isEqualTo(data1TablePathPk);
        }
    }

    @Test
    void testListDatabases() throws ExecutionException, InterruptedException {
        assertThat(guestAdmin.listDatabases().get())
                .containsExactlyInAnyOrderElementsOf(Collections.emptyList());
        assertThat(rootAdmin.listDatabases().get())
                .containsExactlyInAnyOrderElementsOf(
                        Lists.newArrayList("fluss", data1TablePathPk.getDatabaseName()));

        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.database("fluss"),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
        assertThat(guestAdmin.listDatabases().get()).isEqualTo(Collections.singletonList("fluss"));

        aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.cluster(),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.ALL,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
        assertThat(guestAdmin.listDatabases().get())
                .containsExactlyInAnyOrderElementsOf(
                        Lists.newArrayList("fluss", data1TablePathPk.getDatabaseName()));
    }

    @Test
    void testAlterTable() throws Exception {
        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .createTable(data1TablePath, DATA1_TABLE_DESCRIPTOR, false)
                                        .get())
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate CREATE on resource"
                                        + " Resource{type=DATABASE, name='test_db_1'}",
                                guestPrincipal));
        assertThat(rootAdmin.tableExists(data1TablePath).get()).isFalse();

        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.database(data1TablePath.getDatabaseName()),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.CREATE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        guestAdmin.createTable(data1TablePath, DATA1_TABLE_DESCRIPTOR, false).get();
        assertThat(rootAdmin.tableExists(data1TablePath).get()).isTrue();
    }

    @Test
    void testDescribeTableOperation() throws Exception {
        // test describe table operations like:
        // 1. listTables
        // 2. getTableInfo
        // 3. getTableSchema
        // 4. getLatestKvSnapshots
        // 5. listPartitionInfos
        // 6. describeBuckets
        // 7. getLatestLakeSnapshot
        // 8. listOffsets

        // first check call these methods without authorization.
        assertThat(guestAdmin.listTables(data1TablePathPk.getDatabaseName()).get())
                .isEqualTo(Collections.emptyList());
        assertNoTableDescribeAuth(() -> guestAdmin.getTableInfo(data1TablePathPk).get());
        assertNoTableDescribeAuth(() -> guestAdmin.getTableSchema(data1TablePathPk).get());
        assertNoTableDescribeAuth(() -> guestAdmin.getLatestKvSnapshots(data1TablePathPk).get());
        assertNoTableDescribeAuth(() -> guestAdmin.listPartitionInfos(data1TablePathPk).get());
        assertNoTableDescribeAuth(() -> guestAdmin.describeBuckets(data1TablePathPk).get());
        assertNoTableDescribeAuth(() -> guestAdmin.getLatestLakeSnapshot(data1TablePathPk).get());
        assertNoTableDescribeAuth(
                () ->
                        guestAdmin
                                .listOffsets(
                                        data1TablePathPk,
                                        Arrays.asList(0),
                                        new OffsetSpec.LatestSpec())
                                .all()
                                .get());

        // add acl to allow guest describe table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.database(data1TablePathPk.getDatabaseName()),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // check call these methods with authorization.
        assertThat(guestAdmin.listTables(data1TablePathPk.getDatabaseName()).get())
                .isEqualTo(Collections.singletonList(data1TablePathPk.getTableName()));
        assertThat(guestAdmin.getTableInfo(data1TablePathPk).get().getTablePath())
                .isEqualTo(data1TablePathPk);
        assertThat(guestAdmin.getTableSchema(data1TablePathPk).get().getSchema())
                .isEqualTo(DATA1_SCHEMA_PK);
        assertThat(guestAdmin.tableExists(data1TablePathPk).get()).isTrue();
        assertThat(guestAdmin.getLatestKvSnapshots(data1TablePathPk).get().getBucketIds())
                .containsExactlyInAnyOrder(0, 1, 2);
        assertThat(guestAdmin.describeBuckets(data1TablePathPk).get())
                .hasSize(3)
                .allSatisfy(
                        bucketInfo ->
                                assertThat(bucketInfo.getTablePath()).isEqualTo(data1TablePathPk));
        assertThatThrownBy(() -> guestAdmin.listPartitionInfos(data1TablePathPk).get())
                .rootCause()
                .isInstanceOf(TableNotPartitionedException.class)
                .hasMessageContaining(
                        ("Table '"
                                + tableNames.tablePath("test_db_1", "test_pk_table_1").toString()
                                + "' is not a partitioned table."));
        assertThatThrownBy(() -> guestAdmin.getLatestLakeSnapshot(data1TablePathPk).get())
                .rootCause()
                .isInstanceOf(LakeTableSnapshotNotExistException.class)
                .hasMessageContaining("Lake table snapshot doesn't exist for table");
        assertThat(
                        guestAdmin
                                .listOffsets(
                                        data1TablePathPk,
                                        Arrays.asList(0),
                                        new OffsetSpec.LatestSpec())
                                .all()
                                .get())
                .isNotEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"CoordinatorServer", "TabletServer"})
    void testGetKvSnapshotMetadata(String serverType) throws Exception {
        AdminReadOnlyGateway readOnlyGateway;
        if (serverType.equals("CoordinatorServer")) {
            readOnlyGateway = ((FlussAdmin) guestAdmin).getAdminGateway();
        } else {
            readOnlyGateway = ((FlussAdmin) guestAdmin).getAdminReadOnlyGateway();
        }

        ZooKeeperClient zooKeeperClient = FLUSS_CLUSTER_EXTENSION.getZooKeeperClient();
        TableRegistration tableRegistration = zooKeeperClient.getTable(data1TablePathPk).get();
        long tableId = tableRegistration.tableId;
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        GetKvSnapshotMetadataRequest request = new GetKvSnapshotMetadataRequest();
        request.setTableId(tableId).setBucketId(0).setSnapshotId(0);

        // call getKvSnapshotMetadata without authorization.
        assertNoTableDescribeAuth(() -> readOnlyGateway.getKvSnapshotMetadata(request).get());

        // add acl to allow guest describe table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.database(data1TablePathPk.getDatabaseName()),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // call getKvSnapshotMetadata with authorization. no authorization exception should be
        // thrown.
        assertThatThrownBy(() -> readOnlyGateway.getKvSnapshotMetadata(request).get())
                .rootCause()
                .isInstanceOf(KvSnapshotNotExistException.class)
                .hasMessageContaining("Failed to get kv snapshot metadata for table bucket");
    }

    @Test
    void testGetMetaInfo() throws Exception {
        MetadataRequest metadataRequest =
                ClientRpcMessageUtils.makeMetadataRequest(
                        Collections.singleton(data1TablePathPk), null, null);

        try (RpcClient rpcClient =
                RpcClient.create(guestConf, TestingClientMetricGroup.newInstance())) {
            AdminGateway guestGateway =
                    GatewayClientProxy.createGatewayProxy(
                            () -> FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode("CLIENT"),
                            rpcClient,
                            AdminGateway.class);

            assertThat(guestGateway.metadata(metadataRequest).get().getTableMetadatasList())
                    .isEmpty();

            // if add acl to allow guest read any resource, it will allow to get metadata.
            List<AclBinding> aclBindings =
                    Collections.singletonList(
                            new AclBinding(
                                    Resource.table(data1TablePathPk),
                                    new AccessControlEntry(
                                            guestPrincipal,
                                            "*",
                                            OperationType.DESCRIBE,
                                            PermissionType.ALLOW)));
            rootAdmin.createAcls(aclBindings).all().get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
            assertThat(guestGateway.metadata(metadataRequest).get().getTableMetadatasList())
                    .hasSize(1);
        }
    }

    @Test
    void testInitWriter() throws Exception {
        TablePath writeAclTable = tableNames.tablePath("test_db_1", "write_acl_table");
        TablePath noWriteAclTable = tableNames.tablePath("test_db_1", "no_write_acl_table");

        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build();
        rootAdmin.createTable(writeAclTable, descriptor, false).get();
        TableInfo tableInfo = rootAdmin.getTableInfo(writeAclTable).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableInfo.getTableId());
        // create acl to allow guest write.
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(writeAclTable),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.WRITE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        FlussConnection flussConnection = (FlussConnection) guestConn;
        TabletServerGateway tabletServerGateway =
                flussConnection.getMetadataUpdater().newTabletServerClientForNode(0);

        // test 1: empty table paths
        assertThatThrownBy(() -> tabletServerGateway.initWriter(new InitWriterRequest()).get())
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        "The request of InitWriter requires non empty table paths for"
                                + " authorization.");

        // request contains a table path without permission
        InitWriterRequest noAclRequest = new InitWriterRequest();
        noAclRequest
                .addTablePath()
                .setDatabaseName(noWriteAclTable.getDatabaseName())
                .setTableName(noWriteAclTable.getTableName());

        // test 2: no table has write permission
        assertThatThrownBy(() -> tabletServerGateway.initWriter(noAclRequest).get())
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        ("No WRITE permission among all the tables: ["
                                + tableNames.tablePath("test_db_1", "no_write_acl_table").toString()
                                + "]"));

        // request contains both a table path with/without permission
        InitWriterRequest request = new InitWriterRequest();
        request.addTablePath()
                .setTableName(writeAclTable.getTableName())
                .setDatabaseName(writeAclTable.getDatabaseName());
        request.addTablePath()
                .setTableName(noWriteAclTable.getTableName())
                .setDatabaseName(noWriteAclTable.getDatabaseName());

        // test 3: one table has write permission, the other doesn't have permission
        InitWriterResponse response = tabletServerGateway.initWriter(request).get();
        assertThat(response.getWriterId()).isGreaterThanOrEqualTo(0);
    }

    @Test
    void testIndexTableReadInheritsMainTablePermission() throws Exception {
        TablePath mainTable = tableNames.tablePath("test_db_1", "indexed_acl_table");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .primaryKey("id")
                        .index("idx_name", "name")
                        .build();
        TableAssignment buckets = TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        long mainId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTableWithIndexes(
                                mainTable,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                TableDescriptor.builder()
                                        .schema(schema)
                                        .distributedBy(1, "id")
                                        .build()
                                        .withReplicationFactor(1),
                                buckets,
                                Collections.singletonMap("idx_name", buckets),
                                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                                false);
        long indexId =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getIndexRegistrations(mainTable, schema)
                        .get("idx_name")
                        .getIndexTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(new TableBucket(mainId, 0));
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(new TableBucket(indexId, 0));
        try (Table table = rootConn.getTable(mainTable)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "alice")).get(30, TimeUnit.SECONDS);
            Lookuper lookuper = table.newLookup().lookupBy("name").createLookuper();
            assertThat(lookuper.lookup(row("alice")).get(30, TimeUnit.SECONDS).getRowList())
                    .hasSize(1);
        }
        Resource resource = Resource.table(mainTable);
        List<AclBinding> acl =
                Collections.singletonList(
                        new AclBinding(
                                resource,
                                new AccessControlEntry(
                                        guestPrincipal,
                                        WILD_CARD_HOST,
                                        READ,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(acl).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(acl, true);
        try (Table table = guestConn.getTable(mainTable)) {
            Lookuper lookuper = table.newLookup().lookupBy("name").createLookuper();
            assertThat(lookuper.lookup(row("alice")).get(30, TimeUnit.SECONDS).getRowList())
                    .hasSize(1);
            rootAdmin
                    .dropAcls(
                            Collections.singletonList(
                                    new AclBindingFilter(
                                            new ResourceFilter(
                                                    resource.getType(), resource.getName()),
                                            new AccessControlEntryFilter(
                                                    guestPrincipal,
                                                    WILD_CARD_HOST,
                                                    READ,
                                                    PermissionType.ALLOW))))
                    .all()
                    .get();
            FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(acl, false);
            assertThatThrownBy(() -> lookuper.lookup(row("absent")).get(30, TimeUnit.SECONDS))
                    .rootCause()
                    .isInstanceOf(AuthorizationException.class)
                    .hasMessageContaining(mainTable.getTableName())
                    .hasMessageContaining(mainTable.getDatabaseName());
        }
    }

    @Test
    void testProduceWithNoWriteAuthorization() throws Exception {
        TablePath writeAclTable = tableNames.tablePath("test_db_1", "write_acl_table_1");
        TablePath noWriteAclTable = tableNames.tablePath("test_db_1", "no_write_acl_table_1");
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build();
        rootAdmin.createTable(writeAclTable, descriptor, false).get();
        rootAdmin.createTable(noWriteAclTable, descriptor, false).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(
                rootAdmin.getTableInfo(writeAclTable).get().getTableId());
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(
                rootAdmin.getTableInfo(noWriteAclTable).get().getTableId());

        // create acl to allow guest write for writeAclTable.
        List<AclBinding> aclBindingOfWriteAclTables =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(writeAclTable),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.WRITE,
                                        PermissionType.ALLOW)));
        List<AclBinding> aclBindingOfNoWriteAclTables =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(noWriteAclTable),
                                new AccessControlEntry(
                                        guestPrincipal, "*", READ, PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindingOfWriteAclTables).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindingOfWriteAclTables, true);
        rootAdmin.createAcls(aclBindingOfNoWriteAclTables).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindingOfNoWriteAclTables, true);

        // 1. Try to write data to noWriteAclTable. It should throw AuthorizationException because
        // of request writeId failed.
        try (Table table = guestConn.getTable(noWriteAclTable)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            assertThatThrownBy(() -> appendWriter.append(row(1, "a")).get())
                    .hasRootCauseInstanceOf(AuthorizationException.class)
                    .rootCause()
                    .hasMessageContaining(
                            String.format(
                                    "No WRITE permission among all the tables: %s",
                                    Collections.singletonList(noWriteAclTable)));
        }

        // 2. Try to write data to writeAclTable. It will succeed and writeId will be set.
        try (Table table = guestConn.getTable(writeAclTable)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            appendWriter.append(row(1, "a")).get();
        }

        // 3. Try to write data to writeAclTable again. It will throw AuthorizationException because
        // of no write permission.
        // Note: If guestUser have permission for table lists: [writeAclTable, noWriteAclTable].
        // When we give WRITE permission to writeAclTable for guestUser, guestUser will have
        // INIT_WRITER permission for both writeAclTable and noWriteAclTable.
        // In this case, when guestUser try to write noWriteAclTable, Fluss client can get writerId
        // but can not to write to noWriteAclTable because of no WRITE permission.
        try (Table table = guestConn.getTable(noWriteAclTable)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            assertThatThrownBy(() -> appendWriter.append(row(1, "a")).get())
                    .hasRootCauseInstanceOf(AuthorizationException.class)
                    .rootCause()
                    .hasMessageContaining(
                            String.format(
                                    "Principal FlussPrincipal{name='guest', type='User'} have no"
                                            + " authorization to operate WRITE on resource"
                                            + " Resource{type=TABLE, name='%s'} ",
                                    noWriteAclTable));
        }
    }

    @Test
    void testFetchAuthorizationPreservesBucketOrder() throws Exception {
        TablePath allowedPath = tableNames.tablePath("test_db_1", "fetch_order_allowed");
        rootAdmin
                .createTable(
                        allowedPath,
                        TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(9).build(),
                        false)
                .get();
        long allowedTableId = rootAdmin.getTableInfo(allowedPath).get().getTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(allowedTableId);

        Map<Integer, List<TableBucket>> bucketsByLeader = new HashMap<>();
        for (int bucketId = 0; bucketId < 9; bucketId++) {
            TableBucket bucket = new TableBucket(allowedTableId, bucketId);
            int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
            bucketsByLeader.computeIfAbsent(leader, ignored -> new ArrayList<>()).add(bucket);
        }
        Map.Entry<Integer, List<TableBucket>> sameLeader =
                bucketsByLeader.entrySet().stream()
                        .filter(entry -> entry.getValue().size() >= 2)
                        .findFirst()
                        .get();
        TableBucket first = sameLeader.getValue().get(0);
        TableBucket second = sameLeader.getValue().get(1);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(first);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(second);
        TabletServerGateway rootGateway =
                ((FlussConnection) rootConn)
                        .getMetadataUpdater()
                        .newTabletServerClientForNode(sameLeader.getKey());
        for (TableBucket bucket : Arrays.asList(first, second)) {
            rootGateway
                    .produceLog(
                            newProduceLogRequest(
                                    allowedTableId,
                                    bucket.getBucket(),
                                    -1,
                                    genMemoryLogRecordsByObject(DATA1)))
                    .get();
        }

        List<AclBinding> readAcl =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(allowedPath),
                                new AccessControlEntry(
                                        guestPrincipal, "*", READ, PermissionType.ALLOW)));
        rootAdmin.createAcls(readAcl).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(readAcl, true);
        TabletServerGateway guestGateway =
                ((FlussConnection) guestConn)
                        .getMetadataUpdater()
                        .newTabletServerClientForNode(sameLeader.getKey());
        long deniedTableId = rootAdmin.getTableInfo(data1TablePathPk).get().getTableId();

        for (TableBucket leading : Arrays.asList(first, second)) {
            TableBucket trailing = leading.equals(first) ? second : first;
            FetchLogRequest request = new FetchLogRequest().setFollowerServerId(-1).setMaxBytes(1);
            request.addAllTablesReqs(
                    Arrays.asList(
                            fetchTableRequest(allowedTableId, leading.getBucket()),
                            fetchTableRequest(deniedTableId, 0),
                            fetchTableRequest(allowedTableId, trailing.getBucket())));
            FetchLogResponse response = guestGateway.fetchLog(request).get();
            try {
                assertThat(fetchBucketResponse(response, leading).getRecordsSize()).isPositive();
                assertThat(fetchBucketResponse(response, trailing).getRecordsSize()).isZero();
                assertThat(
                                fetchBucketResponse(response, new TableBucket(deniedTableId, 0))
                                        .getErrorCode())
                        .isEqualTo(Errors.AUTHORIZATION_EXCEPTION.code());
            } finally {
                if (response.getParsedByteBuf() != null) {
                    response.getParsedByteBuf().release();
                }
            }
        }
    }

    private static PbFetchLogReqForTable fetchTableRequest(long tableId, int bucketId) {
        PbFetchLogReqForTable request =
                new PbFetchLogReqForTable().setTableId(tableId).setProjectionPushdownEnabled(false);
        request.addAllBucketsReqs(
                Collections.singletonList(
                        new PbFetchLogReqForBucket()
                                .setBucketId(bucketId)
                                .setFetchOffset(0L)
                                .setMaxFetchBytes(Integer.MAX_VALUE)));
        return request;
    }

    private static PbFetchLogRespForBucket fetchBucketResponse(
            FetchLogResponse response, TableBucket bucket) {
        return response.getTablesRespsList().stream()
                .filter(table -> table.getTableId() == bucket.getTableId())
                .flatMap(table -> table.getBucketsRespsList().stream())
                .filter(result -> result.getBucketId() == bucket.getBucket())
                .findFirst()
                .get();
    }

    @Test
    void testProduceAndConsumer() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder().schema(DATA1_SCHEMA).distributedBy(1).build();
        rootAdmin.createTable(data1TablePath, descriptor, false).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(
                rootAdmin.getTableInfo(data1TablePath).get().getTableId());
        // create acl to allow guest write.
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePath),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.WRITE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
        try (Table table = guestConn.getTable(data1TablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            appendWriter.append(row(1, "a")).get();

            try (BatchScanner batchScanner =
                    table.newScan()
                            .limit(1)
                            .createBatchScanner(
                                    new TableBucket(table.getTableInfo().getTableId(), 0))) {
                assertThatThrownBy(() -> batchScanner.pollBatch(Duration.ofMinutes(1)))
                        .hasMessageContaining(
                                String.format(
                                        "Principal FlussPrincipal{name='guest', type='User'} have"
                                                + " no authorization to operate %s on resource"
                                                + " Resource{type=TABLE, name='%s'}",
                                        READ, data1TablePath));
            }
            rootAdmin
                    .createAcls(
                            Collections.singletonList(
                                    new AclBinding(
                                            Resource.table(data1TablePath),
                                            new AccessControlEntry(
                                                    guestPrincipal,
                                                    "*",
                                                    READ,
                                                    PermissionType.ALLOW))))
                    .all()
                    .get();

            // wait for acl notify to tablet server.
            retry(
                    Duration.ofMinutes(1),
                    () ->
                            assertThat(
                                            catchThrowable(
                                                    (() -> {
                                                        try (BatchScanner batchScanner =
                                                                table.newScan()
                                                                        .limit(1)
                                                                        .createBatchScanner(
                                                                                new TableBucket(
                                                                                        table.getTableInfo()
                                                                                                .getTableId(),
                                                                                        0))) {
                                                            CloseableIterator<InternalRow>
                                                                    internalRowCloseableIterator =
                                                                            batchScanner.pollBatch(
                                                                                    Duration
                                                                                            .ofMinutes(
                                                                                                    1));
                                                            assertThat(internalRowCloseableIterator)
                                                                    .hasNext();
                                                            assertThat(
                                                                            internalRowCloseableIterator
                                                                                    .next())
                                                                    .isEqualTo(row(1, "a"));
                                                        }
                                                    })))
                                    .doesNotThrowAnyException());
        }
    }

    @Test
    void testDescribeClusterAuthorization() throws Exception {
        assertThat(guestAdmin.getServerNodes().get()).hasSize(4);
        assertThatThrownBy(
                        () ->
                                ((FlussAdmin) guestAdmin)
                                        .getAdminGateway()
                                        .describeCluster(new DescribeClusterRequest())
                                        .get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("DESCRIBE")
                .hasMessageContaining("CLUSTER");
        assertThatThrownBy(() -> guestAdmin.describeCluster().get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class);
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.DESCRIBE,
                                                PermissionType.ALLOW))))
                .all()
                .get();
        assertThat(guestAdmin.describeCluster().get().getTabletServers()).hasSize(3);
        assertThat(guestAdmin.describeCluster().get().getTabletServerLoads()).hasSize(3);
        assertThat(guestAdmin.getServerNodes().get()).hasSize(4);
    }

    @Test
    void testDynamicConfigs() throws ExecutionException, InterruptedException {
        assertThatThrownBy(() -> guestAdmin.describeClusterConfigs().get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate DESCRIBE on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.DESCRIBE,
                                                PermissionType.ALLOW))))
                .all()
                .get();
        Collection<ConfigEntry> configToResourceConfigs = guestAdmin.describeClusterConfigs().get();
        assertThat(configToResourceConfigs)
                .contains(
                        new ConfigEntry(
                                DATALAKE_FORMAT.key(),
                                "paimon",
                                ConfigEntry.ConfigSource.INITIAL_SERVER_CONFIG));

        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .alterClusterConfigs(
                                                Collections.singletonList(
                                                        new AlterConfig(
                                                                DATALAKE_FORMAT.key(),
                                                                null,
                                                                AlterConfigOpType.SET)))
                                        .get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate ALTER on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.ALTER,
                                                PermissionType.ALLOW))))
                .all()
                .get();
        guestAdmin
                .alterClusterConfigs(
                        Collections.singletonList(
                                new AlterConfig(
                                        DATALAKE_FORMAT.key(), null, AlterConfigOpType.SET)))
                .get();
        assertThat(guestAdmin.describeClusterConfigs().get())
                .contains(
                        new ConfigEntry(
                                DATALAKE_FORMAT.key(),
                                null,
                                ConfigEntry.ConfigSource.DYNAMIC_SERVER_CONFIG))
                .doesNotContain(
                        new ConfigEntry(
                                DATALAKE_FORMAT.key(),
                                "paimon",
                                ConfigEntry.ConfigSource.INITIAL_SERVER_CONFIG));
    }

    @Test
    void testControlledShutdown() throws Exception {
        ControlledShutdownRequest request =
                new ControlledShutdownRequest().setTabletServerId(-1).setTabletServerEpoch(-1);

        try (RpcClient rpcClient =
                RpcClient.create(guestConf, TestingClientMetricGroup.newInstance())) {
            CoordinatorGateway guestGateway =
                    GatewayClientProxy.createGatewayProxy(
                            () -> FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode("CLIENT"),
                            rpcClient,
                            CoordinatorGateway.class);

            // test controlledShutdown without ALTER permission on cluster resource
            assertThatThrownBy(() -> guestGateway.controlledShutdown(request).get())
                    .rootCause()
                    .isInstanceOf(AuthorizationException.class)
                    .hasMessageContaining(
                            String.format(
                                    "Principal %s have no authorization to operate ALTER on"
                                            + " resource Resource{type=CLUSTER, name='fluss-cluster'}",
                                    guestPrincipal));
        }

        // test controlledShutdown with internal connection (FLUSS listener)
        // Internal connections should bypass authorization check
        CoordinatorGateway internalGateway =
                GatewayClientProxy.createGatewayProxy(
                        () -> FLUSS_CLUSTER_EXTENSION.getCoordinatorServerNode("FLUSS"),
                        FLUSS_CLUSTER_EXTENSION.getRpcClient(),
                        CoordinatorGateway.class);

        // Even without any ACL permission, internal connection should succeed
        // (won't throw AuthorizationException)
        // The request may fail for other reasons (e.g., invalid server id),
        // but it should not fail due to authorization
        assertThatThrownBy(() -> internalGateway.controlledShutdown(request).get())
                .rootCause()
                .isNotInstanceOf(AuthorizationException.class);
    }

    @Test
    void testAddServerTag() throws Exception {
        // test addServerTag without ALTER permission on cluster resource
        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .addServerTag(
                                                Collections.singletonList(0),
                                                ServerTag.PERMANENT_OFFLINE)
                                        .get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate ALTER on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        // add ALTER permission to guest user on cluster resource
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.ALTER,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // test addServerTag with ALTER permission should succeed
        guestAdmin.addServerTag(Collections.singletonList(0), ServerTag.PERMANENT_OFFLINE).get();

        // recover server tag
        guestAdmin.removeServerTag(Collections.singletonList(0), ServerTag.PERMANENT_OFFLINE).get();
    }

    @Test
    void testRemoveServerTag() throws Exception {
        // test removeServerTag without ALTER permission on cluster resource
        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .removeServerTag(
                                                Collections.singletonList(0),
                                                ServerTag.PERMANENT_OFFLINE)
                                        .get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate ALTER on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        // add ALTER permission to guest user on cluster resource
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.ALTER,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // test removeServerTag with ALTER permission should succeed
        guestAdmin.removeServerTag(Collections.singletonList(0), ServerTag.PERMANENT_OFFLINE).get();
    }

    @Test
    void testServerTagByRackNoMatchStillRequiresAlterPermission() throws Exception {
        List<String> missingRack = Collections.singletonList("missing-rack");

        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .addServerTagByRack(
                                                missingRack, ServerTag.PERMANENT_OFFLINE)
                                        .get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate ALTER on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        assertThatThrownBy(
                        () ->
                                guestAdmin
                                        .removeServerTagByRack(
                                                missingRack, ServerTag.PERMANENT_OFFLINE)
                                        .get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate ALTER on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.ALTER,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // Both operations remain no-ops when authorized and no rack matches.
        guestAdmin.addServerTagByRack(missingRack, ServerTag.PERMANENT_OFFLINE).get();
        guestAdmin.removeServerTagByRack(missingRack, ServerTag.PERMANENT_OFFLINE).get();
    }

    @Test
    void testRebalance() throws Exception {
        // test rebalance without WRITE permission on cluster resource
        assertThatThrownBy(() -> guestAdmin.rebalance(Collections.emptyList()).get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate WRITE on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        // add WRITE permission to guest user on cluster resource
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.WRITE,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // test rebalance with WRITE permission should succeed
        guestAdmin.rebalance(Collections.emptyList()).get();
    }

    @Test
    void testListRebalanceProgress() throws Exception {
        // test listRebalanceProgress without DESCRIBE permission on cluster resource
        assertThatThrownBy(() -> guestAdmin.listRebalanceProgress(null).get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate DESCRIBE on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        // add DESCRIBE permission to guest user on cluster resource
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.DESCRIBE,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // test listRebalanceProgress with DESCRIBE permission should succeed
        guestAdmin.listRebalanceProgress(null).get();
    }

    @Test
    void testCancelRebalance() throws Exception {
        // test cancelRebalance without WRITE permission on cluster resource
        assertThatThrownBy(() -> guestAdmin.cancelRebalance(null).get())
                .rootCause()
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate WRITE on resource"
                                        + " Resource{type=CLUSTER, name='fluss-cluster'}",
                                guestPrincipal));

        // add WRITE permission to guest user on cluster resource
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                "*",
                                                OperationType.WRITE,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // test cancelRebalance with WRITE permission should succeed
        guestAdmin.cancelRebalance(null).get();
    }

    @Test
    void testRebalanceDuringConcurrentTableCreation() throws Exception {
        // Setup WRITE permission on the cluster for the guest user to allow rebalance operations.
        rootAdmin
                .createAcls(
                        Collections.singletonList(
                                new AclBinding(
                                        Resource.cluster(),
                                        new AccessControlEntry(
                                                guestPrincipal,
                                                WILD_CARD_HOST,
                                                OperationType.WRITE,
                                                PermissionType.ALLOW))))
                .all()
                .get();

        // Run multiple iterations to catch potential race conditions between
        // table creation events and rebalance plan generation.
        // Locally verified with 50+ iterations without failures.
        for (int i = 0; i < 5; i++) {
            TablePath transientTable =
                    tableNames.tablePath("test_db_1", "transient_rebalance_table_" + i);

            // Trigger table creation. We do not wait for the table to be "ready"
            // to maximize the chance of the rebalancer encountering transient metadata.
            CompletableFuture<Void> createTableFuture =
                    rootAdmin.createTable(transientTable, DATA1_TABLE_DESCRIPTOR_PK, false);

            try {
                // Attempt to rebalance the cluster.
                // This verifies that the rebalance operation is robust against transient table
                // states (e.g., leader elected but not yet present in the assignment list).
                assertThatCode(() -> guestAdmin.rebalance(Collections.emptyList()).get())
                        .doesNotThrowAnyException();
            } finally {
                // Finish creation before cleanup, even if the rebalance assertion fails.
                createTableFuture.get();
                rootAdmin.dropTable(transientTable, true).get();
            }
        }
    }

    // ------------------------------------------------------------------------
    //  KV Snapshot Lease Authorization Tests
    // ------------------------------------------------------------------------

    @Test
    void testAcquireKvSnapshotLease() throws Exception {
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        long tableId = tableInfo.getTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        KvSnapshotLease kvSnapshotLease =
                guestAdmin.createKvSnapshotLease(
                        "test-acquire-lease", Duration.ofDays(1).toMillis());
        Map<TableBucket, Long> snapshotIds = new HashMap<>();
        snapshotIds.put(new TableBucket(tableId, 0), 0L);

        // test acquireKvSnapshotLease without READ permission on table resource
        assertThatThrownBy(() -> kvSnapshotLease.acquireSnapshots(snapshotIds).get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate READ on resource"
                                        + " Resource{type=TABLE, name='%s'}",
                                guestPrincipal, data1TablePathPk));

        // add READ permission to guest user on table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePathPk),
                                new AccessControlEntry(
                                        guestPrincipal, "*", READ, PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test acquireKvSnapshotLease with READ permission should succeed
        // (no AuthorizationException should be thrown)
        kvSnapshotLease.acquireSnapshots(snapshotIds).get();

        // cleanup: drop the lease using root admin
        guestAdmin
                .createKvSnapshotLease("test-acquire-lease", Duration.ofDays(1).toMillis())
                .dropLease()
                .get();
    }

    @Test
    void testGetDeletionVectors() throws Exception {
        TableBucket bucket =
                new TableBucket(rootAdmin.getTableInfo(data1TablePathPk).get().getTableId(), 0);
        allowGuest(OperationType.DESCRIBE, data1TablePathPk);
        assertThatThrownBy(
                        () -> guestAdmin.getDeletionVectors(data1TablePathPk, bucket, null).get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining("operate READ on resource");

        allowGuest(READ, data1TablePathPk);
        assertThatThrownBy(
                        () -> guestAdmin.getDeletionVectors(data1TablePathPk, bucket, null).get())
                .rootCause()
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("has no deletion vectors");
    }

    private void allowGuest(OperationType operation, TablePath tablePath) throws Exception {
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(tablePath),
                                new AccessControlEntry(
                                        guestPrincipal, "*", operation, PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);
    }

    @Test
    void testReleaseKvSnapshotLease() throws Exception {
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        long tableId = tableInfo.getTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        AdminGateway guestGateway = ((FlussAdmin) guestAdmin).getAdminGateway();
        ReleaseKvSnapshotLeaseRequest request =
                ClientRpcMessageUtils.makeReleaseKvSnapshotLeaseRequest(
                        "test-release-lease", Collections.singleton(new TableBucket(tableId, 0)));

        // test releaseKvSnapshotLease without READ permission on table resource
        assertThatThrownBy(() -> guestGateway.releaseKvSnapshotLease(request).get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate READ on resource"
                                        + " Resource{type=TABLE, name='%s'}",
                                guestPrincipal, data1TablePathPk));

        // add READ permission to guest user on table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePathPk),
                                new AccessControlEntry(
                                        guestPrincipal, "*", READ, PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test releaseKvSnapshotLease with READ permission should succeed
        // (the lease doesn't exist, but no AuthorizationException should be thrown)
        guestGateway.releaseKvSnapshotLease(request).get();
    }

    @Test
    void testDropKvSnapshotLease() throws Exception {
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        long tableId = tableInfo.getTableId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);

        KvSnapshotLease kvSnapshotLease =
                guestAdmin.createKvSnapshotLease("test-drop-lease", Duration.ofDays(1).toMillis());
        Map<TableBucket, Long> snapshotIds = new HashMap<>();
        snapshotIds.put(new TableBucket(tableId, 0), 0L);

        // this there is no lease exists, so no AuthorizationException should be thrown
        kvSnapshotLease.dropLease().get();

        // add READ permission to guest user on table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePathPk),
                                new AccessControlEntry(
                                        guestPrincipal, "*", READ, PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test acquireKvSnapshotLease with READ permission should succeed
        // (no AuthorizationException should be thrown)
        kvSnapshotLease.acquireSnapshots(snapshotIds).get();

        // remove the READ permission to guest user on table resource
        rootAdmin.dropAcls(Collections.singletonList(AclBindingFilter.ANY)).all().get();

        // After removing the READ permission, AuthorizationException should be thrown
        assertThatThrownBy(() -> kvSnapshotLease.dropLease().get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate READ on resource"
                                        + " Resource{type=TABLE, name='%s'}",
                                guestPrincipal, data1TablePathPk));

        // add READ permission to guest user on table resource
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test dropKvSnapshotLease with READ permission should succeed
        // (no AuthorizationException should be thrown)
        kvSnapshotLease.dropLease().get();
    }

    // ------------------------------------------------------------------------
    //  Producer Offsets Authorization Tests
    // ------------------------------------------------------------------------

    @Test
    void testRegisterProducerOffsetsAuthorization() throws Exception {
        String producerId = "test-producer-auth-" + System.currentTimeMillis();
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        long tableId = tableInfo.getTableId();

        Map<TableBucket, Long> offsets = new HashMap<>();
        offsets.put(new TableBucket(tableId, 0), 100L);

        // test registerProducerOffsets without WRITE permission on table resource
        assertThatThrownBy(() -> guestAdmin.registerProducerOffsets(producerId, offsets).get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate WRITE on resource"
                                        + " Resource{type=TABLE, name='%s'}",
                                guestPrincipal, data1TablePathPk));

        // add WRITE permission to guest user on table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePathPk),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.WRITE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test registerProducerOffsets with WRITE permission should succeed
        guestAdmin.registerProducerOffsets(producerId, offsets).get();

        // cleanup
        rootAdmin.deleteProducerOffsets(producerId).get();
    }

    @Test
    void testDeleteProducerOffsetsAuthorization() throws Exception {
        String producerId = "test-producer-delete-auth-" + System.currentTimeMillis();
        TableInfo tableInfo = rootAdmin.getTableInfo(data1TablePathPk).get();
        long tableId = tableInfo.getTableId();

        Map<TableBucket, Long> offsets = new HashMap<>();
        offsets.put(new TableBucket(tableId, 0), 100L);

        // register offsets as root user first
        rootAdmin.registerProducerOffsets(producerId, offsets).get();

        // test deleteProducerOffsets without WRITE permission on table resource
        assertThatThrownBy(() -> guestAdmin.deleteProducerOffsets(producerId).get())
                .rootCause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        String.format(
                                "Principal %s have no authorization to operate WRITE on resource"
                                        + " Resource{type=TABLE, name='%s'}",
                                guestPrincipal, data1TablePathPk));

        // add WRITE permission to guest user on table resource
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(data1TablePathPk),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.WRITE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // test deleteProducerOffsets with WRITE permission should succeed
        guestAdmin.deleteProducerOffsets(producerId).get();
    }

    @Test
    void testDatabaseExistsAuthorization() throws Exception {
        String testDbName = "test_db_exists_auth";

        // 1. Create database as root (super user can do everything)
        rootAdmin.createDatabase(testDbName, DatabaseDescriptor.EMPTY, false).get();

        // 2. Guest user WITHOUT DESCRIBE permission should get false (hiding existence)
        assertThat(guestAdmin.databaseExists(testDbName).get())
                .as("Guest without DESCRIBE permission should not see database exists")
                .isFalse();

        // 3. Non-existent database should also return false
        assertThat(guestAdmin.databaseExists("non_existent_db").get())
                .as("Non-existent database should return false")
                .isFalse();

        // 4. Root user (super user) should see database exists
        assertThat(rootAdmin.databaseExists(testDbName).get())
                .as("Root user should always see database exists")
                .isTrue();

        // 5. Grant DESCRIBE permission to guest on the database
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.database(testDbName),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // 6. Now guest WITH DESCRIBE permission should see database exists
        assertThat(guestAdmin.databaseExists(testDbName).get())
                .as("Guest with DESCRIBE permission should see database exists")
                .isTrue();

        // 7. Verify non-existent database still returns false (not an authorization issue)
        assertThat(guestAdmin.databaseExists("non_existent_db").get())
                .as("Non-existent database should still return false even with permissions")
                .isFalse();

        // Cleanup
        rootAdmin.dropDatabase(testDbName, true, true).get();
    }

    @Test
    void testTableExistsAuthorization() throws Exception {
        TablePath testTablePath =
                tableNames.tablePath(data1TablePathPk.getDatabaseName(), "test_table_exists_auth");

        // 1. Create table as root
        rootAdmin.createTable(testTablePath, DATA1_TABLE_DESCRIPTOR_PK, false).get();
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(
                rootAdmin.getTableInfo(testTablePath).get().getTableId());

        // 2. Guest WITHOUT permission should get false
        assertThat(guestAdmin.tableExists(testTablePath).get())
                .as("Guest without permission should not see table exists")
                .isFalse();

        // 3. Root user should see table exists
        assertThat(rootAdmin.tableExists(testTablePath).get())
                .as("Root user should see table exists")
                .isTrue();

        // 4. Grant DESCRIBE permission on the table
        List<AclBinding> aclBindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(testTablePath),
                                new AccessControlEntry(
                                        guestPrincipal,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        rootAdmin.createAcls(aclBindings).all().get();
        FLUSS_CLUSTER_EXTENSION.waitUntilAuthenticationSync(aclBindings, true);

        // 5. Guest WITH permission should now see table exists
        assertThat(guestAdmin.tableExists(testTablePath).get())
                .as("Guest with DESCRIBE permission should see table exists")
                .isTrue();

        // 6. Verify non-existent table returns false
        TablePath nonExistentTable =
                tableNames.tablePath(data1TablePathPk.getDatabaseName(), "non_existent_table");
        assertThat(guestAdmin.tableExists(nonExistentTable).get())
                .as("Non-existent table should return false")
                .isFalse();

        // Cleanup
        rootAdmin.dropTable(testTablePath, true).get();
    }

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3);
        // set a shorter max lag time to make tests in FlussFailServerTableITCase faster
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(10));
        // set default datalake format for the cluster and enable datalake tables
        conf.set(DATALAKE_FORMAT, DataLakeFormat.PAIMON);

        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, MemorySize.parse("1mb"));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, MemorySize.parse("1kb"));

        // set security information.
        conf.setString(ConfigOptions.SERVER_SECURITY_PROTOCOL_MAP.key(), "CLIENT:sasl");
        conf.setString("security.sasl.enabled.mechanisms", "plain");
        conf.setString(
                "security.sasl.plain.jaas.config",
                "org.apache.fluss.security.auth.sasl.plain.PlainLoginModule required "
                        + "    user_root=\"password\" "
                        + "    user_guest=\"password2\" "
                        + "    user_proxy=\"password3\";");
        conf.setString(
                "security.sasl.listener.name.client.plain.proxy-users", "proxy:tenant_a_guest");
        conf.set(ConfigOptions.SUPER_USERS, "User:root");
        conf.set(ConfigOptions.AUTHORIZER_ENABLED, true);
        return conf;
    }

    private void assertNoTableDescribeAuth(ThrowableAssert.ThrowingCallable callable) {
        assertThatThrownBy(callable)
                .cause()
                .isInstanceOf(AuthorizationException.class)
                .hasMessageContaining(
                        ("Principal FlussPrincipal{name='guest', type='User'} have no authorization"
                                + " to operate DESCRIBE on resource Resource{type=TABLE,"
                                + " name='"
                                + tableNames.tablePath("test_db_1", "test_pk_table_1").toString()
                                + "'}"));
    }
}
