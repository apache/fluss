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

package org.apache.fluss.server.metadata;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.CreateAclsRequest;
import org.apache.fluss.rpc.messages.MetadataRequest;
import org.apache.fluss.rpc.messages.PbIndexMetadata;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.security.acl.AccessControlEntry;
import org.apache.fluss.security.acl.AclBinding;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.PermissionType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Collections;
import java.util.List;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.toPbAclInfos;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newMetadataRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Metadata discovery through the owning table's RPC and authorization boundary. */
class SecondaryIndexDiscoveryITCase {
    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setCoordinatorServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setTabletServerListeners("FLUSS://localhost:0, CLIENT://localhost:0")
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.AUTHORIZER_ENABLED, true)
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1))
                    .build();

    private final TablePath path = new TestTableNames().tablePath("discovery", "orders");
    private final MetadataRequest request = newMetadataRequest(Collections.singletonList(path));
    private MetadataManager manager;
    private ZooKeeperClient zk;
    private TabletServerGateway tablet;
    private CoordinatorGateway coordinator;

    @BeforeEach
    void setup() throws Exception {
        zk = CLUSTER.getZooKeeperClient();
        manager = CLUSTER.getMetadataManager();
        manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        coordinator = CLUSTER.newCoordinatorClient();
        tablet = CLUSTER.newTabletServerClientForNode(0);
    }

    private IndexRegistration createTable() throws Exception {
        TableAssignment assignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("v", DataTypes.INT())
                                        .primaryKey("id")
                                        .index("by_v", "v")
                                        .build())
                        .distributedBy(1)
                        .build()
                        .withReplicationFactor(1);
        long id =
                manager.createTableWithIndexes(
                        path,
                        CLUSTER.getRemoteDataDir(),
                        descriptor,
                        assignment,
                        Collections.singletonMap("by_v", assignment),
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
        IndexRegistration index =
                zk.getIndexRegistrations(path, descriptor.getSchema()).get("by_v");
        CLUSTER.waitAndGetLeaderReplica(new TableBucket(id, 0));
        CLUSTER.waitAndGetLeaderReplica(new TableBucket(index.getIndexTableId(), 0));
        return index;
    }

    @Test
    void testOwnerDescribeAndRecreation() throws Exception {
        IndexRegistration original = createTable();
        CoordinatorGateway external = CLUSTER.newCoordinatorClient("CLIENT");
        assertThat(external.metadata(request).get().getTableMetadatasList()).isEmpty();
        TabletServerGateway externalTablet =
                GatewayClientProxy.createGatewayProxy(
                        () -> CLUSTER.getTabletServerNodes("CLIENT").get(0),
                        CLUSTER.getRpcClient(),
                        TabletServerGateway.class);
        assertThat(externalTablet.metadata(request).get().getTableMetadatasList()).isEmpty();
        List<AclBinding> bindings =
                Collections.singletonList(
                        new AclBinding(
                                Resource.table(path),
                                new AccessControlEntry(
                                        FlussPrincipal.ANONYMOUS,
                                        "*",
                                        OperationType.DESCRIBE,
                                        PermissionType.ALLOW)));
        coordinator.createAcls(new CreateAclsRequest().addAllAcls(toPbAclInfos(bindings))).get();
        CLUSTER.waitUntilAuthenticationSync(bindings, true);
        assertDiscovery(external.metadata(request).get().getTableMetadatasList(), original);
        assertDiscovery(tablet.metadata(request).get().getTableMetadatasList(), original);
        coordinator
                .dropTable(newDropTableRequest(path.getDatabaseName(), path.getTableName(), false))
                .get();
        IndexRegistration replacement = createTable();
        assertThat(replacement.getIndexTableId()).isNotEqualTo(original.getIndexTableId());
        assertDiscovery(tablet.metadata(request).get().getTableMetadatasList(), replacement);
    }

    private static void assertDiscovery(List<PbTableMetadata> tables, IndexRegistration expected) {
        assertThat(tables).hasSize(1);
        assertThat(tables.get(0).getTableId()).isEqualTo(expected.getMainTableId());
        assertThat(tables.get(0).getIndexMetadatasList()).hasSize(1);
        PbIndexMetadata index = tables.get(0).getIndexMetadatasList().get(0);
        assertThat(index.getIndexName()).isEqualTo("by_v");
        assertThat(index.getIndexTableId()).isEqualTo(expected.getIndexTableId());
        assertThat(index.getBucketCount()).isOne();
        assertThat(index.hasDeleted()).isFalse();
        assertThat(index.getBucketMetadatasList()).hasSize(1);
    }

    @Test
    void testStaleRegistrationOnCacheMiss() throws Exception {
        IndexRegistration index = createTable();
        String node = IndexZNode.path(path, "by_v");
        IndexRegistration stale =
                new IndexRegistration(
                        index.getMainTableId() + 1000,
                        index.getIndexTableId(),
                        1,
                        index.getProperties(),
                        index.getRemoteDataDir());
        try {
            zk.getCuratorClient().setData().forPath(node, IndexZNode.encode(stale));
            CLUSTER.getTabletServerById(0).getMetadataCache().clearTableMetadata();
            assertThatThrownBy(() -> tablet.metadata(request).get())
                    .hasRootCauseInstanceOf(LeaderNotAvailableException.class);
            zk.getCuratorClient().delete().forPath(node);
            assertThatThrownBy(() -> tablet.metadata(request).get())
                    .hasRootCauseInstanceOf(LeaderNotAvailableException.class);
        } finally {
            zk.getCuratorClient().create().orSetData().forPath(node, IndexZNode.encode(index));
        }
        assertDiscovery(tablet.metadata(request).get().getTableMetadatasList(), index);
    }
}
