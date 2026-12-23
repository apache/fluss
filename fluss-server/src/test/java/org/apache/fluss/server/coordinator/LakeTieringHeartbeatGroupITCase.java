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
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.gateway.AdminGateway;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatRequest;
import org.apache.fluss.rpc.messages.LakeTieringHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbLakeTieringTableInfo;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newCreateTableRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;

/** ITCase for tiering group routing in {@link CoordinatorService#lakeTieringHeartbeat}. */
class LakeTieringHeartbeatGroupITCase {

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setClusterConf(Configuration.fromMap(getDataLakeFormat()))
                    .build();

    private static CoordinatorGateway coordinatorGateway;

    private final TestTableNames tableNames = new TestTableNames();

    private static Map<String, String> getDataLakeFormat() {
        Map<String, String> datalakeFormat = new HashMap<>();
        datalakeFormat.put(ConfigOptions.DATALAKE_FORMAT.key(), DataLakeFormat.PAIMON.toString());
        return datalakeFormat;
    }

    @BeforeAll
    static void beforeAll() {
        coordinatorGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
    }

    @Test
    void testHeartbeatRoutesTablesByTieringGroup() throws Exception {
        TablePath realtimePath = tableNames.tablePath("fluss", "realtime_table");
        createLakeTable(realtimePath, "realtime");
        // only the service subscribed to the realtime group receives the table
        assertTablePath(waitRequestTable("realtime"), realtimePath);

        // a legacy heartbeat without groups only requests default-group tables
        assertThat(requestTable()).isNull();

        TablePath batchPath = tableNames.tablePath("fluss", "batch_table");
        createLakeTable(batchPath, "batch");
        assertTablePath(waitRequestTable("batch"), batchPath);
        assertThat(requestTable("batch")).isNull();

        // a service can subscribe to multiple groups
        TablePath anotherBatchPath = tableNames.tablePath("fluss", "another_batch_table");
        createLakeTable(anotherBatchPath, "batch");
        assertTablePath(waitRequestTable("realtime", "batch"), anotherBatchPath);

        TablePath defaultPath = tableNames.tablePath("fluss", "default_table");
        createLakeTable(defaultPath, null);
        assertTablePath(waitRequestTable(), defaultPath);

        assertThat(requestTable("realtime", "batch")).isNull();
        assertThat(requestTable()).isNull();
    }

    private void createLakeTable(TablePath tablePath, String tieringGroup) throws Exception {
        AdminGateway adminGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        TableDescriptor.Builder descriptorBuilder =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("f1", DataTypes.INT()).build())
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(100));
        if (tieringGroup != null) {
            descriptorBuilder.property(ConfigOptions.TABLE_DATALAKE_TIERING_GROUP, tieringGroup);
        }
        adminGateway
                .createTable(newCreateTableRequest(tablePath, descriptorBuilder.build(), false))
                .get();
    }

    private PbLakeTieringTableInfo waitRequestTable(String... tieringGroups) {
        return waitValue(
                () -> Optional.ofNullable(requestTable(tieringGroups)),
                Duration.ofMinutes(1),
                "Fail to wait to get table info to be tiered.");
    }

    private PbLakeTieringTableInfo requestTable(String... tieringGroups) throws Exception {
        LakeTieringHeartbeatRequest heartbeatRequest = new LakeTieringHeartbeatRequest();
        heartbeatRequest.setRequestTable(true);
        heartbeatRequest.addAllTieringGroups(Arrays.asList(tieringGroups));
        LakeTieringHeartbeatResponse response =
                coordinatorGateway.lakeTieringHeartbeat(heartbeatRequest).get();
        return response.hasTieringTable() ? response.getTieringTable() : null;
    }

    private void assertTablePath(PbLakeTieringTableInfo tableInfo, TablePath expectedPath) {
        assertThat(tableInfo).isNotNull();
        PbTablePath tablePath = tableInfo.getTablePath();
        assertThat(tablePath.getDatabaseName()).isEqualTo(expectedPath.getDatabaseName());
        assertThat(tablePath.getTableName()).isEqualTo(expectedPath.getTableName());
    }
}
