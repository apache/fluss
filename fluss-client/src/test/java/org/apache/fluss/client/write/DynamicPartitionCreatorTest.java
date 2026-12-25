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

package org.apache.fluss.client.write;

import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.utils.TestingRpcClient;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.CreatePartitionRequest;
import org.apache.fluss.rpc.messages.CreatePartitionResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.COORDINATOR;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getPartitionSpec;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toTablePath;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the partition creation result used by {@link WriterClient}. */
class DynamicPartitionCreatorTest {
    private static final TablePath TABLE_PATH = TablePath.of("db", "partition_creator");
    private static final PhysicalTablePath PARTITION_PATH = PhysicalTablePath.of(TABLE_PATH, "p");
    private static final PartitionSpec PARTITION_SPEC =
            new PartitionSpec(Collections.singletonMap("pt", "p"));
    private static final TableInfo TABLE_INFO =
            TableInfo.of(
                    TABLE_PATH,
                    1,
                    1,
                    TableDescriptor.builder()
                            .schema(
                                    Schema.newBuilder()
                                            .column("id", DataTypes.INT())
                                            .column("pt", DataTypes.STRING())
                                            .build())
                            .distributedBy(1)
                            .partitionedBy("pt")
                            .build(),
                    "/tmp/fluss-partition-creator",
                    0,
                    0,
                    1);

    private final List<CreatePartitionRequest> createRequests = new ArrayList<>();
    private final CompletableFuture<ApiMessage> createResponse = new CompletableFuture<>();
    private final TestingRpcClient rpcClient =
            new TestingRpcClient(
                    (node, apiKey) -> {
                        assertThat(apiKey).isEqualTo(ApiKeys.GET_METADATA);
                        return FutureUtils.completedExceptionally(
                                new PartitionNotExistException("missing"));
                    }) {
                @Override
                public CompletableFuture<ApiMessage> sendRequest(
                        ServerNode node, ApiKeys apiKey, ApiMessage request) {
                    if (apiKey == ApiKeys.CREATE_PARTITION) {
                        createRequests.add((CreatePartitionRequest) request);
                        return createResponse;
                    }
                    return super.sendRequest(node, apiKey, request);
                }
            };

    @Test
    void testDisabledCreationAfterFailedMetadataRefresh() {
        MetadataUpdater updater =
                new TestingMetadataUpdater(Collections.singletonMap(TABLE_PATH, TABLE_INFO)) {
                    @Override
                    public boolean checkAndUpdatePartitionMetadata(PhysicalTablePath path) {
                        return false;
                    }
                };
        try (FlussAdmin admin = new FlussAdmin(rpcClient, updater)) {
            DynamicPartitionCreator creator =
                    new DynamicPartitionCreator(updater, admin, false, ignored -> {});
            assertThat(creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO)).isFalse();
            assertThat(createRequests).isEmpty();
        }
    }

    @Test
    void testCachedPartitionNeedsNoCreation() {
        MetadataUpdater updater = updater(Collections.singletonMap(PARTITION_PATH, 2L));
        try (FlussAdmin admin = new FlussAdmin(rpcClient, updater)) {
            for (boolean enabled : new boolean[] {false, true}) {
                DynamicPartitionCreator creator =
                        new DynamicPartitionCreator(updater, admin, enabled, ignored -> {});
                assertThat(creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO))
                        .isFalse();
            }
            assertThat(createRequests).isEmpty();
        }
    }

    @Test
    void testMissingPartitionWithCreationDisabledFails() {
        MetadataUpdater updater = updater(Collections.emptyMap());
        try (FlussAdmin admin = new FlussAdmin(rpcClient, updater)) {
            DynamicPartitionCreator creator =
                    new DynamicPartitionCreator(updater, admin, false, ignored -> {});
            assertThatThrownBy(
                            () -> creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO))
                    .isInstanceOf(PartitionNotExistException.class);
            assertThat(createRequests).isEmpty();
        }
    }

    @Test
    void testCompletedCreationStillReportsCreation() {
        createResponse.complete(new CreatePartitionResponse());
        MetadataUpdater updater = updater(Collections.emptyMap());
        try (FlussAdmin admin = new FlussAdmin(rpcClient, updater)) {
            DynamicPartitionCreator creator =
                    new DynamicPartitionCreator(updater, admin, true, ignored -> {});
            assertThat(creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO)).isTrue();
            assertSingleCreateRequest();
        }
    }

    @Test
    void testPendingCreationIsObservedWithoutDuplicateCreate() {
        MetadataUpdater updater = updater(Collections.emptyMap());
        try (FlussAdmin admin = new FlussAdmin(rpcClient, updater)) {
            DynamicPartitionCreator creator =
                    new DynamicPartitionCreator(updater, admin, true, ignored -> {});
            assertThat(creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO)).isTrue();
            assertThat(creator.checkAndCreatePartitionAsync(PARTITION_PATH, TABLE_INFO)).isTrue();
            assertSingleCreateRequest();
            createResponse.complete(new CreatePartitionResponse());
        }
    }

    private void assertSingleCreateRequest() {
        assertThat(createRequests)
                .singleElement()
                .satisfies(
                        request -> {
                            assertThat(toTablePath(request.getTablePath())).isEqualTo(TABLE_PATH);
                            assertThat(getPartitionSpec(request.getPartitionSpec()))
                                    .isEqualTo(PARTITION_SPEC);
                            assertThat(request.isIgnoreIfNotExists()).isTrue();
                        });
    }

    private MetadataUpdater updater(Map<PhysicalTablePath, Long> partitions) {
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(NODE1.id(), NODE1),
                        COORDINATOR,
                        Collections.emptyMap(),
                        Collections.singletonMap(TABLE_PATH, TABLE_INFO.getTableId()),
                        partitions,
                        Collections.emptyMap(),
                        Collections.emptyMap());
        return new MetadataUpdater(rpcClient, new Configuration(), cluster);
    }
}
