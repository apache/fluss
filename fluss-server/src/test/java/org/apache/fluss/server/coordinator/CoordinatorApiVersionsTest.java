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

import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.coordinator.event.DeadTabletServerEvent;
import org.apache.fluss.server.coordinator.event.NewTabletServerEvent;
import org.apache.fluss.server.coordinator.event.TabletServerApiVersionsEvent;
import org.apache.fluss.server.coordinator.statemachine.BucketState;
import org.apache.fluss.server.index.IndexTableDescriptorFactory;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IndexTableUtils;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.createServers;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests API-version query recovery and admission through coordinator events. */
class CoordinatorApiVersionsTest extends CoordinatorEventProcessorTestBase {
    private final Map<Integer, Integer> attempts = new HashMap<>();
    private final Map<Integer, List<NotifyLeaderAndIsrRequest>> notifications = new HashMap<>();
    private boolean deferVersionResponses;

    @Override
    protected TestCoordinatorChannelManager createCoordinatorChannelManager() {
        return new TestCoordinatorChannelManager() {
            @Override
            public void sendApiVersionsRequest(
                    int serverId, BiConsumer<ApiVersionsResponse, ? super Throwable> callback) {
                if (deferVersionResponses) {
                    return;
                }
                int attempt = attempts.merge(serverId, 1, Integer::sum);
                if (attempt == 1) {
                    callback.accept(null, new IllegalStateException("temporary query failure"));
                } else {
                    callback.accept(indexVersions(0, 1), null);
                }
            }

            @Override
            public void sendBucketLeaderAndIsrRequest(
                    int serverId,
                    NotifyLeaderAndIsrRequest request,
                    BiConsumer<NotifyLeaderAndIsrResponse, ? super Throwable> callback) {
                notifications.computeIfAbsent(serverId, ignored -> new ArrayList<>()).add(request);
                super.sendBucketLeaderAndIsrRequest(serverId, request, callback);
            }
        };
    }

    @Test
    void testFailedQueriesRecoverAndMissingOrIncompatibleApisBlockCreation() {
        CoordinatorContext context = eventProcessor.getCoordinatorContext();
        retry(
                Duration.ofSeconds(10),
                () ->
                        assertThatCode(context::checkIndexTableCreationSupported)
                                .doesNotThrowAnyException());
        assertThat(attempts).hasSize(3);
        assertThat(attempts.values()).containsOnly(2);

        ServerInfo registration = context.getLiveTabletServers().get(0);
        for (ApiVersionsResponse incompatible :
                new ApiVersionsResponse[] {
                    roleVersions(1), indexVersions(1, 1), indexVersions(0, 0)
                }) {
            postVersions(registration, incompatible);
            retry(
                    Duration.ofSeconds(10),
                    () ->
                            assertThatThrownBy(context::checkIndexTableCreationSupported)
                                    .hasMessageContaining("[0]"));
            // Restore support through the same event path before the next response.
            postVersions(registration, indexVersions(0, 1));
            retry(
                    Duration.ofSeconds(10),
                    () ->
                            assertThatCode(context::checkIndexTableCreationSupported)
                                    .doesNotThrowAnyException());
        }
    }

    @Test
    void testIndexedRolesReplayOnlyAfterCurrentRegistrationConfirmsSupport() throws Exception {
        initCoordinatorChannel();
        eventProcessor.shutdown();
        deferVersionResponses = true;
        notifications.clear();

        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("id");
        TableBucket ordinary =
                createBucket(
                        TablePath.of(defaultDatabase, "ordinary"),
                        descriptor(schema.build(), 1),
                        true);
        TablePath indexedPath = TablePath.of(defaultDatabase, "indexed");
        TableDescriptor indexedDescriptor =
                descriptor(
                        schema.index(
                                        "by_value",
                                        IndexType.SECONDARY,
                                        Collections.singletonList("value"),
                                        IndexVisibility.SYNC,
                                        1)
                                .build(),
                        2);
        TableBucket indexed = createBucket(indexedPath, indexedDescriptor, true);
        TableBucket blocked = new TableBucket(indexed.getTableId(), 1);
        TableBucket index =
                createBucket(
                        IndexTableUtils.indexTablePath(indexedPath, "by_value"),
                        IndexTableDescriptorFactory.derive(
                                indexedDescriptor,
                                indexed.getTableId(),
                                indexedDescriptor.getSchema().getIndexes().get(0)),
                        false);

        eventProcessor = buildCoordinatorEventProcessor();
        eventProcessor.startup();
        List<NotifyLeaderAndIsrRequest> startup = notifiedRequests(0);
        assertThat(startup)
                .isNotEmpty()
                .allSatisfy(request -> assertThat(request.hasContainsIndexedReplicas()).isFalse());
        assertThat(notifiedLeaders(0, ordinary)).containsExactly(0);
        assertThat(notifiedLeaders(0, indexed)).isEmpty();
        assertThat(notifiedLeaders(0, index)).isEmpty();

        ServerInfo incumbent = fromCtx(ctx -> ctx.getLiveTabletServers().get(0));
        ServerInfo peer = fromCtx(ctx -> ctx.getLiveTabletServers().get(1));
        postVersions(peer, indexVersions(0, 1));
        verifyIsr(index, 1, Collections.singletonList(1));
        assertThat(notifiedLeaders(1, indexed)).containsExactly(0);
        postVersions(incumbent, null);
        verifyIsr(indexed, 0, Arrays.asList(0, 1));
        assertThat(notifiedLeaders(0, indexed)).isEmpty();

        postVersions(incumbent, indexVersions(0, 0));
        verifyIsr(indexed, 1, Arrays.asList(0, 1));
        assertThat(notifiedLeaders(0, indexed)).isEmpty();
        assertThat(notifiedLeaders(1, indexed)).containsExactly(0, 1);
        verifyIsr(blocked, 0, Collections.singletonList(0));
        retryVerifyContext(
                ctx -> {
                    assertThat(ctx.getBucketState(blocked)).isEqualTo(BucketState.OfflineBucket);
                    assertThat(ctx.isLeaderActive(blocked)).isFalse();
                    assertThat(ctx.isLeaderActive(ordinary)).isTrue();
                });

        ServerInfo upgraded = createServers(Collections.singletonList(0)).get(0);
        eventProcessor.getCoordinatorEventManager().put(new DeadTabletServerEvent(0));
        eventProcessor.getCoordinatorEventManager().put(new NewTabletServerEvent(upgraded));
        postVersions(incumbent, indexVersions(0, 1));
        assertThat(notifiedLeaders(0, indexed)).isEmpty();
        assertThat(notifiedLeaders(0, index)).isEmpty();

        postVersions(upgraded, indexVersions(0, 1));
        List<NotifyLeaderAndIsrRequest> replay =
                notifiedRequests(0).stream()
                        .filter(request -> request.getNotifyBucketsLeaderReqsCount() == 2)
                        .collect(Collectors.toList());
        assertThat(replay)
                .singleElement()
                .satisfies(
                        request -> {
                            assertThat(request.isContainsIndexedReplicas()).isTrue();
                            assertThat(request.getNotifyBucketsLeaderReqsList())
                                    .extracting(role -> role.getTableBucket().getTableId())
                                    .containsExactlyInAnyOrder(
                                            indexed.getTableId(), index.getTableId());
                            assertThat(request.getNotifyBucketsLeaderReqsList())
                                    .allSatisfy(role -> assertThat(role.getLeader()).isEqualTo(1));
                        });
        assertThat(notifiedLeaders(0, blocked)).containsExactly(0);
        retryVerifyContext(ctx -> assertThat(ctx.isLeaderActive(blocked)).isTrue());
    }

    private static TableDescriptor descriptor(Schema schema, int buckets) {
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(buckets, "id")
                .build()
                .withReplicationFactor(2);
    }

    private TableBucket createBucket(
            TablePath path, TableDescriptor descriptor, boolean registerLeader) throws Exception {
        int bucketCount = descriptor.getTableDistribution().get().getBucketCount().get();
        TableAssignment.Builder assignment = TableAssignment.builder();
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            assignment.add(bucket, BucketAssignment.of(0, 1));
        }
        long tableId =
                metadataManager.createTable(
                        path, remoteDataDir, descriptor, assignment.build(), false);
        if (registerLeader) {
            for (int bucket = 0; bucket < bucketCount; bucket++) {
                List<Integer> isr =
                        bucket == 0 ? Arrays.asList(0, 1) : Collections.singletonList(0);
                zookeeperClient.registerLeaderAndIsr(
                        new TableBucket(tableId, bucket),
                        new LeaderAndIsr(
                                0,
                                0,
                                isr,
                                Collections.emptyList(),
                                zkEpoch.getCoordinatorEpoch(),
                                0),
                        zkEpoch.getCoordinatorEpochZkVersion());
            }
        }
        return new TableBucket(tableId, 0);
    }

    private List<NotifyLeaderAndIsrRequest> notifiedRequests(int server) throws Exception {
        return fromCtx(
                ctx ->
                        new ArrayList<>(
                                notifications.getOrDefault(server, Collections.emptyList())));
    }

    private List<Integer> notifiedLeaders(int server, TableBucket bucket) throws Exception {
        return notifiedRequests(server).stream()
                .flatMap(request -> request.getNotifyBucketsLeaderReqsList().stream())
                .filter(
                        role ->
                                role.getTableBucket().getTableId() == bucket.getTableId()
                                        && role.getTableBucket().getBucketId()
                                                == bucket.getBucket())
                .map(role -> role.getLeader())
                .collect(Collectors.toList());
    }

    private void postVersions(ServerInfo registration, ApiVersionsResponse response) {
        eventProcessor
                .getCoordinatorEventManager()
                .put(new TabletServerApiVersionsEvent(registration, response));
    }

    private static ApiVersionsResponse roleVersions(int maxVersion) {
        ApiVersionsResponse response = new ApiVersionsResponse();
        response.addApiVersion()
                .setApiKey(ApiKeys.NOTIFY_LEADER_AND_ISR.id)
                .setMinVersion(0)
                .setMaxVersion(maxVersion);
        return response;
    }

    private static ApiVersionsResponse indexVersions(int putVersion, int roleVersion) {
        ApiVersionsResponse response = roleVersions(roleVersion);
        response.addApiVersion()
                .setApiKey(ApiKeys.PUT_INDEX.id)
                .setMinVersion(putVersion)
                .setMaxVersion(putVersion);
        return response;
    }
}
