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

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TabletServerNotAvailableException;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.testutils.common.AllCallbackWrapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

/** Test for {@link CoordinatorChannelManager} . */
class CoordinatorChannelManagerTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder().setNumOfTabletServers(2).build();

    @Test
    void testCoordinatorChannelManager() throws Exception {
        Configuration configuration = new Configuration();
        CoordinatorChannelManager coordinatorChannelManager =
                new CoordinatorChannelManager(
                        RpcClient.create(configuration, TestingClientMetricGroup.newInstance()),
                        () -> 0,
                        configuration,
                        TestingMetricGroups.COORDINATOR_METRICS);
        List<ServerNode> tabletServersNode = FLUSS_CLUSTER_EXTENSION.getTabletServerNodes();

        // test start up using server 0
        ServerNode server0 = tabletServersNode.get(0);
        coordinatorChannelManager.startup(Collections.singletonList(server0));
        // try to send message, should send
        checkSendRequest(coordinatorChannelManager, server0.id(), true);
        checkEnqueueRequest(coordinatorChannelManager, server0.id(), true);

        // test remove tablet server
        coordinatorChannelManager.removeTabletServer(server0.id());
        // now, shouldn't send as we already remove the tablet server
        checkSendRequest(coordinatorChannelManager, server0.id(), false);
        checkEnqueueRequest(coordinatorChannelManager, server0.id(), false);

        // test add tablet server
        // before add, shouldn't send
        ServerNode server1 = tabletServersNode.get(1);
        checkSendRequest(coordinatorChannelManager, server1.id(), false);

        coordinatorChannelManager.addTabletServer(server1);

        // after add the tablet server, should send
        // try to send message
        checkSendRequest(coordinatorChannelManager, server1.id(), true);
        checkEnqueueRequest(coordinatorChannelManager, server1.id(), true);

        coordinatorChannelManager.close();
    }

    @Test
    void testFrozenCheckWithoutChannelCompletesExceptionally() throws Exception {
        try (RpcClient client =
                RpcClient.create(new Configuration(), TestingClientMetricGroup.newInstance())) {
            CoordinatorChannelManager manager =
                    new CoordinatorChannelManager(
                            client,
                            () -> 0,
                            new Configuration(),
                            TestingMetricGroups.COORDINATOR_METRICS);
            NotifyLeaderAndIsrRequest request =
                    new NotifyLeaderAndIsrRequest().setCoordinatorEpoch(0);
            request.addNotifyBucketsLeaderReq().setFrozen(true);
            CompletableFuture<NotifyLeaderAndIsrResponse> result = new CompletableFuture<>();
            manager.sendBucketLeaderAndIsrRequest(
                    999,
                    request,
                    true,
                    (response, failure) -> {
                        if (failure != null) {
                            result.completeExceptionally(failure);
                        } else {
                            result.complete(response);
                        }
                    });
            assertThat(result.isDone()).isTrue();
            assertThatThrownBy(result::join)
                    .hasCauseInstanceOf(TabletServerNotAvailableException.class);
            manager.close();
        }
    }

    private void checkEnqueueRequest(
            CoordinatorChannelManager coordinatorChannelManager,
            int targetServerId,
            boolean expectCanEnqueue) {
        AtomicInteger sendFlag = new AtomicInteger(0);
        boolean enqueued =
                coordinatorChannelManager.enqueueRequest(
                        targetServerId,
                        ApiKeys.API_VERSIONS,
                        0,
                        ignored -> {
                            sendFlag.set(1);
                            return CompletableFuture.completedFuture(new ApiVersionsResponse());
                        },
                        (response, throwable) -> sendFlag.set(2));

        assertThat(enqueued).isEqualTo(expectCanEnqueue);
        int expectedFlag = expectCanEnqueue ? 2 : 0;
        retry(Duration.ofMinutes(1), () -> assertThat(sendFlag.get()).isEqualTo(expectedFlag));
    }

    private void checkSendRequest(
            CoordinatorChannelManager coordinatorChannelManager,
            int targetServerId,
            boolean expectCanSend) {
        // 0 represents not send, 1 represents prepare to send, 2 represents success(received the
        // success response)
        AtomicInteger sendFlag = new AtomicInteger(0);
        // we use update metadata request to test for simplicity
        UpdateMetadataRequest updateMetadataRequest =
                makeUpdateMetadataRequest(
                        null,
                        null,
                        Collections.emptySet(),
                        Collections.emptyList(),
                        Collections.emptyList());
        coordinatorChannelManager.sendRequest(
                targetServerId,
                updateMetadataRequest,
                // when
                (gateway, request) -> {
                    // sending... set to 1
                    sendFlag.set(1);
                    return gateway.updateMetadata(request);
                },
                (response, throwable) -> {
                    // receive response, set to 2
                    sendFlag.set(2);
                });

        // if expect can send, flag is 2;
        // otherwise, flag is 0
        int expectedFlag = expectCanSend ? 2 : 0;
        retry(Duration.ofMinutes(1), () -> assertThat(sendFlag.get()).isEqualTo(expectedFlag));
    }
}
