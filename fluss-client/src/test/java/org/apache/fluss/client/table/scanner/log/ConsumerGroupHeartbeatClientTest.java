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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingScannerMetricGroup;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.AssignmentChangeEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.BackgroundEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.BucketsLostEvent;
import org.apache.fluss.client.table.scanner.log.ConsumerGroupHeartbeatClient.ErrorEvent;
import org.apache.fluss.client.table.scanner.log.internals.ConsumerGroupClient;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DisconnectException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerResponse;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;
import org.apache.fluss.rpc.messages.PbServerNode;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;

/** Drives heartbeat deadlines and RPC completions independently of the scanner thread. */
class ConsumerGroupHeartbeatClientTest {
    private static final TablePath TABLE = TablePath.of("db", "events");
    private final ManualClock clock = new ManualClock();
    private final Configuration conf =
            new Configuration()
                    .set(ConfigOptions.CLIENT_CONSUMER_GROUP_ID, "group")
                    .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, false)
                    .set(ConfigOptions.CLIENT_ID, "reader")
                    .set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofSeconds(5));
    private final TestingScannerMetricGroup metrics = TestingScannerMetricGroup.newInstance();
    private final Gateway gateway = new Gateway();
    private final Gateway newOwner = new Gateway();
    private final BlockingQueue<Boolean> signals = new LinkedBlockingQueue<>();
    private ConsumerGroupClient group;
    private ConsumerGroupHeartbeatClient client;

    @AfterEach
    void close() {
        if (client != null) {
            client.close();
        }
        if (group != null) {
            group.close();
        }
        metrics.close();
    }

    @Test
    void testIncrementalHeartbeatsAndImmediateAcknowledgement() throws Exception {
        start(7L);
        Call join = gateway.next();
        ConsumerGroupHeartbeatRequest request = join.request;
        assertThat(request.getGroupId()).isEqualTo("group");
        assertThat(UUID.fromString(request.getMemberId()).version()).isEqualTo(4);
        assertThat(request.getMemberEpoch()).isZero();
        assertThat(request.getClientId()).isEqualTo("reader");
        assertThat(request.getBoundTableId()).isEqualTo(7L);
        assertThat(request.getRebalanceTimeoutMs()).isEqualTo(300000);
        assertThat(request.hasInstanceId()).isFalse();
        assertThat(request.isHasSubscribedTables()).isTrue();
        assertThat(request.getSubscribedTableAt(0).getTableName()).isEqualTo("events");
        assertThat(request.isHasOwnedBuckets()).isTrue();
        ConsumerGroupHeartbeatResponse response = success(3);
        PbAssignedTableBuckets table = response.setAssignment().addTable().setTableId(7L);
        table.setTablePath().setDatabaseName("db").setTableName("events");
        table.addPartition().setPartitionId(11L).addBucketId(2);
        join.result.complete(response);
        AssignmentChangeEvent initial = (AssignmentChangeEvent) event();
        assertThat(initial.targetBuckets).containsExactly(new TableBucket(7L, 11L, 2));
        assertThat(initial.tablePathsByTableId).containsEntry(7L, TABLE);
        assertThat(initial.memberEpoch).isEqualTo(3);
        client.reconciled(initial, initial.targetBuckets);
        Call ack = gateway.next();
        assertThat(ack.request.getMemberEpoch()).isEqualTo(3);
        assertThat(ack.request.isHasOwnedBuckets()).isTrue();
        assertThat(ack.request.getOwnedBucketAt(0).getPartitionAt(0).getBucketIds())
                .containsExactly(2);
        assertThat(ack.request.hasHasSubscribedTables()).isFalse();
        // An explicitly empty assignment must be acknowledged even when no buckets remain.
        ConsumerGroupHeartbeatResponse revoke = success(3);
        revoke.setAssignment();
        ack.result.complete(revoke);
        AssignmentChangeEvent empty = (AssignmentChangeEvent) event();
        assertThat(empty.targetBuckets).isEmpty();
        client.reconciled(empty, Collections.emptySet());
        Call released = gateway.next();
        assertThat(released.request.isHasOwnedBuckets()).isTrue();
        assertThat(released.request.getOwnedBucketsCount()).isZero();
        released.result.complete(success(4));
        // A subscription update serves as a barrier for the acknowledgement response.
        client.consume(Collections.singleton(TablePath.of("db", "other")));
        Call updated = gateway.next();
        assertThat(updated.request.getMemberEpoch()).isEqualTo(4);
        assertThat(updated.request.getSubscribedTableAt(0).getTableName()).isEqualTo("other");
        assertThat(updated.request.hasRebalanceTimeoutMs()).isFalse();
        updated.result.complete(success(5));
        client.close();
        assertThat(gateway.next().request.getMemberEpoch()).isEqualTo(-1);
        assertThat(gateway.discoveries).hasValue(1);
    }

    @Test
    void testSubscriptionChangedWhileRetryingAmbiguousJoin() throws Exception {
        start(null);
        Call join = gateway.next();
        TablePath replacement = TablePath.of("db", "replacement");
        client.consume(Collections.singleton(replacement));
        join.result.completeExceptionally(new NetworkException("join response lost"));
        Call retry = nextScheduledHeartbeat(gateway, replacement);
        // The owner treats a second epoch-zero heartbeat as a retry of the original join.
        assertThat(retry.request.getSubscribedTableAt(0).getTableName()).isEqualTo("events");
        assertThat(retry.request.getMemberId()).isEqualTo(join.request.getMemberId());
        retry.result.complete(assigned(3));
        Call update = gateway.next();
        assertThat(update.request.getMemberEpoch()).isEqualTo(3);
        assertThat(update.request.getSubscribedTableAt(0).getTableName()).isEqualTo("replacement");
        update.result.complete(success(4));
    }

    @Test
    void testSteadyStateOmitsAllOptionalFields() throws Exception {
        start(null);
        Call join = gateway.next();
        assertThat(join.request.hasBoundTableId()).isFalse();
        join.result.complete(assigned(1));
        event();
        Call steady = nextScheduledHeartbeat();
        assertThat(steady.request.getMemberEpoch()).isEqualTo(1);
        assertThat(steady.request.getMemberId()).isEqualTo(join.request.getMemberId());
        assertThat(steady.request.hasHasSubscribedTables()).isFalse();
        assertThat(steady.request.getSubscribedTablesCount()).isZero();
        assertThat(steady.request.hasHasOwnedBuckets()).isFalse();
        assertThat(steady.request.getOwnedBucketsCount()).isZero();
        assertThat(steady.request.hasClientId()).isFalse();
        assertThat(steady.request.hasInstanceId()).isFalse();
        assertThat(steady.request.hasRebalanceTimeoutMs()).isFalse();
        steady.result.complete(success(2));
    }

    private static Stream<Throwable> heartbeatFailures() {
        return Stream.of(
                new TimeoutException("RPC timed out"),
                new org.apache.fluss.exception.TimeoutException("Request timed out"),
                new DisconnectException("disconnected"),
                new NetworkException("response lost"),
                Errors.NOT_CONSUMER_GROUP_OWNER.exception(),
                Errors.CONSUMER_GROUP_OWNER_LOADING.exception(),
                Errors.CONSUMER_GROUP_OWNER_NOT_AVAILABLE.exception());
    }

    @ParameterizedTest
    @MethodSource("heartbeatFailures")
    void testFullHeartbeatRecoversLostGrantAtSameEpoch(Throwable failure) throws Exception {
        start(7L);
        Call join = gateway.next();
        join.result.complete(assigned(3, 1));
        AssignmentChangeEvent initial = (AssignmentChangeEvent) event();
        client.reconciled(initial, initial.targetBuckets);
        gateway.next().result.complete(success(3));

        // The owner granted bucket 2, but its response to this incremental heartbeat was lost.
        Call steady = nextScheduledHeartbeat();
        assertThat(steady.request.hasHasOwnedBuckets()).isFalse();
        assertThat(steady.request.hasHasSubscribedTables()).isFalse();
        steady.result.completeExceptionally(failure);
        Call retry = nextScheduledHeartbeat();
        assertThat(gateway.discoveries).hasValue(2);
        assertThat(retry.request.getMemberId()).isEqualTo(join.request.getMemberId());
        assertThat(retry.request.getMemberEpoch()).isEqualTo(3);
        assertThat(retry.request.isHasSubscribedTables()).isTrue();
        assertThat(retry.request.getSubscribedTablesCount()).isOne();
        assertThat(retry.request.getSubscribedTableAt(0).getTableName()).isEqualTo("events");
        assertThat(retry.request.getBoundTableId()).isEqualTo(7L);
        assertThat(retry.request.isHasOwnedBuckets()).isTrue();
        assertThat(retry.request.getOwnedBucketsCount()).isOne();
        PbAssignedTableBuckets owned = retry.request.getOwnedBucketAt(0);
        assertThat(owned.getTableId()).isEqualTo(7L);
        assertThat(owned.getTablePath().getTableName()).isEqualTo("events");
        assertThat(owned.getBucketIds()).containsExactly(1);

        retry.result.complete(assigned(3, 1, 2));
        AssignmentChangeEvent recovered = (AssignmentChangeEvent) event();
        assertThat(recovered.memberEpoch).isEqualTo(initial.memberEpoch);
        assertThat(recovered.targetBuckets)
                .containsExactlyInAnyOrder(new TableBucket(7L, 1), new TableBucket(7L, 2));
        client.reconciled(recovered, recovered.targetBuckets);
        Call ack = gateway.next();
        assertThat(ack.request.hasHasSubscribedTables()).isFalse();
        assertThat(ack.request.getOwnedBucketAt(0).getBucketIds()).containsExactlyInAnyOrder(1, 2);
        ack.result.complete(success(3));
        Call incremental = nextScheduledHeartbeat();
        assertThat(incremental.request.hasHasOwnedBuckets()).isFalse();
        assertThat(incremental.request.hasHasSubscribedTables()).isFalse();
        incremental.result.complete(success(3));
    }

    @Test
    void testFullHeartbeatToNewOwnerDoesNotClaimUnreconciledBuckets() throws Exception {
        start(null);
        gateway.next().result.complete(assigned(3, 1));
        assertThat(event()).isInstanceOf(AssignmentChangeEvent.class);
        Call steady = nextScheduledHeartbeat();
        TablePath replacement = TablePath.of("db", "replacement");
        client.consume(Collections.singleton(replacement));
        gateway.owner = CompletableFuture.completedFuture(owner(NODE2));
        steady.result.complete(
                new ConsumerGroupHeartbeatResponse()
                        .setErrorCode(Errors.NOT_CONSUMER_GROUP_OWNER.code()));
        Call retry = nextScheduledHeartbeat(newOwner, replacement);
        assertThat(retry.request.getMemberId()).isEqualTo(steady.request.getMemberId());
        assertThat(retry.request.getMemberEpoch()).isEqualTo(3);
        assertThat(retry.request.isHasSubscribedTables()).isTrue();
        assertThat(retry.request.getSubscribedTableAt(0).getTableName()).isEqualTo("replacement");
        assertThat(retry.request.hasBoundTableId()).isFalse();
        assertThat(retry.request.isHasOwnedBuckets()).isTrue();
        assertThat(retry.request.getOwnedBucketsCount()).isZero();
        retry.result.complete(assigned(3));
    }

    @ParameterizedTest
    @EnumSource(
            value = Errors.class,
            names = {
                "NOT_CONSUMER_GROUP_OWNER",
                "CONSUMER_GROUP_OWNER_LOADING",
                "CONSUMER_GROUP_OWNER_NOT_AVAILABLE",
                "NETWORK_EXCEPTION"
            })
    void testRediscoversOwnerWithoutChangingJoinId(Errors error) throws Exception {
        start(null);
        Call first = gateway.next();
        if (error == Errors.NETWORK_EXCEPTION) {
            first.result.completeExceptionally(new NetworkException("disconnected"));
        } else {
            first.result.complete(new ConsumerGroupHeartbeatResponse().setErrorCode(error.code()));
        }
        Call retry = nextScheduledHeartbeat();
        assertThat(gateway.discoveries).hasValue(2);
        assertThat(retry.request.getMemberId()).isEqualTo(first.request.getMemberId());
        assertThat(retry.request.getMemberEpoch()).isZero();
        assertThat(retry.request.isHasSubscribedTables()).isTrue();
        retry.result.complete(assigned(1));
        assertThat(event()).isInstanceOf(AssignmentChangeEvent.class);
    }

    @Test
    void testMaxPollExpiryLeavesAndWaitsForApplicationBeforeRejoining() throws Exception {
        conf.set(ConfigOptions.CLIENT_CONSUMER_MAX_POLL_INTERVAL, Duration.ofSeconds(5));
        start(null);
        Call join = gateway.next();
        assertThat(join.request.getRebalanceTimeoutMs()).isEqualTo(5000);
        join.result.complete(assigned(1));
        AssignmentChangeEvent assignment = (AssignmentChangeEvent) event();
        clock.advanceTime(Duration.ofSeconds(4));
        client.recordPoll();
        clock.advanceTime(Duration.ofSeconds(2));
        client.reconciled(assignment, assignment.targetBuckets);
        Call ack = gateway.next();
        assertThat(ack.request.getMemberEpoch()).isOne();
        clock.advanceTime(Duration.ofSeconds(3));
        ack.result.complete(success(1));
        assertThat(gateway.next().request.getMemberEpoch()).isEqualTo(-1);
        BucketsLostEvent lost = (BucketsLostEvent) event();
        assertThat(lost.reason).isInstanceOf(TimeoutException.class);
        assertThat(lost.recoverable).isTrue();
        client.recordPoll();
        client.consume(Collections.singleton(TABLE));
        Call rejoin = gateway.next();
        assertThat(rejoin.request.getMemberEpoch()).isZero();
        assertThat(rejoin.request.isHasSubscribedTables()).isTrue();
        rejoin.result.complete(assigned(2));
        assertThat(event()).isInstanceOf(AssignmentChangeEvent.class);
    }

    @ParameterizedTest
    @EnumSource(
            value = Errors.class,
            names = {"GROUP_MAX_SIZE_REACHED", "AUTHORIZATION_EXCEPTION"})
    void testFatalErrorsReachApplication(Errors error) throws Exception {
        start(null);
        gateway.next()
                .result
                .complete(new ConsumerGroupHeartbeatResponse().setErrorCode(error.code()));
        ErrorEvent failure = (ErrorEvent) event();
        assertThat(failure.error).isInstanceOf(error.exception().getClass());
    }

    @Test
    void testLeaveDuringDiscoveryCannotDispatchLateJoin() throws Exception {
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofMillis(100));
        gateway.owner = new CompletableFuture<>();
        start(null);
        gateway.discovering.get(5, TimeUnit.SECONDS);
        client.close();
        gateway.owner.complete(owner(NODE1));
        assertThat(gateway.requests)
                .allSatisfy(call -> assertThat(call.request.getMemberEpoch()).isEqualTo(-1));
    }

    private void start(Long boundTableId) {
        Map<Integer, TestTabletServerGateway> gateways = new HashMap<>();
        gateways.put(NODE1.id(), gateway);
        gateways.put(NODE2.id(), newOwner);
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Collections.singletonList(NODE1),
                        Collections.emptyMap(),
                        gateways,
                        conf);
        group = new ConsumerGroupClient(conf, updater, new LogScannerStatus());
        client =
                new ConsumerGroupHeartbeatClient(
                        conf, group, metrics, () -> signals.add(true), clock, boundTableId);
        client.consume(Collections.singleton(TABLE));
    }

    private Call nextScheduledHeartbeat() {
        return nextScheduledHeartbeat(gateway, TABLE);
    }

    private Call nextScheduledHeartbeat(Gateway destination, TablePath subscription) {
        // Wake the worker with the unchanged subscription. It may still be processing the last
        // response when the clock first advances.
        return waitValue(
                () -> {
                    clock.advanceTime(30, TimeUnit.SECONDS);
                    client.recordPoll();
                    client.consume(Collections.singleton(subscription));
                    return Optional.ofNullable(destination.requests.poll());
                },
                Duration.ofSeconds(5),
                "No scheduled heartbeat");
    }

    private BackgroundEvent event() throws Exception {
        assertThat(signals.poll(5, TimeUnit.SECONDS)).isTrue();
        return client.pollEvent();
    }

    private static ConsumerGroupHeartbeatResponse success(int epoch) {
        return new ConsumerGroupHeartbeatResponse()
                .setMemberEpoch(epoch)
                .setHeartbeatIntervalMs(30000);
    }

    private static ConsumerGroupHeartbeatResponse assigned(int epoch, int... buckets) {
        ConsumerGroupHeartbeatResponse response = success(epoch);
        response.setAssignment();
        if (buckets.length > 0) {
            PbAssignedTableBuckets table = response.getAssignment().addTable().setTableId(7L);
            table.setTablePath().setDatabaseName("db").setTableName("events");
            for (int bucket : buckets) {
                table.addBucketId(bucket);
            }
        }
        return response;
    }

    private static FindConsumerGroupOwnerResponse owner(ServerNode node) {
        return new FindConsumerGroupOwnerResponse()
                .setOwner(
                        new PbServerNode()
                                .setNodeId(node.id())
                                .setHost(node.host())
                                .setPort(node.port()));
    }

    private static final class Call {
        private final ConsumerGroupHeartbeatRequest request;
        private final CompletableFuture<ConsumerGroupHeartbeatResponse> result =
                new CompletableFuture<>();

        private Call(ConsumerGroupHeartbeatRequest request) {
            this.request = request;
        }
    }

    private static final class Gateway extends TestTabletServerGateway {
        private final BlockingQueue<Call> requests = new LinkedBlockingQueue<>();
        private final AtomicInteger discoveries = new AtomicInteger();
        private final CompletableFuture<Void> discovering = new CompletableFuture<>();
        private CompletableFuture<FindConsumerGroupOwnerResponse> owner =
                CompletableFuture.completedFuture(owner(NODE1));

        private Gateway() {
            super(false, Collections.emptySet());
        }

        private Call next() throws InterruptedException {
            Call call = requests.poll(5, TimeUnit.SECONDS);
            assertThat(call).isNotNull();
            return call;
        }

        @Override
        public CompletableFuture<FindConsumerGroupOwnerResponse> findConsumerGroupOwner(
                FindConsumerGroupOwnerRequest request) {
            discoveries.incrementAndGet();
            discovering.complete(null);
            return owner;
        }

        @Override
        public CompletableFuture<ConsumerGroupHeartbeatResponse> consumerGroupHeartbeat(
                ConsumerGroupHeartbeatRequest request) {
            Call call = new Call(request);
            requests.add(call);
            if (request.getMemberEpoch() == -1) {
                call.result.complete(success(-1));
            }
            return call.result;
        }
    }
}
