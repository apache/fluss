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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.ConsumerGroupIdNotFoundException;
import org.apache.fluss.exception.ConsumerGroupOwnerLoadingException;
import org.apache.fluss.exception.GroupNotEmptyException;
import org.apache.fluss.exception.NotConsumerGroupOwnerException;
import org.apache.fluss.exception.StaleMemberEpochException;
import org.apache.fluss.exception.UnknownMemberIdException;
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.Meter;
import org.apache.fluss.metrics.Metric;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatRequest;
import org.apache.fluss.rpc.messages.ConsumerGroupHeartbeatResponse;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroup;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroupMember;
import org.apache.fluss.rpc.messages.PbListedGroup;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.delay.DelayedOperation;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA2_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA2_TABLE_PATH;
import static org.apache.fluss.record.TestData.PARTITION_TABLE_ID;
import static org.apache.fluss.record.TestData.PARTITION_TABLE_INFO;
import static org.apache.fluss.record.TestData.PARTITION_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.fromTablePath;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toTablePath;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deterministic tests of cooperative reconciliation, durability and ownership transitions. */
class ConsumerGroupCoordinatorTest {
    private static final GroupId GROUP = GroupId.of("managed");
    private static final GroupId SIMPLE = GroupId.of("simple");
    private static final TableBucket OFFSETS = new TableBucket(100, 0);
    private static final TableBucket SOURCE = new TableBucket(DATA1_TABLE_ID, 0);
    private static final String C1 = "00000000-0000-4000-8000-000000000001";
    private static final String C2 = "00000000-0000-4000-8000-000000000002";
    private static final String C3 = "00000000-0000-4000-8000-000000000003";

    private final ManualClock clock = new ManualClock();
    private final ManuallyTriggeredScheduledExecutorService executor =
            new ManuallyTriggeredScheduledExecutorService();
    private final TreeMap<Long, List<DelayedOperation>> deadlines = new TreeMap<>();
    private final TestingStore store = new TestingStore();
    private final TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
    private final TabletServerMetricGroup metrics =
            new TabletServerMetricGroup(NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 1);
    private final Configuration conf =
            new Configuration()
                    .set(ConfigOptions.CONSUMER_GROUP_MAX_SIZE, 3)
                    .set(ConfigOptions.OFFSETS_RETENTION, Duration.ofSeconds(60));
    private ConsumerGroupCoordinator coordinator;

    @BeforeEach
    void setUp() {
        register(DATA1_TABLE_INFO);
        register(DATA2_TABLE_INFO);
        register(PARTITION_TABLE_INFO);
        coordinator =
                new ConsumerGroupCoordinator(
                        new ConsumerGroupConfig(conf),
                        store,
                        cache,
                        metrics.consumerGroups(),
                        clock,
                        executor,
                        task ->
                                deadlines
                                        .computeIfAbsent(
                                                clock.milliseconds() + task.getDelayMs(),
                                                ignored -> new ArrayList<>())
                                        .add(task),
                        deadlines::clear);
        cache.registerMetadataChangeListener(coordinator);
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
    }

    @AfterEach
    void tearDown() {
        coordinator.close();
        metrics.close();
    }

    @Test
    void testEpochsRevocationAndEmptyGroupSurviveReload() {
        ConsumerGroupHeartbeatResponse first = success(join(C1, DATA1_TABLE_PATH));
        assertThat(first.getMemberEpoch()).isEqualTo(1);
        assertThat(buckets(first)).hasSize(3);
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE));
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        assertThat(buckets(success(join(C1, DATA1_TABLE_PATH)))).isEqualTo(buckets(first));
        assertThat(store.writes).hasSize(1);

        ConsumerGroupHeartbeatResponse waiting = success(join(C2, DATA1_TABLE_PATH));
        assertThat(buckets(waiting)).isEmpty();
        withGroup(
                group -> {
                    assertThat(group.groupEpoch).isEqualTo(2);
                    assertThat(group.targetAssignmentEpoch).isEqualTo(2);
                    assertThat(group.state).isEqualTo(ConsumerGroupState.RECONCILING);
                });
        ConsumerGroupHeartbeatResponse contracted = success(request(C1, 1));
        assertThat(contracted.getMemberEpoch()).isEqualTo(1);
        assertThat(buckets(contracted)).hasSize(2);
        withGroup(group -> assertThat(group.currentBucketOwner.values()).containsOnly(C1));
        assertThat(buckets(success(request(C1, 1)))).isEqualTo(buckets(contracted));
        assertThat(success(ack(C1, 1, contracted)).getMemberEpoch()).isEqualTo(2);
        withGroup(group -> assertThat(group.currentBucketOwner).hasSize(2));
        ConsumerGroupHeartbeatResponse claimed = success(request(C2, waiting.getMemberEpoch()));
        assertThat(buckets(claimed)).hasSize(1).doesNotContainAnyElementsOf(buckets(contracted));
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE));
        assertThat(success(request(C2, -1)).getMemberEpoch()).isEqualTo(-1);
        assertThat(buckets(success(request(C1, 2)))).hasSize(3);
        assertThat(success(request(C1, -1)).getMemberEpoch()).isEqualTo(-1);
        withGroup(
                group -> {
                    assertThat(group.groupEpoch).isEqualTo(4);
                    assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY);
                    assertThat(group.currentBucketOwner).isEmpty();
                });
        reload();
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY));
        assertThat(success(join(C1, DATA1_TABLE_PATH)).getMemberEpoch()).isEqualTo(5);
    }

    @Test
    void testCommitEpochMustFallWithinContinuousBucketOwnership() {
        Set<TableBucket> original = buckets(success(join(C1, DATA1_TABLE_PATH)));
        success(join(C2, DATA1_TABLE_PATH));
        ConsumerGroupHeartbeatResponse revoked = success(request(C1, 1));
        withGroup(
                group ->
                        assertThat(group.members.get(C1).state)
                                .isEqualTo(ConsumerGroupMember.State.UNREVOKED_BUCKETS));
        Set<TableBucket> retained = buckets(revoked);
        original.removeAll(retained);
        assertThat(original).hasSize(1);
        TableBucket moving = original.iterator().next();
        TableBucket kept = retained.iterator().next();
        commitSuccessfully(commit(C1, 1), moving, 10);
        assertFailure(submitCommit(commit(C2, 2), moving, 20), StaleMemberEpochException.class);
        assertFailure(submitCommit(commit(C1, 2)), StaleMemberEpochException.class);

        assertThat(success(ack(C1, 1, revoked)).getMemberEpoch()).isEqualTo(2);
        commitSuccessfully(commit(C1, 1), kept, 11);
        assertFailure(submitCommit(commit(C1, 1), moving, 12), StaleMemberEpochException.class);
        assertFailure(submitCommit(commit(C1, 0), kept, 12), StaleMemberEpochException.class);
        ConsumerOffsetAndMetadata invalid = new ConsumerOffsetAndMetadata(13L, "");
        assertFailure(
                coordinator.commitOffsets(
                        GROUP, commit(C1, 2), ImmutableMap.of(kept, invalid, moving, invalid)),
                StaleMemberEpochException.class);
        assertThat(store.offsets).containsEntry(kept, new ConsumerOffsetAndMetadata(11L, ""));
        success(request(C2, 2));
        commitSuccessfully(commit(C2, 2), moving, 20);
        success(request(C2, -1));
        assertThat(success(request(C1, 2)).getMemberEpoch()).isEqualTo(3);
        reload();
        commitSuccessfully(commit(C1, 1), kept, 14);
        assertFailure(submitCommit(commit(C1, 1), moving, 15), StaleMemberEpochException.class);
        assertThat(store.offsets).containsEntry(moving, new ConsumerOffsetAndMetadata(20L, ""));
        commitSuccessfully(commit(C1, 3), moving, 30);
        success(request(C1, -1));
        assertFailure(submitCommit(commit(C1, 2)), UnknownMemberIdException.class);
    }

    @Test
    void testUnmanagedCommitsAndDeletionRequireAnInactiveGroup() {
        CommitConsumerOffsetsRequest legacy =
                new CommitConsumerOffsetsRequest().setGroupId(GROUP.getGroupId());
        assertFailure(submitCommit(commit(C1, 1)), UnknownMemberIdException.class);
        commitSuccessfully(legacy);
        assertThat(describeGroup(GROUP).isIsSimpleConsumerGroup()).isTrue();
        success(join(C1, DATA1_TABLE_PATH));
        assertFailure(submitCommit(commit(C1, 1).clearMemberId()), UnknownMemberIdException.class);
        assertFailure(submitCommit(legacy), GroupNotEmptyException.class);
        assertFailure(submitCommit(commit(C1, -1)), GroupNotEmptyException.class);
        assertFailure(coordinator.deleteGroup(GROUP), GroupNotEmptyException.class);
        success(request(C1, -1));
        commitSuccessfully(commit(C1, -1));
        commitSuccessfully(legacy);
        assertThat(store.managedCommits).containsExactly(false, false, false);
        assertThat(describeGroup(GROUP).isIsSimpleConsumerGroup()).isFalse();
        assertThat(describeGroup(GROUP).getGroupEpoch()).isEqualTo(2);
    }

    @Test
    void testManagedCommitRenewsOnlyAtHalfRetentionWithoutExtendingSession() {
        addPartition(42, 2);
        success(join(C1, DATA1_TABLE_PATH, PARTITION_TABLE_PATH));
        ConsumerGroupMetadataRecord initial = store.last();
        advance(29999);
        commitSuccessfully(commit(C1, 1));
        assertThat(store.writes).containsExactly(initial);
        advance(1);
        commitSuccessfully(commit(C1, 1));
        commitSuccessfully(commit(C1, 1));
        assertThat(store.writes).hasSize(2);
        assertThat(store.last().getGroupStateTimestamp()).isEqualTo(30000L);
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(store.lastRow()).getMembers())
                .isEqualTo(initial.getMembers());
        assertThat(store.last().getGroupEpoch()).isEqualTo(initial.getGroupEpoch());
        advance(15000);
        assertFailure(submitCommit(commit(C1, 1)), UnknownMemberIdException.class);
    }

    @Test
    void testOnlyIdleActiveOffsetsAreRenewedAtHalfRetention() {
        addPartition(42, 1);
        TableBucket idle = new TableBucket(PARTITION_TABLE_ID, 42L, 0);
        success(join(C1, DATA1_TABLE_PATH, PARTITION_TABLE_PATH));
        commitSuccessfully(commit(C1, 1), idle, 42);
        advance(29999);
        commitSuccessfully(commit(C1, 1));
        success(request(C1, 1));
        assertThat(store.lookups).isEmpty();
        advance(1);
        success(request(C1, 1));
        assertThat(store.lookups)
                .containsExactlyInAnyOrder(
                        idle,
                        new TableBucket(DATA1_TABLE_ID, 1),
                        new TableBucket(DATA1_TABLE_ID, 2));
        assertThat(store.renewed).containsExactly(idle);
        assertThat(store.offsets.get(idle)).isEqualTo(new ConsumerOffsetAndMetadata(42L, ""));
        store.lookups.clear();
        advance(30000);
        commitSuccessfully(commit(C1, 1));
        assertThat(store.lookups).contains(idle).doesNotContain(SOURCE);
        assertThat(store.renewed).containsExactly(idle, idle);
    }

    @Test
    void testRenewalExcludesDroppedAndUnsubscribedBucketsEvenBeforeRelease() {
        addPartition(42, 1);
        addPartition(43, 1);
        TableBucket live = new TableBucket(PARTITION_TABLE_ID, 43L, 0);
        success(join(C1, DATA1_TABLE_PATH, DATA2_TABLE_PATH, PARTITION_TABLE_PATH));
        commitSuccessfully(commit(C1, 1), live, 43);
        updateMetadata(
                Collections.singletonList(
                        new TableMetadata(DATA1_TABLE_INFO, Collections.emptyList(), true)),
                Collections.singletonList(
                        new PartitionMetadata(
                                PARTITION_TABLE_ID,
                                PartitionMetadata.DELETED_PARTITION_NAME,
                                42L,
                                Collections.emptyList(),
                                null)));
        ConsumerGroupHeartbeatRequest update = request(C1, 1).setHasSubscribedTables(true);
        update.addSubscribedTable().copyFrom(fromTablePath(PARTITION_TABLE_PATH));
        success(update);
        withGroup(
                group ->
                        assertThat(group.members.get(C1).bucketsPendingRevocation)
                                .contains(SOURCE));
        advance(30000);
        success(request(C1, 1));
        assertThat(store.lookups).containsExactly(live);
        success(request(C1, -1));
        advance(30000);
        commitSuccessfully(commit(C1, -1));
        assertThat(store.lookups).containsExactly(live);
    }

    @Test
    void testMembershipUpdatesDoNotPostponeIdleOffsetRenewal() {
        success(join(C1, DATA1_TABLE_PATH));
        commitSuccessfully(commit(C1, 1));
        advance(20000);
        success(request(C1, 1).setClientId("changed"));
        advance(20000);
        success(request(C1, 1).setClientId("changed-again"));
        assertThat(store.renewed).containsExactly(SOURCE);
    }

    @Test
    void testMetadataRenewalChecksBucketsSkippedByEarlierIdleSweep() {
        success(join(C1, DATA1_TABLE_PATH));
        advance(10000);
        commitSuccessfully(commit(C1, 1));
        advance(10000);
        success(request(C1, 1).setClientId("updated"));
        advance(10000);
        success(request(C1, 1));
        assertThat(store.lookups).doesNotContain(SOURCE);
        advance(20000);
        success(request(C1, 1));
        assertThat(store.renewed).containsExactly(SOURCE);
    }

    @Test
    void testFailedRenewalIsRetriedWithoutRollingBackACommit() {
        success(join(C1, DATA1_TABLE_PATH));
        commitSuccessfully(commit(C1, 1));
        advance(30000);
        store.renewal = new CompletableFuture<>();
        store.renewal.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        success(request(C1, 1));
        assertThat(store.renewed).isEmpty();
        store.renewal = CompletableFuture.completedFuture(null);
        TableBucket recent = new TableBucket(DATA1_TABLE_ID, 1);
        commitSuccessfully(commit(C1, 1), recent, 21);
        assertThat(store.renewed).containsExactly(SOURCE);
        assertThat(store.offsets.get(recent)).isEqualTo(new ConsumerOffsetAndMetadata(21L, ""));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNewerCommitOrDeletionWaitsForInFlightIdleRewrite(boolean delete) {
        success(join(C1, DATA1_TABLE_PATH));
        commitSuccessfully(commit(C1, 1));
        advance(30000);
        store.renewal = new CompletableFuture<>();
        CompletableFuture<ConsumerGroupHeartbeatResponse> heartbeat = send(request(C1, 1));
        drainEventsAndIo();
        assertThat(store.lookups).contains(SOURCE);
        CompletableFuture<Map<TableBucket, Errors>> newer =
                delete
                        ? coordinator.deleteOffsets(GROUP, Collections.singletonList(SOURCE))
                        : submitCommit(commit(C1, 1), SOURCE, 99);
        drainEventsAndIo();
        assertThat(newer).isNotDone();
        store.renewal.complete(null);
        drainEventsAndIo();
        assertThat(heartbeat).isCompleted();
        assertThat(newer).isCompletedWithValue(Collections.singletonMap(SOURCE, Errors.NONE));
        if (delete) {
            assertThat(store.offsets).doesNotContainKey(SOURCE);
        } else {
            assertThat(store.offsets.get(SOURCE)).isEqualTo(new ConsumerOffsetAndMetadata(99L, ""));
        }
    }

    @Test
    void testFailedOffsetBatchDoesNotSuppressNextRenewal() {
        success(join(C1, DATA1_TABLE_PATH));
        advance(30000);
        store.commitError = Errors.STORAGE_BACKPRESSURE_EXCEPTION;
        CompletableFuture<Map<TableBucket, Errors>> rejected = submitCommit(commit(C1, 1));
        drainEventsAndIo();
        assertThat(rejected.join()).containsEntry(SOURCE, Errors.STORAGE_BACKPRESSURE_EXCEPTION);
        assertThat(store.writes).hasSize(1);
        store.commitError = Errors.NONE;
        commitSuccessfully(commit(C1, 1));
        assertThat(store.writes).hasSize(2);
        assertThat(store.last().getGroupStateTimestamp()).isEqualTo(30000L);
    }

    @Test
    void testUnmanagedCommitWaitsForDurableLeave() {
        success(join(C1, DATA1_TABLE_PATH));
        CompletableFuture<Void> leave = new CompletableFuture<>();
        store.nextWrite = leave;
        send(request(C1, -1));
        drainEventsAndIo();
        CompletableFuture<Map<TableBucket, Errors>> reset = submitCommit(commit(C1, -1));
        drainEventsAndIo();
        assertThat(reset).isNotDone();
        leave.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        drainEventsAndIo();
        assertThatThrownBy(reset::join)
                .hasRootCauseInstanceOf(ConsumerGroupOwnerLoadingException.class);
        assertThat(store.managedCommits).isEmpty();
        commitSuccessfully(commit(C1, -1));
        assertThat(store.last().getMembers()).isEmpty();
    }

    @Test
    void testDeleteWaitsForLeaveAndDiscardsTheEmptyEpoch() {
        success(join(C1, DATA1_TABLE_PATH, PARTITION_TABLE_PATH));
        CompletableFuture<Void> leave = new CompletableFuture<>();
        store.nextWrite = leave;
        send(request(C1, -1));
        drainEventsAndIo();
        CompletableFuture<Void> deletion = coordinator.deleteGroup(GROUP);
        drainEventsAndIo();
        addPartition(42, 1);
        drainEventsAndIo();
        assertThat(deletion).isNotDone();
        assertThat(store.writes).hasSize(2);
        assertError(join(C2, DATA1_TABLE_PATH), Errors.CONSUMER_GROUP_OWNER_LOADING);

        leave.complete(null);
        drainEventsAndIo();
        assertThat(deletion).isCompleted();
        withGroup(group -> assertThat(group).isNull());
        advance(60000);
        assertFailure(coordinator.describeGroup(GROUP), ConsumerGroupIdNotFoundException.class);
        assertThat(success(join(C2, DATA1_TABLE_PATH)).getMemberEpoch()).isEqualTo(1);
    }

    @Test
    void testFailedDeletionRestoresRetryForFailedLeave() {
        success(join(C1, DATA1_TABLE_PATH));
        store.nextWrite = new CompletableFuture<>();
        store.nextWrite.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        assertError(request(C1, -1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        store.deletion = new CompletableFuture<>();
        CompletableFuture<Void> deletion = coordinator.deleteGroup(GROUP);
        advance(1000);
        assertThat(store.writes).hasSize(2);
        store.deletion.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        drainEventsAndIo();
        assertThat(deletion).isCompletedExceptionally();
        advance(1000);
        assertThat(store.writes).hasSize(3);
        assertThat(describeGroup(GROUP).getGroupEpoch()).isEqualTo(2);
        assertThat(success(join(C2, DATA1_TABLE_PATH)).getMemberEpoch()).isEqualTo(3);
    }

    @Test
    void testSimpleGroupDeletePrecedesFirstManagedSnapshot() {
        commitSuccessfully(commit(C1, -1));
        store.deletion = new CompletableFuture<>();
        CompletableFuture<Void> deletion = coordinator.deleteGroup(GROUP);
        CompletableFuture<ConsumerGroupHeartbeatResponse> joining =
                send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        assertThat(joining).isNotDone();
        assertThat(store.writes).isEmpty();
        store.deletion.complete(null);
        drainEventsAndIo();
        assertThat(deletion).isCompleted();
        assertThat(joining).isCompleted();
        reload();
        assertThat(describeGroup(GROUP).getGroupEpoch()).isEqualTo(1);
    }

    @Test
    void testCommitCannotOutliveAFailedMembershipSnapshot() {
        CompletableFuture<Void> write = new CompletableFuture<>();
        store.nextWrite = write;
        send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        CompletableFuture<Map<TableBucket, Errors>> queued = submitCommit(commit(C1, 1));
        drainEventsAndIo();
        write.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        drainEventsAndIo();
        assertThatThrownBy(queued::join)
                .hasRootCauseInstanceOf(ConsumerGroupOwnerLoadingException.class);
        assertThat(store.managedCommits).isEmpty();
        advance(1000);
        commitSuccessfully(commit(C1, 1));
    }

    @Test
    void testCommitFreezesCoalescedSnapshotBeforeLeave() {
        CompletableFuture<Void> joining = new CompletableFuture<>();
        store.nextWrite = joining;
        send(join(C1, DATA1_TABLE_PATH));
        send(request(C1, 1).setClientId("at-commit"));
        CompletableFuture<Map<TableBucket, Errors>> commit = submitCommit(commit(C1, 1));
        CompletableFuture<ConsumerGroupHeartbeatResponse> leaving = send(request(C1, -1));
        drainEventsAndIo();
        assertThat(store.writes).hasSize(1);

        CompletableFuture<Void> snapshot = new CompletableFuture<>();
        store.nextWrite = snapshot;
        joining.complete(null);
        drainEventsAndIo();
        assertThat(store.last().getMembers())
                .singleElement()
                .satisfies(member -> assertThat(member.getClientId()).isEqualTo("at-commit"));
        assertThat(store.managedCommits).isEmpty();
        assertThat(commit).isNotDone();
        assertThat(leaving).isNotDone();

        snapshot.complete(null);
        drainEventsAndIo();
        assertThat(commit).isCompletedWithValue(Collections.singletonMap(SOURCE, Errors.NONE));
        assertThat(leaving).isCompleted();
        assertThat(store.last().getMembers()).isEmpty();
    }

    @Test
    void testLeadershipLossFencesUnacknowledgedOffsetAppends() {
        success(join(C1, DATA1_TABLE_PATH));
        store.commitAck = new CompletableFuture<>();
        CompletableFuture<Map<TableBucket, Errors>> first = submitCommit(commit(C1, 1));
        CompletableFuture<Map<TableBucket, Errors>> second =
                submitCommit(commit(C1, 1), SOURCE, 20);
        drainEventsAndIo();
        assertThat(store.managedCommits).containsExactly(true, true);
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();

        loseLeadership();
        assertFailure(first, NotConsumerGroupOwnerException.class);
        assertFailure(second, NotConsumerGroupOwnerException.class);
        store.commitAck.complete(null);
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
        commitSuccessfully(commit(C1, 1));
    }

    @Test
    void testOwnershipChecksFenceQueuedCommitsAndLoadingGroups() {
        CompletableFuture<Void> write = new CompletableFuture<>();
        store.nextWrite = write;
        send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        CompletableFuture<Map<TableBucket, Errors>> queued = submitCommit(commit(C1, 1));
        drainEventsAndIo();
        coordinator.onStopReplica(OFFSETS);
        store.epoch = -1;
        write.complete(null);
        drainEventsAndIo();
        assertThat(queued).isCompletedExceptionally();
        assertThatThrownBy(queued::join)
                .hasRootCauseInstanceOf(NotConsumerGroupOwnerException.class);
        assertThatThrownBy(() -> describeGroup(GROUP))
                .isInstanceOf(NotConsumerGroupOwnerException.class);
        store.epoch = 2;
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        assertFailure(submitCommit(commit(C1, 1)), ConsumerGroupOwnerLoadingException.class);
        assertFailure(submitCommit(commit(C1, -1)), ConsumerGroupOwnerLoadingException.class);
        assertFailure(coordinator.deleteGroup(GROUP), ConsumerGroupOwnerLoadingException.class);
        assertFailure(coordinator.describeGroup(GROUP), ConsumerGroupOwnerLoadingException.class);
        assertFailure(
                coordinator.listGroups(
                        Collections::emptyList, new int[] {ConsumerGroupState.STABLE.getCode()}),
                ConsumerGroupOwnerLoadingException.class);
        assertThat(store.managedCommits).isEmpty();
        drainEventsAndIo();
        commitSuccessfully(commit(C1, 1));
    }

    @Test
    void testDescribeSimpleAndRecoveredManagedGroups() {
        PbDescribedConsumerGroup simple = describeGroup(SIMPLE);
        assertThat(simple.getGroupState()).isEqualTo(ConsumerGroupState.EMPTY.getCode());
        assertThat(simple.getGroupEpoch()).isEqualTo(-1);
        assertThat(simple.getTargetAssignmentEpoch()).isEqualTo(-1);
        assertThat(simple.isIsSimpleConsumerGroup()).isTrue();
        assertThat(simple.hasAssignorName()).isFalse();
        assertThat(simple.getMembersList()).isEmpty();

        ConsumerGroupHeartbeatResponse joined =
                success(join(C1, DATA1_TABLE_PATH).setClientId("client").setInstanceId("instance"));
        reload();
        PbDescribedConsumerGroup stable = describeGroup(GROUP);
        assertThat(stable.getGroupState()).isEqualTo(ConsumerGroupState.STABLE.getCode());
        assertThat(stable.getGroupEpoch()).isEqualTo(1);
        assertThat(stable.getTargetAssignmentEpoch()).isEqualTo(1);
        assertThat(stable.getAssignorName()).isEqualTo("uniform");
        assertThat(stable.isIsSimpleConsumerGroup()).isFalse();
        assertThat(stable.getMembersList()).hasSize(1);
        PbDescribedConsumerGroupMember member = stable.getMemberAt(0);
        assertThat(member.getMemberId()).isEqualTo(C1);
        assertThat(member.getInstanceId()).isEqualTo("instance");
        assertThat(member.getClientId()).isEqualTo("client");
        assertThat(member.getClientHost()).isEqualTo("local");
        assertThat(member.getMemberEpoch()).isEqualTo(1);
        assertThat(member.getMemberState()).isEqualTo(ConsumerGroupMember.State.STABLE.code);
        assertThat(toTablePath(member.getSubscribedTableAt(0))).isEqualTo(DATA1_TABLE_PATH);
        assertThat(ConsumerGroupBuckets.decode(member.getCurrentAssignment().getTablesList()))
                .isEqualTo(buckets(joined));
        assertThat(ConsumerGroupBuckets.decode(member.getTargetAssignment().getTablesList()))
                .isEqualTo(buckets(joined));
    }

    @Test
    void testListStateFiltersAndDescribeDuringReconciliationAndAfterLeave() {
        success(join(C1, DATA1_TABLE_PATH));
        assertThat(listGroups())
                .extracting(PbListedGroup::getGroupId)
                .containsExactlyInAnyOrder(GROUP.getGroupId(), SIMPLE.getGroupId());
        assertThat(
                        coordinator
                                .listGroups(
                                        () -> {
                                            throw new AssertionError(
                                                    "STABLE does not require a KV scan");
                                        },
                                        new int[] {ConsumerGroupState.STABLE.getCode()})
                                .join())
                .singleElement()
                .satisfies(
                        group -> {
                            assertThat(group.getGroupId()).isEqualTo(GROUP.getGroupId());
                            assertThat(group.isIsSimpleConsumerGroup()).isFalse();
                            assertThat(group.getGroupState())
                                    .isEqualTo(ConsumerGroupState.STABLE.getCode());
                        });
        assertThat(listGroups(ConsumerGroupState.EMPTY.getCode()))
                .singleElement()
                .satisfies(group -> assertThat(group.isIsSimpleConsumerGroup()).isTrue());

        success(join(C2, DATA1_TABLE_PATH));
        PbDescribedConsumerGroup reconciling = describeGroup(GROUP);
        assertThat(reconciling.getGroupState()).isEqualTo(ConsumerGroupState.RECONCILING.getCode());
        assertThat(reconciling.getMembersList())
                .hasSize(2)
                .filteredOn(m -> C2.equals(m.getMemberId()))
                .singleElement()
                .satisfies(
                        waiting -> {
                            assertThat(waiting.getCurrentAssignment().getTablesList()).isEmpty();
                            assertThat(
                                            ConsumerGroupBuckets.decode(
                                                    waiting.getTargetAssignment().getTablesList()))
                                    .hasSize(1);
                        });
        assertThat(listGroups(ConsumerGroupState.STABLE.getCode())).isEmpty();
        assertThat(listGroups(ConsumerGroupState.RECONCILING.getCode()))
                .extracting(PbListedGroup::getGroupId)
                .containsExactly(GROUP.getGroupId());
        assertThat(
                        listGroups(
                                ConsumerGroupState.RECONCILING.getCode(),
                                ConsumerGroupState.EMPTY.getCode()))
                .hasSize(2);
        success(request(C1, -1));
        success(request(C2, -1));
        PbDescribedConsumerGroup empty = describeGroup(GROUP);
        assertThat(empty.getGroupState()).isEqualTo(ConsumerGroupState.EMPTY.getCode());
        assertThat(empty.getGroupEpoch()).isEqualTo(4);
        assertThat(empty.getMembersList()).isEmpty();
        assertThat(empty.isIsSimpleConsumerGroup()).isFalse();
        assertThat(listGroups(ConsumerGroupState.EMPTY.getCode()))
                .extracting(PbListedGroup::isIsSimpleConsumerGroup)
                .containsExactlyInAnyOrder(true, false);
    }

    @Test
    void testAssigningStateDuringComputation() {
        ConsumerGroup group = new ConsumerGroup(GROUP, metrics.consumerGroups());
        group.activate();
        assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY);
        group.add(new ConsumerGroupMember(C1));
        ServerBucketAssignor observing =
                new ServerBucketAssignor() {
                    @Override
                    public String name() {
                        return "uniform";
                    }

                    @Override
                    public Map<String, Set<TableBucket>> assign(
                            GroupSpec spec, ClusterTopologySnapshot topology) {
                        assertThat(group.state).isEqualTo(ConsumerGroupState.ASSIGNING);
                        assertThat(group.groupEpoch).isGreaterThan(group.targetAssignmentEpoch);
                        return new UniformServerBucketAssignor().assign(spec, topology);
                    }
                };
        group.rebalance(observing, cache.getSnapshot(), clock);
        assertThat(group.state).isEqualTo(ConsumerGroupState.RECONCILING);
        group.reconcile(group.members.get(C1), null);
        assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE);
        group.unload();
        assertThat(group.state).isEqualTo(ConsumerGroupState.DEAD);
    }

    @Test
    void testNoGlobalBarrierAndRevocationDeadlineDoesNotReset() {
        success(join(C1, DATA1_TABLE_PATH).setRebalanceTimeoutMs(1));
        success(join(C2, DATA1_TABLE_PATH));
        success(request(C1, 1));
        withGroup(
                group -> {
                    assertThat(group.members.get(C1).bucketsPendingRevocation).hasSize(1);
                    assertThat(group.members.get(C1).rebalanceTimeoutMs).isEqualTo(6000);
                });
        assertThat(success(join(C3, DATA2_TABLE_PATH)).getMemberEpoch()).isEqualTo(3);
        withGroup(
                group ->
                        assertThat(group.members.get(C3).state)
                                .isEqualTo(ConsumerGroupMember.State.STABLE));

        // C3 can also change its own subscription while C1 still owes a revocation.
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "p", 42L, Collections.emptyList(), 1));
        success(
                request(C3, 3)
                        .setHasSubscribedTables(true)
                        .addAllSubscribedTables(
                                Arrays.asList(
                                        fromTablePath(DATA2_TABLE_PATH),
                                        fromTablePath(PARTITION_TABLE_PATH))));
        withGroup(
                group -> {
                    assertThat(group.members.get(C3).assignedBuckets)
                            .contains(new TableBucket(PARTITION_TABLE_ID, 42L, 0));
                });
        advance(5999);
        success(request(C1, 1));
        withGroup(group -> assertThat(group.members).containsKey(C1));
        advance(1);
        withGroup(
                group -> {
                    assertThat(group.members).doesNotContainKey(C1);
                    assertThat(group.currentBucketOwner).doesNotContainValue(C1);
                    assertThat(group.groupEpoch).isEqualTo(5);
                });
        assertThat(buckets(success(request(C2, 0)))).hasSize(3);
        assertError(request(C1, 1), Errors.UNKNOWN_MEMBER_ID);
    }

    @Test
    void testRevocationIsAtomicAcrossReload() {
        Set<TableBucket> original = buckets(success(join(C1, DATA1_TABLE_PATH, DATA2_TABLE_PATH)));
        int waitingEpoch = success(join(C2, DATA1_TABLE_PATH, DATA2_TABLE_PATH)).getMemberEpoch();
        ConsumerGroupHeartbeatResponse revoke = success(request(C1, 1));
        assertThat(buckets(revoke)).hasSize(3);
        Set<TableBucket> pending = new HashSet<>(original);
        pending.removeAll(buckets(revoke));
        assertThat(pending).hasSize(3);
        Set<TableBucket> stillOwned = buckets(revoke);
        stillOwned.add(pending.iterator().next());
        ConsumerGroupHeartbeatRequest partial = request(C1, 1).setHasOwnedBuckets(true);
        withGroup(
                group ->
                        ConsumerGroupBuckets.encode(
                                stillOwned, group.paths, partial::addOwnedBucket));
        int writes = store.writes.size();
        ConsumerGroupHeartbeatResponse repeated = success(partial);
        assertThat(repeated.getMemberEpoch()).isEqualTo(1);
        assertThat(buckets(repeated)).isEqualTo(buckets(revoke));
        withGroup(
                group -> assertThat(group.currentBucketOwner.values()).hasSize(6).containsOnly(C1));
        assertThat(store.writes).hasSize(writes);
        reload();
        withGroup(
                group -> {
                    ConsumerGroupMember owner = group.members.get(C1);
                    assertThat(owner.bucketsPendingRevocation).isEqualTo(pending);
                    assertThat(owner.assignmentEpochs().keySet()).isEqualTo(original);
                    assertThat(owner.assignmentEpochs().values()).containsOnly(1);
                });
        assertThat(buckets(success(request(C2, waitingEpoch)))).isEmpty();
        assertThat(success(ack(C1, 1, revoke)).getMemberEpoch()).isEqualTo(2);
        withGroup(
                group -> {
                    ConsumerGroupMember owner = group.members.get(C1);
                    assertThat(owner.bucketsPendingRevocation).isEmpty();
                    assertThat(group.currentBucketOwner.keySet()).isEqualTo(buckets(revoke));
                    assertThat(owner.assignmentEpochs().keySet()).isEqualTo(buckets(revoke));
                    assertThat(owner.assignmentEpochs().values()).containsOnly(1);
                });
        assertThat(buckets(success(request(C2, waitingEpoch)))).isEqualTo(pending);
        withGroup(
                group -> {
                    assertThat(group.members.get(C2).assignmentEpochs().values()).containsOnly(2);
                    assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE);
                });
        advance(10000);
        withGroup(group -> assertThat(group.members).containsKeys(C1, C2));
    }

    @Test
    void testLostGrantIsReplayedWithoutAnEpochChange() {
        success(join(C1, DATA1_TABLE_PATH));
        ConsumerGroupHeartbeatResponse waiting = success(join(C2, DATA1_TABLE_PATH));
        assertThat(waiting.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(waiting)).isEmpty();
        assertThat(buckets(success(request(C2, 2)))).isEmpty();
        ConsumerGroupHeartbeatResponse revoke = success(request(C1, 1));
        success(ack(C1, 1, revoke));
        ConsumerGroupHeartbeatResponse lost = success(request(C2, 2));
        assertThat(lost.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(lost)).hasSize(1);
        int writes = store.writes.size();
        ConsumerGroupHeartbeatResponse replay = success(ack(C2, 2, waiting));
        assertThat(replay.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(replay)).isEqualTo(buckets(lost));
        assertThat(success(ack(C2, 2, replay)).hasAssignment()).isFalse();
        assertThat(store.writes).hasSize(writes);
    }

    @Test
    void testSessionRenewalAndRejectedHeartbeatsDoNotExtendSession() {
        success(join(C1, DATA1_TABLE_PATH));
        advance(40000);
        success(request(C1, 1));
        advance(44999);
        assertError(request(C1, 2), Errors.FENCED_MEMBER_EPOCH);
        withGroup(group -> assertThat(group.members).containsOnlyKeys(C1));
        advance(1);
        withGroup(
                group -> {
                    assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY);
                    assertThat(group.groupEpoch).isEqualTo(2);
                });
        assertThat(store.last().getMembers()).isEmpty();
        assertError(request(C1, 1), Errors.UNKNOWN_MEMBER_ID);
    }

    @Test
    void testValidationAndGroupSize() {
        assertError(request(C1, 1), Errors.UNKNOWN_MEMBER_ID);
        assertError(request(C1, -1), Errors.UNKNOWN_MEMBER_ID);
        assertError(request(C1, -2), Errors.FENCED_MEMBER_EPOCH);
        assertError(join("malformed", DATA1_TABLE_PATH), Errors.INVALID_REQUEST);
        assertError(
                join(C1, DATA1_TABLE_PATH, DATA2_TABLE_PATH).setBoundTableId(DATA1_TABLE_ID),
                Errors.INVALID_REQUEST);
        assertError(
                join(C1, DATA1_TABLE_PATH).setHasSubscribedTables(false), Errors.INVALID_REQUEST);
        assertThat(store.writes).isEmpty();
        success(join(C1, DATA1_TABLE_PATH).setRebalanceTimeoutMs(Integer.MAX_VALUE));
        withGroup(group -> assertThat(group.members.get(C1).rebalanceTimeoutMs).isEqualTo(1800000));
        success(join(C2, DATA1_TABLE_PATH));
        success(join(C3, DATA1_TABLE_PATH));
        assertError(
                join("00000000-0000-4000-8000-000000000004", DATA1_TABLE_PATH),
                Errors.GROUP_MAX_SIZE_REACHED);
        success(join(C3, DATA1_TABLE_PATH));
        withGroup(group -> assertThat(group.groupEpoch).isEqualTo(3));
        assertError(request(C1, 9), Errors.FENCED_MEMBER_EPOCH);
        withGroup(group -> assertThat(group.members).hasSize(3));
    }

    @Test
    void testPartialJoinCanAcknowledgeBeforeFirstConvergence() {
        addPartition(42, 1);
        success(join(C1, DATA1_TABLE_PATH));
        ConsumerGroupHeartbeatResponse partial =
                success(join(C2, DATA1_TABLE_PATH, PARTITION_TABLE_PATH));
        assertThat(buckets(partial)).containsExactly(new TableBucket(PARTITION_TABLE_ID, 42L, 0));
        assertThat(partial.getMemberEpoch()).isPositive();
        withGroup(
                group -> {
                    assertThat(group.members.get(C2).state)
                            .isEqualTo(ConsumerGroupMember.State.UNRELEASED_BUCKETS);
                });
        ConsumerGroupHeartbeatResponse revoked =
                success(
                        request(C2, partial.getMemberEpoch())
                                .setHasSubscribedTables(true)
                                .addAllSubscribedTables(
                                        Collections.singletonList(
                                                fromTablePath(DATA1_TABLE_PATH))));
        assertThat(buckets(revoked)).isEmpty();
        success(ack(C2, revoked.getMemberEpoch(), revoked));
        withGroup(
                group -> {
                    assertThat(group.members.get(C2).bucketsPendingRevocation).isEmpty();
                    assertThat(group.currentBucketOwner)
                            .doesNotContainKey(new TableBucket(PARTITION_TABLE_ID, 42L, 0));
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBoundTableIdAcrossRecreation(boolean duringRecovery) {
        success(join(C1, DATA1_TABLE_PATH).setBoundTableId(DATA1_TABLE_ID));
        success(join(C2, DATA1_TABLE_PATH));
        if (duringRecovery) {
            loseLeadership();
        } else {
            updateMetadata(
                    Collections.singletonList(
                            new TableMetadata(DATA1_TABLE_INFO, Collections.emptyList(), true)),
                    Collections.emptyList());
            drainEventsAndIo();
            assertThat(store.last().getGroupEpoch()).isEqualTo(3);
            withGroup(
                    group ->
                            assertThat(group.members.values())
                                    .allSatisfy(
                                            member -> assertThat(member.targetBuckets).isEmpty()));
        }
        long replacement = DATA1_TABLE_ID + 50;
        register(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        replacement,
                        1,
                        DATA1_TABLE_DESCRIPTOR,
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        1,
                        1));
        if (duringRecovery) {
            coordinator.onBecomeLeader(OFFSETS, store.epoch);
        }
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(duringRecovery ? 3 : 4);
        withGroup(
                group -> {
                    assertThat(group.currentBucketOwner.keySet())
                            .extracting(TableBucket::getTableId)
                            .containsOnly(DATA1_TABLE_ID);
                    assertThat(group.members.get(C1).targetBuckets).isEmpty();
                });
        assertError(request(C1, 1), Errors.INVALID_TABLE_EXCEPTION);
        assertError(request(C1, 1).setBoundTableId(replacement), Errors.INVALID_TABLE_EXCEPTION);
        assertThat(buckets(success(request(C2, 0))))
                .hasSize(3)
                .extracting(TableBucket::getTableId)
                .containsOnly(replacement);
        assertError(
                join(C3, DATA1_TABLE_PATH).setBoundTableId(DATA1_TABLE_ID),
                Errors.INVALID_TABLE_EXCEPTION);
    }

    @Test
    void testNonPartitionedBucketExpansionInOneHeartbeat() {
        Set<TableBucket> original = buckets(success(join(C1, DATA1_TABLE_PATH)));
        // Non-partitioned ALTER is rejected by the catalog, so publish the new layout directly.
        register(
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        DATA1_TABLE_ID,
                        DATA1_TABLE_INFO.getSchemaId(),
                        DATA1_TABLE_DESCRIPTOR.withBucketCount(5),
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        DATA1_TABLE_INFO.getCreatedTime(),
                        DATA1_TABLE_INFO.getModifiedTime() + 1,
                        DATA1_TABLE_INFO.getBucketCountEpoch() + 1));
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);
        assertThat(store.last().getTargetAssignmentEpoch()).isEqualTo(2);
        ConsumerGroupHeartbeatResponse expanded = success(request(C1, 1));
        assertThat(expanded.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(expanded))
                .hasSize(5)
                .containsAll(original)
                .contains(new TableBucket(DATA1_TABLE_ID, 3), new TableBucket(DATA1_TABLE_ID, 4));
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE));
        assertThat(success(request(C1, 2)).hasAssignment()).isFalse();
    }

    @Test
    void testLeaderAndIsrChangesDoNotRebalance() {
        List<Integer> replicas = Arrays.asList(0, 1);
        BucketMetadata original = new BucketMetadata(0, 0, 1, replicas, replicas, 1);
        cache.updateTableMetadata(
                new TableMetadata(DATA1_TABLE_INFO, Collections.singletonList(original)));
        success(join(C1, DATA1_TABLE_PATH));

        BucketMetadata changed =
                new BucketMetadata(0, 1, 2, replicas, Collections.singletonList(1), 2);
        cache.updateTableMetadata(
                new TableMetadata(DATA1_TABLE_INFO, Collections.singletonList(changed)));
        assertThat(cache.getSnapshot().getBucketMetadataForTable(DATA1_TABLE_ID))
                .containsEntry(0, changed);
        assertThat(describeGroup(GROUP).getGroupEpoch()).isEqualTo(1);
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        assertThat(store.writes).hasSize(1);
    }

    @Test
    void testPartitionedHeartbeatRoundTrip() {
        addPartition(42, 2);
        ConsumerGroupHeartbeatResponse response = success(join(C1, PARTITION_TABLE_PATH));
        assertThat(response.getMemberEpoch()).isEqualTo(1);
        assertThat(buckets(response))
                .containsExactlyInAnyOrder(
                        new TableBucket(PARTITION_TABLE_ID, 42L, 0),
                        new TableBucket(PARTITION_TABLE_ID, 42L, 1));
        reload();
        withGroup(
                group ->
                        assertThat(group.currentBucketOwner.keySet()).isEqualTo(buckets(response)));
        assertThat(success(ack(C1, 1, response)).hasAssignment()).isFalse();

        addPartition(43, 1);
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);
        assertThat(buckets(success(request(C1, 1))))
                .hasSize(3)
                .containsAll(buckets(response))
                .contains(new TableBucket(PARTITION_TABLE_ID, 43L, 0));
        success(request(C1, 2).setHasSubscribedTables(true));
        withGroup(group -> assertThat(group.members.get(C1).bucketsPendingRevocation).hasSize(3));
        addPartition(44, 1);
        assertThat(success(request(C1, 2).setHasOwnedBuckets(true)).getMemberEpoch()).isEqualTo(3);
        withGroup(group -> assertThat(group.currentBucketOwner).isEmpty());
    }

    @Test
    void testTopologyChangeReachesSubscribersOnDifferentShards() {
        GroupId other = GroupId.of("other");
        TableBucket otherOffsets = new TableBucket(OFFSETS.getTableId(), 1);
        store.otherOwners.put(other, otherOffsets);
        coordinator.onBecomeLeader(otherOffsets, store.epoch);
        drainEventsAndIo();

        success(join(C1, PARTITION_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> joined =
                coordinator.heartbeat(
                        other,
                        join(C2, PARTITION_TABLE_PATH).setGroupId(other.getGroupId()),
                        "local",
                        null);
        drainEventsAndIo();
        assertThat(joined).isCompleted();
        assertThat(joined.join().hasErrorCode()).isFalse();

        addPartition(42, 1);
        drainEventsAndIo();
        assertThat(store.writes)
                .filteredOn(record -> record.getGroupEpoch() == 2)
                .extracting(ConsumerGroupMetadataRecord::getGroupId)
                .containsExactlyInAnyOrder(GROUP, other);
    }

    @Test
    void testNewSubscriberStillReceivesPartitionsAfterOriginalSubscriberLeaves() {
        success(join(C1, PARTITION_TABLE_PATH));
        success(join(C2, DATA1_TABLE_PATH));
        success(
                request(C2, 2)
                        .setHasSubscribedTables(true)
                        .addAllSubscribedTables(
                                Arrays.asList(
                                        fromTablePath(DATA1_TABLE_PATH),
                                        fromTablePath(PARTITION_TABLE_PATH))));
        success(request(C1, -1));
        addPartition(42, 1);
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(5);
        assertThat(buckets(success(request(C2, 3))))
                .contains(SOURCE, new TableBucket(PARTITION_TABLE_ID, 42L, 0));
    }

    @Test
    void testTopologyChangeDuringLeadershipGap() {
        addPartition(42, 2);
        success(join(C1, PARTITION_TABLE_PATH));
        loseLeadership();
        addPartition(43, 1);
        CompletableFuture<Void> repair = new CompletableFuture<>();
        store.nextWrite = repair;
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);
        assertThat(store.last().getTargetAssignmentEpoch()).isEqualTo(2);
        assertError(request(C1, 1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        repair.complete(null);
        drainEventsAndIo();
        ConsumerGroupHeartbeatResponse response = success(request(C1, 1));
        assertThat(response.getMemberEpoch()).isEqualTo(2);
        assertThat(buckets(response))
                .hasSize(3)
                .contains(new TableBucket(PARTITION_TABLE_ID, 43L, 0));
        reload();
        withGroup(
                group -> {
                    assertThat(group.groupEpoch).isEqualTo(2);
                    assertThat(group.members.get(C1).assignmentEpochs())
                            .hasSize(3)
                            .containsEntry(new TableBucket(PARTITION_TABLE_ID, 42L, 0), 1)
                            .containsEntry(new TableBucket(PARTITION_TABLE_ID, 42L, 1), 1)
                            .containsEntry(new TableBucket(PARTITION_TABLE_ID, 43L, 0), 2);
                });
    }

    @Test
    void testTopologyChangeWaitsForRecoveryWrite() {
        success(join(C1, PARTITION_TABLE_PATH));
        loseLeadership();
        addPartition(42, 1);
        CompletableFuture<Void> repair = new CompletableFuture<>();
        store.nextWrite = repair;
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);

        addPartition(43, 1);
        withGroup(group -> assertThat(group.groupEpoch).isEqualTo(2));
        assertError(request(C1, 1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        repair.complete(null);
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(3);
        assertThat(buckets(success(request(C1, 1))))
                .containsExactlyInAnyOrder(
                        new TableBucket(PARTITION_TABLE_ID, 42L, 0),
                        new TableBucket(PARTITION_TABLE_ID, 43L, 0));
    }

    @Test
    void testRecoveryRetriesDroppedTableBeforeServingMembers() {
        Set<TableBucket> original = buckets(success(join(C1, DATA1_TABLE_PATH)));
        loseLeadership();
        updateMetadata(
                Collections.singletonList(
                        new TableMetadata(DATA1_TABLE_INFO, Collections.emptyList(), true)),
                Collections.emptyList());
        store.nextWrite = new CompletableFuture<>();
        store.nextWrite.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
        assertError(request(C1, 1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        advance(1000);
        assertThat(store.writes).hasSize(3);
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);
        assertThat(
                        store.last()
                                .getMembers()
                                .get(0)
                                .getAssignments()
                                .get(0)
                                .getBucketSets()
                                .get(0)
                                .getTargetIds())
                .isEmpty();
        ConsumerGroupHeartbeatResponse revoke = success(request(C1, 1));
        assertThat(buckets(revoke)).isEmpty();
        withGroup(group -> assertThat(group.currentBucketOwner.keySet()).isEqualTo(original));
        assertThat(success(ack(C1, 1, revoke)).getMemberEpoch()).isEqualTo(2);
        withGroup(group -> assertThat(group.currentBucketOwner).isEmpty());
    }

    @Test
    void testSteadyStateRecoveryWithOmittedTargetIds() {
        ConsumerGroupHeartbeatResponse joined =
                success(
                        join(C1, DATA1_TABLE_PATH)
                                .setBoundTableId(DATA1_TABLE_ID)
                                .setInstanceId("static"));
        PersistedMember member = store.last().getMembers().get(0);
        assertThat(member.getSubscribedTables()).containsExactly(DATA1_TABLE_PATH);
        List<Integer> ids = Arrays.asList(0, 1, 2);
        PersistedBucketSet expected =
                new PersistedBucketSet(
                        -1L,
                        null,
                        ids,
                        Collections.emptyList(),
                        ids,
                        ImmutableMap.of(0, 1, 1, 1, 2, 1));
        assertThat(member.getAssignments())
                .containsExactly(
                        new PersistedTableAssignment(
                                DATA1_TABLE_ID,
                                DATA1_TABLE_PATH,
                                Collections.singletonList(expected)));
        InternalRow encoded = store.lastRow().getArray(11).getRow(0, 12);
        assertThat(encoded.getString(1).toString()).isEqualTo("static");
        assertThat(encoded.isNullAt(11)).as("reserved extra").isTrue();
        InternalRow assignment = encoded.getArray(10).getRow(0, 3);
        assertThat(assignment.getArray(2).getRow(0, 6).isNullAt(4)).as("target_ids").isTrue();

        reload();
        assertThat(store.last().getAssignorName()).isEqualTo("uniform");
        Set<TableBucket> granted = buckets(joined);
        withGroup(
                group -> {
                    ConsumerGroupMember restored = group.members.get(C1);
                    assertThat(restored.boundTableId).isEqualTo(DATA1_TABLE_ID);
                    assertThat(restored.assignedBuckets).isEqualTo(granted);
                    assertThat(restored.targetBuckets).isEqualTo(granted);
                    assertThat(group.currentBucketOwner.keySet()).isEqualTo(granted);
                    assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE);
                });
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        assertThat(store.writes).hasSize(1);
    }

    @Test
    void testRecoveryRetainsPendingOwnershipAndOriginalEpochs() {
        addPartition(42, 3);
        ConsumerGroupHeartbeatResponse joined =
                success(
                        join(C1, PARTITION_TABLE_PATH)
                                .setRebalanceTimeoutMs(8000)
                                .setClientId("client"));
        int waitingEpoch = success(join(C2, PARTITION_TABLE_PATH)).getMemberEpoch();
        ConsumerGroupHeartbeatResponse contracted = success(request(C1, 1));
        Set<TableBucket> pending = buckets(joined);
        pending.removeAll(buckets(contracted));
        assertThat(pending).hasSize(1);
        PersistedMember owner =
                store.last().getMembers().stream()
                        .filter(member -> member.getMemberId().equals(C1))
                        .findFirst()
                        .get();
        assertThat(owner.getAssignments()).hasSize(1);
        PersistedTableAssignment table = owner.getAssignments().get(0);
        assertThat(table.getTableId()).isEqualTo(PARTITION_TABLE_ID);
        assertThat(table.getTablePath()).isEqualTo(PARTITION_TABLE_PATH);
        assertThat(table.getBucketSets()).hasSize(1);
        PersistedBucketSet partition = table.getBucketSets().get(0);
        assertThat(partition.getPartitionId()).isEqualTo(42L);
        assertThat(partition.getPartitionName()).isEqualTo("p42");
        assertThat(partition.getPendingRevocation())
                .containsExactly(pending.iterator().next().getBucket());
        assertThat(partition.getAssigned()).hasSize(2);
        assertThat(partition.getAssignmentEpochs()).isEqualTo(ImmutableMap.of(0, 1, 1, 1, 2, 1));
        assertThat(partition.getTargetIds()).isEqualTo(partition.getAssigned());
        int writes = store.writes.size();
        advance(5000);
        reload();
        withGroup(
                group -> {
                    assertThat(group.state).isEqualTo(ConsumerGroupState.RECONCILING);
                    assertThat(group.groupEpoch).isEqualTo(2);
                    assertThat(group.targetAssignmentEpoch).isEqualTo(2);
                    assertThat(group.members.get(C1).memberEpoch).isEqualTo(1);
                    assertThat(group.members.get(C1).clientId).isEqualTo("client");
                    assertThat(group.members.get(C1).clientHost).isEqualTo("local");
                    assertThat(group.members.get(C1).assignedBuckets)
                            .isEqualTo(buckets(contracted));
                    assertThat(group.members.get(C1).bucketsPendingRevocation).isEqualTo(pending);
                    assertThat(group.members.get(C1).assignmentEpoch(pending.iterator().next()))
                            .isEqualTo(1);
                    assertThat(group.members.get(C1).targetBuckets).isEqualTo(buckets(contracted));
                    assertThat(group.members.get(C2).targetBuckets).isEqualTo(pending);
                    assertThat(group.currentBucketOwner).hasSize(3);
                    assertThat(group.currentBucketOwner.values()).containsOnly(C1);
                });
        assertThat(buckets(success(request(C2, waitingEpoch)))).isEmpty();
        assertThat(store.writes).hasSize(writes);
        advance(7999);
        withGroup(group -> assertThat(group.members).containsKey(C1));
        advance(1);
        withGroup(group -> assertThat(group.members).containsOnlyKeys(C2));
        assertThat(buckets(success(request(C2, waitingEpoch)))).hasSize(3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRecreatedPartitionRetainsOldNameUntilRevocation(boolean duringRecovery) {
        addPartition(42, 1);
        success(join(C1, PARTITION_TABLE_PATH));
        if (duringRecovery) {
            loseLeadership();
        } else {
            updateMetadata(
                    Collections.emptyList(),
                    Collections.singletonList(
                            new PartitionMetadata(
                                    PARTITION_TABLE_ID,
                                    PartitionMetadata.DELETED_PARTITION_NAME,
                                    42L,
                                    Collections.emptyList(),
                                    null)));
            drainEventsAndIo();
            assertThat(store.last().getGroupEpoch()).isEqualTo(2);
            withGroup(group -> assertThat(group.members.get(C1).targetBuckets).isEmpty());
        }
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "p42", 43L, Collections.emptyList(), 1));
        if (duringRecovery) {
            coordinator.onBecomeLeader(OFFSETS, store.epoch);
        }
        drainEventsAndIo();
        assertThat(store.last().getGroupEpoch()).isEqualTo(duringRecovery ? 2 : 3);

        ConsumerGroupHeartbeatResponse revoked = success(request(C1, 1));
        assertThat(buckets(revoked)).isEmpty();
        List<PersistedBucketSet> partitions =
                store.last().getMembers().get(0).getAssignments().get(0).getBucketSets();
        List<Integer> empty = Collections.emptyList();
        List<Integer> bucket = Collections.singletonList(0);
        assertThat(partitions)
                .containsExactlyInAnyOrder(
                        new PersistedBucketSet(
                                42L, "p42", empty, bucket, empty, Collections.singletonMap(0, 1)),
                        new PersistedBucketSet(
                                43L, "p42", empty, empty, bucket, Collections.emptyMap()));
        reload();
        withGroup(
                group -> {
                    assertThat(group.currentBucketOwner)
                            .containsOnlyKeys(new TableBucket(PARTITION_TABLE_ID, 42L, 0));
                });
        assertThat(buckets(success(ack(C1, 1, revoked))))
                .containsExactly(new TableBucket(PARTITION_TABLE_ID, 43L, 0));
        assertThat(store.last().getMembers().get(0).getAssignments().get(0).getBucketSets())
                .extracting(PersistedBucketSet::getPartitionId)
                .containsExactly(43L);
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE));
    }

    @Test
    void testSessionRestartsOnRecoveryAndStableHeartbeatsOnlyRenewAtHalfTtl() {
        success(join(C1, DATA1_TABLE_PATH));
        advance(29999);
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        assertThat(store.writes).hasSize(1);
        advance(1);
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        assertThat(store.writes).hasSize(2);
        assertThat(store.last().getGroupStateTimestamp()).isEqualTo(30000L);
        assertThat(store.last().getGroupEpoch()).isEqualTo(1);
        success(request(C1, 1));
        advance(20000);
        reload();
        assertThat(store.writes).hasSize(2);
        advance(44999);
        withGroup(group -> assertThat(group.members).containsKey(C1));
        advance(1);
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY));
        advance(60000);
        assertThat(store.writes).hasSize(3);
    }

    @Test
    void testResetDuringExpiryCheckRetainsManagedEpoch() {
        success(join(C1, DATA1_TABLE_PATH));
        success(request(C1, -1));
        store.writes.clear();
        store.duringLookup = () -> commitSuccessfully(commit(C1, -1));
        advance(60000);
        assertThat(success(join(C2, DATA1_TABLE_PATH)).getMemberEpoch()).isEqualTo(3);
    }

    @Test
    void testEmptyEpochIsRetainedUntilTheMetadataRowExpires() {
        success(join(C1, DATA1_TABLE_PATH));
        success(request(C1, -1));
        advance(60000);
        withGroup(group -> assertThat(group.groupEpoch).isEqualTo(2));
        assertThat(store.writes).hasSize(2);
        store.writes.clear();
        advance(60000);
        withGroup(group -> assertThat(group).isNull());
        assertThat(success(join(C2, DATA1_TABLE_PATH)).getMemberEpoch()).isEqualTo(1);
    }

    @Test
    void testStaleLoadAndFailureRetry() {
        success(join(C1, DATA1_TABLE_PATH));
        coordinator.onStopReplica(OFFSETS);
        store.epoch = -1;
        assertError(request(C1, 1), Errors.NOT_CONSUMER_GROUP_OWNER);
        store.epoch = 2;
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        assertError(request(C1, 1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        store.duringScan =
                () -> {
                    coordinator.onBecomeFollower(OFFSETS, ++store.epoch);
                    store.duringScan =
                            () -> {
                                throw new ConsumerGroupOwnerLoadingException("busy");
                            };
                    coordinator.onBecomeLeader(OFFSETS, store.epoch);
                };
        drainEventsAndIo();
        assertError(request(C1, 1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        store.duringScan = () -> {};
        advance(1000);
        assertThat(success(request(C1, 1)).hasAssignment()).isFalse();
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.STABLE));
        assertThat(store.writes).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCoalescedWriteCompletesAllWaitingHeartbeats(boolean fail) {
        CompletableFuture<Void> firstWrite = new CompletableFuture<>();
        store.nextWrite = firstWrite;
        CompletableFuture<ConsumerGroupHeartbeatResponse> first = send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        CompletableFuture<ConsumerGroupHeartbeatResponse> second = send(join(C2, DATA1_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> third = send(join(C3, DATA2_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> update =
                send(request(C3, 3).setClientId("latest"));
        drainEventsAndIo();
        assertThat(store.writes).hasSize(1);
        CompletableFuture<Void> followUp = new CompletableFuture<>();
        store.nextWrite = followUp;
        firstWrite.complete(null);
        drainEventsAndIo();
        assertThat(first.join().hasErrorCode()).isFalse();
        assertThat(second).isNotDone();
        assertThat(third).isNotDone();
        assertThat(update).isNotDone();
        assertThat(store.writes).hasSize(2);
        assertThat(store.last().getGroupEpoch()).isEqualTo(3);
        assertThat(store.last().getMembers())
                .hasSize(3)
                .anySatisfy(
                        member -> {
                            assertThat(member.getMemberId()).isEqualTo(C3);
                            assertThat(member.getClientId()).isEqualTo("latest");
                        });
        if (fail) {
            followUp.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        } else {
            followUp.complete(null);
        }
        drainEventsAndIo();
        for (CompletableFuture<ConsumerGroupHeartbeatResponse> result :
                Arrays.asList(second, third, update)) {
            assertThat(result).isCompleted();
            assertThat(ApiError.fromErrorMessage(result.join()).error())
                    .isEqualTo(fail ? Errors.CONSUMER_GROUP_OWNER_LOADING : Errors.NONE);
        }
        assertThat(store.writes).hasSize(2);
    }

    @Test
    void testBlockedWriteDoesNotDelayOtherGroupsInTheSameBucket() {
        CompletableFuture<Void> blocked = new CompletableFuture<>();
        store.nextWrite = blocked;
        CompletableFuture<ConsumerGroupHeartbeatResponse> first = send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        CompletableFuture<ConsumerGroupHeartbeatResponse> queued = send(join(C2, DATA1_TABLE_PATH));
        GroupId other = GroupId.of("other");
        CompletableFuture<ConsumerGroupHeartbeatResponse> independent =
                coordinator.heartbeat(
                        other,
                        join(C3, DATA2_TABLE_PATH).setGroupId(other.getGroupId()),
                        "local",
                        null);
        drainEventsAndIo();
        assertThat(independent).isCompleted();
        assertThat(independent.join().hasErrorCode()).isFalse();
        assertThat(store.last().getGroupId()).isEqualTo(other);
        assertThat(first).isNotDone();
        assertThat(queued).isNotDone();
        blocked.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        drainEventsAndIo();
        assertThat(ApiError.fromErrorMessage(first.join()).error())
                .isEqualTo(Errors.CONSUMER_GROUP_OWNER_LOADING);
        assertThat(queued).isCompleted();
        assertThat(queued.join().hasErrorCode()).isFalse();
        assertThat(store.last().getGroupId()).isEqualTo(GROUP);
        assertThat(store.last().getMembers()).hasSize(2);
        advance(1000);
        assertThat(store.writes).hasSize(3);
    }

    @Test
    void testHeartbeatAndCommitDetachRequestsBeforeShardExecution() {
        addPartition(42, 2);
        ConsumerGroupHeartbeatRequest first =
                join(C1, PARTITION_TABLE_PATH)
                        .setClientId("client")
                        .setRebalanceTimeoutMs(8000)
                        .setBoundTableId(PARTITION_TABLE_ID);
        ConsumerGroupHeartbeatRequest partial = request(C1, 1).setHasOwnedBuckets(true);
        partial.addOwnedBucket()
                .setTableId(PARTITION_TABLE_ID)
                .addPartition()
                .setPartitionId(42L)
                .addBucketId(0);

        CommitConsumerOffsetsRequest offsets = commit(C1, 1);
        TableBucket source = new TableBucket(PARTITION_TABLE_ID, 42L, 0);
        // Hold this shard until the RPC buffers have been recycled.
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> paused =
                coordinator.withGroup(
                        OFFSETS,
                        GROUP.getGroupId(),
                        ignored -> assertThat(release).succeedsWithin(Duration.ofSeconds(30)));
        CompletableFuture<ConsumerGroupHeartbeatResponse> joined;
        CompletableFuture<ConsumerGroupHeartbeatResponse> replay;
        CompletableFuture<Map<TableBucket, Errors>> committed;
        try {
            joined = send(first);
            first.clear();
            replay = send(partial);
            partial.clear();
            committed = submitCommit(offsets, source, 10);
            offsets.clear();
            TableBucket other = new TableBucket(OFFSETS.getTableId(), 1);
            assertThat(coordinator.withGroup(other, GROUP.getGroupId(), ignored -> {}))
                    .succeedsWithin(Duration.ofSeconds(10));
            assertThat(executor.numQueuedRunnables()).isZero();
        } finally {
            release.complete(null);
        }
        assertThat(paused).succeedsWithin(Duration.ofSeconds(10));
        drainEventsAndIo();
        assertThat(joined).isCompleted();
        assertThat(replay).isCompleted();
        assertThat(committed).isCompletedWithValue(Collections.singletonMap(source, Errors.NONE));
        assertThat(buckets(joined.join())).hasSize(2);
        assertThat(buckets(replay.join())).isEqualTo(buckets(joined.join()));
        PersistedMember member = store.last().getMembers().get(0);
        assertThat(member.getClientId()).isEqualTo("client");
        assertThat(member.getRebalanceTimeoutMs()).isEqualTo(8000);
        assertThat(member.getSubscribedTables()).containsExactly(PARTITION_TABLE_PATH);
        assertThat(member.getBoundTableId()).isEqualTo(PARTITION_TABLE_ID);
    }

    @Test
    void testWriteQueueSnapshotsAreDetachedAndFencedOnLeadershipLoss() {
        store.nextWrite = new CompletableFuture<>();
        CompletableFuture<Void> blocked = store.nextWrite;
        CompletableFuture<ConsumerGroupHeartbeatResponse> joined = send(join(C1, DATA1_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> second = send(join(C2, DATA1_TABLE_PATH));
        drainEventsAndIo();
        assertThat(store.writes).hasSize(1);
        assertThat(store.last().getMembers())
                .extracting(PersistedMember::getMemberId)
                .containsExactly(C1);
        assertThat(joined).isNotDone();
        assertThat(second).isNotDone();
        blocked.complete(null);
        drainEventsAndIo();
        assertThat(joined.join().getMemberEpoch()).isEqualTo(1);
        assertThat(second.join().hasErrorCode()).isFalse();
        assertThat(store.writes).hasSize(2);
        assertThat(store.last().getMembers())
                .extracting(PersistedMember::getMemberId)
                .containsExactlyInAnyOrder(C1, C2);

        store.nextWrite = new CompletableFuture<>();
        blocked = store.nextWrite;
        CompletableFuture<ConsumerGroupHeartbeatResponse> pending = send(request(C2, -1));
        drainEventsAndIo();
        CompletableFuture<ConsumerGroupHeartbeatResponse> queued = send(request(C1, -1));
        drainEventsAndIo();
        store.epoch = -1;
        coordinator.onStopReplica(OFFSETS);
        blocked.complete(null);
        drainEventsAndIo();
        assertThat(ApiError.fromErrorMessage(pending.join()).error())
                .isEqualTo(Errors.NOT_CONSUMER_GROUP_OWNER);
        assertThat(ApiError.fromErrorMessage(queued.join()).error())
                .isEqualTo(Errors.NOT_CONSUMER_GROUP_OWNER);
        assertThat(store.writes).hasSize(3);
    }

    @Test
    void testWriteCompletionFencesWaitersBeforeLeadershipNotification() {
        CompletableFuture<Void> blocked = new CompletableFuture<>();
        store.nextWrite = blocked;
        CompletableFuture<ConsumerGroupHeartbeatResponse> first = send(join(C1, DATA1_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> second = send(join(C2, DATA1_TABLE_PATH));
        drainEventsAndIo();

        store.epoch++;
        blocked.complete(null);
        drainEventsAndIo();
        for (CompletableFuture<ConsumerGroupHeartbeatResponse> result :
                Arrays.asList(first, second)) {
            assertThat(result).isCompleted();
            assertThat(ApiError.fromErrorMessage(result.join()).error())
                    .isEqualTo(Errors.NOT_CONSUMER_GROUP_OWNER);
        }
        assertThat(store.writes).hasSize(1);
    }

    @Test
    void testQueuedScanSkipsUnloadedReplica() {
        loseLeadership();
        CompletableFuture<Void> scanned = new CompletableFuture<>();
        store.duringScan = () -> scanned.complete(null);
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        coordinator.onStopReplica(OFFSETS);
        drainEventsAndIo();
        assertThat(scanned).isNotDone();
    }

    @Test
    void testCloseFencesInFlightAndCoalescedHeartbeatsWithoutWaitingForIo() {
        CompletableFuture<Void> blocked = new CompletableFuture<>();
        store.nextWrite = blocked;
        CompletableFuture<ConsumerGroupHeartbeatResponse> first = send(join(C1, DATA1_TABLE_PATH));
        CompletableFuture<ConsumerGroupHeartbeatResponse> second = send(join(C2, DATA1_TABLE_PATH));
        drainEventsAndIo();
        assertThat(store.writes).hasSize(1);
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();

        coordinator.close();
        assertThat(deadlines).isEmpty();
        for (CompletableFuture<ConsumerGroupHeartbeatResponse> result :
                Arrays.asList(first, second, send(request(C1, 1)))) {
            assertThat(result).isCompleted();
            assertThat(ApiError.fromErrorMessage(result.join()).error())
                    .isEqualTo(Errors.NOT_CONSUMER_GROUP_OWNER);
        }
        blocked.complete(null);
        assertThat(executor.numQueuedRunnables()).isZero();
        assertThat(store.writes).hasSize(1);
    }

    @Test
    void testJoinAcknowledgedAfterSessionExpired() {
        CompletableFuture<Void> write = new CompletableFuture<>();
        store.nextWrite = write;
        CompletableFuture<ConsumerGroupHeartbeatResponse> response =
                send(join(C1, DATA1_TABLE_PATH));
        drainEventsAndIo();
        advance(45000);
        withGroup(group -> assertThat(group.state).isEqualTo(ConsumerGroupState.EMPTY));
        write.complete(null);
        drainEventsAndIo();
        assertThat(ApiError.fromErrorMessage(response.join()).error())
                .isEqualTo(Errors.UNKNOWN_MEMBER_ID);
    }

    @Test
    void testFailedLeaveIsRetriedWithoutMoreHeartbeats() {
        success(join(C1, DATA1_TABLE_PATH));
        store.nextWrite = new CompletableFuture<>();
        store.nextWrite.completeExceptionally(new ConsumerGroupOwnerLoadingException("busy"));
        assertError(request(C1, -1), Errors.CONSUMER_GROUP_OWNER_LOADING);
        advance(1000);
        assertThat(store.writes).hasSize(3);
        assertThat(store.last().getGroupEpoch()).isEqualTo(2);
        assertThat(store.last().getMembers()).isEmpty();
    }

    @Test
    void testMetricsTrackAllStatesWithoutCountingUnloadedGroups() {
        Map<String, Metric> values =
                ((AbstractMetricGroup) metrics.addGroup("consumerGroups")).getMetrics();
        assertThat(values).hasSize(8);
        success(join(C1, DATA1_TABLE_PATH));
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_COUNT_STABLE)).isEqualTo(1);
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_COUNT_ASSIGNING)).isZero();
        success(join(C2, DATA1_TABLE_PATH));
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_COUNT_RECONCILING)).isEqualTo(1);
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_MEMBER_COUNT)).isEqualTo(2);
        assertThat(((Meter) values.get(MetricNames.GROUP_EPOCH_TRANSITIONS_PER_SECOND)).getCount())
                .isEqualTo(2);
        assertThat(((Histogram) values.get(MetricNames.ASSIGNMENT_COMPUTE_LATENCY_MS)).getCount())
                .isEqualTo(2);
        assertThat(((Histogram) values.get(MetricNames.GROUP_LOAD_TIME_MS)).getCount())
                .isEqualTo(1);
        success(request(C1, -1));
        success(request(C2, -1));
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_COUNT_EMPTY)).isEqualTo(1);
        coordinator.onStopReplica(OFFSETS);
        drainEventsAndIo();
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_COUNT_EMPTY)).isZero();
        assertThat(gauge(values, MetricNames.CONSUMER_GROUP_MEMBER_COUNT)).isZero();
    }

    @Test
    void testConfigurationValidation() {
        ConsumerGroupConfig defaults = new ConsumerGroupConfig(new Configuration());
        assertThat(defaults.sessionTimeoutMs).isEqualTo(45000);
        assertThat(defaults.heartbeatIntervalMs).isEqualTo(5000);
        assertThat(defaults.maxSize).isEqualTo(Integer.MAX_VALUE);
        assertThatThrownBy(
                        () ->
                                new ConsumerGroupConfig(
                                        new Configuration()
                                                .set(
                                                        ConfigOptions
                                                                .CONSUMER_GROUP_HEARTBEAT_INTERVAL,
                                                        Duration.ofSeconds(45))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new ConsumerGroupConfig(
                                        new Configuration()
                                                .set(
                                                        ConfigOptions
                                                                .CONSUMER_GROUP_MIN_REBALANCE_TIMEOUT,
                                                        Duration.ofMinutes(31))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new ConsumerGroupConfig(
                                        new Configuration()
                                                .set(ConfigOptions.CONSUMER_GROUP_MAX_SIZE, 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CommitConsumerOffsetsRequest commit(String id, int epoch) {
        return new CommitConsumerOffsetsRequest()
                .setGroupId(GROUP.getGroupId())
                .setMemberId(id)
                .setMemberEpoch(epoch);
    }

    private CompletableFuture<Map<TableBucket, Errors>> submitCommit(
            CommitConsumerOffsetsRequest request) {
        return submitCommit(request, SOURCE, 10);
    }

    private CompletableFuture<Map<TableBucket, Errors>> submitCommit(
            CommitConsumerOffsetsRequest request, TableBucket bucket, long offset) {
        return coordinator.commitOffsets(
                GROUP,
                request,
                Collections.singletonMap(bucket, new ConsumerOffsetAndMetadata(offset, "")));
    }

    private void commitSuccessfully(CommitConsumerOffsetsRequest request) {
        commitSuccessfully(request, SOURCE, 10);
    }

    private void commitSuccessfully(
            CommitConsumerOffsetsRequest request, TableBucket bucket, long offset) {
        CompletableFuture<Map<TableBucket, Errors>> result = submitCommit(request, bucket, offset);
        drainEventsAndIo();
        assertThat(result).isCompleted();
        assertThat(result.join()).containsEntry(bucket, Errors.NONE);
    }

    private void assertFailure(CompletableFuture<?> result, Class<? extends Throwable> failure) {
        withGroup(ignored -> {});
        if (!result.isDone()) {
            drainEventsAndIo();
        }
        assertThat(result).isCompletedExceptionally();
        assertThatThrownBy(result::join).hasRootCauseInstanceOf(failure);
    }

    private PbDescribedConsumerGroup describeGroup(GroupId id) {
        CompletableFuture<PbDescribedConsumerGroup> description = coordinator.describeGroup(id);
        drainEventsAndIo();
        assertThat(description).isCompleted();
        return description.join();
    }

    private List<PbListedGroup> listGroups(int... filter) {
        return coordinator
                .listGroups(() -> Arrays.asList(GROUP.getGroupId(), SIMPLE.getGroupId()), filter)
                .join();
    }

    private void register(TableInfo table) {
        updateMetadata(
                Collections.singletonList(new TableMetadata(table, Collections.emptyList())),
                Collections.emptyList());
    }

    private void addPartition(long id, int count) {
        updateMetadata(
                Collections.emptyList(),
                Collections.singletonList(
                        new PartitionMetadata(
                                PARTITION_TABLE_ID, "p" + id, id, Collections.emptyList(), count)));
    }

    private void updateMetadata(List<TableMetadata> tables, List<PartitionMetadata> partitions) {
        cache.updateClusterMetadata(
                new ClusterMetadata(null, Collections.emptySet(), tables, partitions));
    }

    private void loseLeadership() {
        coordinator.onBecomeFollower(OFFSETS, ++store.epoch);
        withGroup(group -> assertThat(group).isNull());
    }

    private void reload() {
        loseLeadership();
        coordinator.onBecomeLeader(OFFSETS, store.epoch);
        drainEventsAndIo();
    }

    private void advance(long ms) {
        clock.advanceTime(ms, TimeUnit.MILLISECONDS);
        // Run even cancelled deadlines to exercise callbacks already dispatched during
        // cancellation.
        List<DelayedOperation> expired = new ArrayList<>();
        while (!deadlines.isEmpty() && deadlines.firstKey() <= clock.milliseconds()) {
            expired.addAll(deadlines.pollFirstEntry().getValue());
        }
        expired.forEach(DelayedOperation::run);
        drainEventsAndIo();
    }

    // I/O is manually driven and can enqueue a completion that schedules more I/O.
    private void drainEventsAndIo() {
        awaitEvents();
        while (executor.numQueuedRunnables() > 0) {
            executor.triggerAll();
            awaitEvents();
        }
    }

    private void awaitEvents() {
        withGroup(ignored -> {});
        store.otherOwners.forEach(
                (id, key) ->
                        assertThat(coordinator.withGroup(key, id.getGroupId(), ignored -> {}))
                                .succeedsWithin(Duration.ofSeconds(10)));
    }

    private void withGroup(Consumer<ConsumerGroup> action) {
        assertThat(coordinator.withGroup(OFFSETS, GROUP.getGroupId(), action))
                .succeedsWithin(Duration.ofSeconds(10));
    }

    private CompletableFuture<ConsumerGroupHeartbeatResponse> send(
            ConsumerGroupHeartbeatRequest request) {
        return coordinator.heartbeat(GROUP, request, "local", null);
    }

    private ConsumerGroupHeartbeatResponse success(ConsumerGroupHeartbeatRequest request) {
        CompletableFuture<ConsumerGroupHeartbeatResponse> result = send(request);
        drainEventsAndIo();
        assertThat(result).isCompleted();
        ConsumerGroupHeartbeatResponse response = result.join();
        assertThat(ApiError.fromErrorMessage(response).error()).isEqualTo(Errors.NONE);
        return response;
    }

    private void assertError(ConsumerGroupHeartbeatRequest request, Errors error) {
        CompletableFuture<ConsumerGroupHeartbeatResponse> result = send(request);
        withGroup(ignored -> {});
        if (!result.isDone()) {
            drainEventsAndIo();
        }
        assertThat(result).isCompleted();
        assertThat(ApiError.fromErrorMessage(result.join()).error()).isEqualTo(error);
    }

    private static int gauge(Map<String, Metric> metrics, String name) {
        return (Integer) ((Gauge<?>) metrics.get(name)).getValue();
    }

    private static Set<TableBucket> buckets(ConsumerGroupHeartbeatResponse response) {
        assertThat(response.hasAssignment()).isTrue();
        return ConsumerGroupBuckets.decode(response.getAssignment().getTablesList());
    }

    private static ConsumerGroupHeartbeatRequest request(String id, int epoch) {
        return new ConsumerGroupHeartbeatRequest()
                .setMemberId(id)
                .setMemberEpoch(epoch)
                .setGroupId(GROUP.getGroupId());
    }

    private static ConsumerGroupHeartbeatRequest join(String id, TablePath... tables) {
        ConsumerGroupHeartbeatRequest request =
                request(id, 0).setHasSubscribedTables(true).setHasOwnedBuckets(true);
        for (TablePath path : tables) {
            request.addSubscribedTable().copyFrom(fromTablePath(path));
        }
        return request;
    }

    private static ConsumerGroupHeartbeatRequest ack(
            String id, int epoch, ConsumerGroupHeartbeatResponse response) {
        return request(id, epoch)
                .setHasOwnedBuckets(true)
                .addAllOwnedBuckets(response.getAssignment().getTablesList());
    }

    private static final class TestingStore implements ConsumerGroupMetadataStore {
        private final Map<GroupId, TableBucket> otherOwners = new HashMap<>();
        private final List<ConsumerGroupMetadataRecord> writes = new ArrayList<>();
        private final ConsumerOffsetSchema schema = new ConsumerOffsetSchema();
        private final List<Boolean> managedCommits = new ArrayList<>();
        private final Map<TableBucket, ConsumerOffsetAndMetadata> offsets = new HashMap<>();
        private final List<TableBucket> lookups = new ArrayList<>();
        private final List<TableBucket> renewed = new ArrayList<>();
        private CompletableFuture<Void> renewal = CompletableFuture.completedFuture(null);
        private final Set<GroupId> markers = new HashSet<>(Collections.singleton(SIMPLE));
        private Errors commitError = Errors.NONE;
        private CompletableFuture<Void> commitAck = CompletableFuture.completedFuture(null);
        private CompletableFuture<Void> deletion = CompletableFuture.completedFuture(null);
        private volatile int epoch = 1;
        private Runnable duringScan = () -> {};
        private Runnable duringLookup = () -> {};
        private CompletableFuture<Void> nextWrite = CompletableFuture.completedFuture(null);

        @Override
        public TableBucket ownerBucket(GroupId id) {
            if (epoch < 0) {
                throw new NotConsumerGroupOwnerException("follower");
            }
            return otherOwners.getOrDefault(id, OFFSETS);
        }

        @Override
        public Leader localLeader(TableBucket key) {
            if (epoch < 0) {
                return null;
            }
            int term = epoch;
            return new Leader() {
                /** {@inheritDoc} */
                @Override
                public int epoch() {
                    return term;
                }

                @Override
                public boolean isCurrent() {
                    return epoch == term;
                }

                @Override
                public List<ConsumerGroupMetadataRecord> scanGroupMetadata() {
                    duringScan.run();
                    List<ConsumerGroupMetadataRecord> result = new ArrayList<>();
                    markers.forEach(id -> result.add(ConsumerGroupMetadataRecord.simple(id)));
                    if (!writes.isEmpty()) {
                        result.add(ConsumerOffsetSchema.decodeGroupMetadataRow(lastRow()));
                    }
                    return result;
                }

                @Override
                public boolean hasGroupMetadata(GroupId id) {
                    boolean present =
                            markers.contains(id)
                                    || (!writes.isEmpty() && last().getGroupId().equals(id));
                    duringLookup.run();
                    return present;
                }

                @Override
                public CompletableFuture<Void> persistGroupMetadata(
                        ConsumerGroupMetadataRecord record) {
                    markers.remove(record.getGroupId());
                    writes.add(record);
                    CompletableFuture<Void> write = nextWrite;
                    nextWrite = CompletableFuture.completedFuture(null);
                    return write;
                }

                /** {@inheritDoc} */
                @Override
                public CompletableFuture<Map<TableBucket, Errors>> commitOffsets(
                        GroupId id,
                        Map<TableBucket, ConsumerOffsetAndMetadata> offsets,
                        ConsumerGroupMetadataRecord metadata) {
                    boolean managed =
                            metadata == null
                                    || (metadata.getMembers() != null
                                            && !metadata.getMembers().isEmpty());
                    managedCommits.add(managed);
                    Map<TableBucket, Errors> results = new HashMap<>();
                    offsets.keySet().forEach(bucket -> results.put(bucket, commitError));
                    if (commitError == Errors.NONE) {
                        TestingStore.this.offsets.putAll(offsets);
                        if (metadata != null && metadata.getGroupEpoch() != null) {
                            writes.add(metadata);
                        } else if (!managed) {
                            markers.add(id);
                        }
                    }
                    return commitAck.thenApply(ignored -> results);
                }

                /** {@inheritDoc} */
                @Override
                public CompletableFuture<Set<TableBucket>> renewOffsets(
                        GroupId id, List<TableBucket> buckets) {
                    lookups.addAll(buckets);
                    Map<TableBucket, ConsumerOffsetAndMetadata> existing = new HashMap<>();
                    for (TableBucket bucket : buckets) {
                        if (offsets.containsKey(bucket)) {
                            existing.put(bucket, offsets.get(bucket));
                        }
                    }
                    return renewal.thenApply(
                            ignored -> {
                                renewed.addAll(existing.keySet());
                                offsets.putAll(existing);
                                return existing.keySet();
                            });
                }

                /** {@inheritDoc} */
                @Override
                public CompletableFuture<Map<TableBucket, Errors>> deleteOffsets(
                        GroupId id, List<TableBucket> buckets) {
                    Map<TableBucket, Errors> results = new HashMap<>();
                    for (TableBucket bucket : buckets) {
                        offsets.remove(bucket);
                        results.put(bucket, Errors.NONE);
                    }
                    return CompletableFuture.completedFuture(results);
                }

                /** {@inheritDoc} */
                @Override
                public CompletableFuture<Void> deleteGroup(GroupId id) {
                    return deletion.thenRun(
                            () -> {
                                markers.remove(id);
                                writes.removeIf(record -> record.getGroupId().equals(id));
                            });
                }
            };
        }

        private ConsumerGroupMetadataRecord last() {
            return writes.get(writes.size() - 1);
        }

        private InternalRow lastRow() {
            return schema.encodeGroupMetadataRow(last());
        }
    }
}
