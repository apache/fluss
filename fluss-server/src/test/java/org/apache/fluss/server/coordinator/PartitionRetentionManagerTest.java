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

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrReqForBucket;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrRespForBucket;
import org.apache.fluss.server.coordinator.event.AccessContextEvent;
import org.apache.fluss.server.coordinator.event.CheckPartitionDropTasksEvent;
import org.apache.fluss.server.coordinator.event.CoordinatorEvent;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
import org.apache.fluss.server.coordinator.remote.RemoteDirDynamicLoader;
import org.apache.fluss.server.metadata.CoordinatorMetadataCache;
import org.apache.fluss.server.metadata.ServerInfo;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises task recovery, aggregation and stale callbacks with real ZooKeeper metadata. */
class PartitionRetentionManagerTest {
    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZK =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zk;

    @BeforeAll
    static void beforeAll() {
        zk = ZK.getCustomExtension().getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @AfterEach
    void cleanup() {
        ZK.getCustomExtension().cleanupRoot();
    }

    @Test
    void testLostFreezeReplyIsReconciledBeforeNotifyingLeader() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.loseFreezeReply = true;
            f.begin();
            assertThat(f.registration().isFrozen()).isTrue();
            assertThat(f.context.isPartitionFreezePending(f.partitionId)).isTrue();
            assertThat(f.channel.requests).isEmpty();

            f.manager.checkTasks();
            assertThat(f.context.isPartitionFreezePending(f.partitionId)).isFalse();
            assertThat(f.context.isPartitionFrozen(f.partitionId)).isTrue();
            assertThat(f.channel.requests).hasSize(1);
            assertThat(f.channel.requests.get(0).getNotifyBucketsLeaderReqAt(0).isFrozen())
                    .isTrue();
        }
    }

    @Test
    void testAllCurrentLeadersMustConfirmAndPendingChecksAreNotDuplicated() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            assertThat(f.registration().isFrozen()).isTrue();
            assertThat(f.channel.requests).hasSize(1);
            f.clock.advanceTime(Duration.ofHours(1));
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(1);
            f.reply(0, true, false);
            assertThat(f.exists()).isTrue();
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.checkTasks();
            assertThat(f.channel.requests.get(1).getNotifyBucketsLeaderReqsCount()).isEqualTo(1);
            f.reply(1, true);
            assertThat(f.exists()).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDeletesWhenLakeReachesFrozenBoundaryWithoutAnotherRpc(boolean commitBeforeAck)
            throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            if (commitBeforeAck) {
                f.commitLakeOffset(120);
            }
            f.replyWithFrozenOffsets(0, 120L);

            if (!commitBeforeAck) {
                f.commitLakeOffset(119);
                assertThat(f.exists()).isTrue();
                f.clock.advanceTime(Duration.ofMinutes(5));
                f.manager.checkTasks();
                assertThat(f.channel.requests).hasSize(1);
                f.commitLakeOffset(120);
            }
            assertThat(f.exists()).isFalse();
            assertThat(f.channel.requests).hasSize(1);
        }
    }

    @Test
    void testLakeProgressCannotUseBoundaryFromPreviousLeader() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            f.replyWithFrozenOffsets(0, 120L);
            f.bumpLeader(0);
            f.commitLakeOffset(120);
            assertThat(f.exists()).isTrue();

            f.manager.checkTasks();
            f.replyWithFrozenOffsets(1, 125L);
            assertThat(f.exists()).isTrue();
            f.commitLakeOffset(125);
            assertThat(f.exists()).isFalse();
            assertThat(f.channel.requests).hasSize(2);
        }
    }

    @Test
    void testUnloggedBaseBlocksDeletionWithoutRepeatingFreeze() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            f.replyWithUnloggedBase();
            f.commitLakeOffset(120);
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.checkTasks();
            assertThat(f.exists()).isTrue();
            assertThat(f.channel.requests).hasSize(1);
        }
    }

    @Test
    void testLeaderChangeInvalidatesReadinessAndOldCallbacksCannotClearNewChecks()
            throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            f.reply(0, true, false);
            f.bumpLeader(0);
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(2);
            // Re-deliver the first callback after the new epoch's request is pending.
            f.reply(0, true, true);
            assertThat(f.exists()).isTrue();
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(2);
            f.reply(1, true, true);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testNewLeaderCanBeCheckedDuringPreviousLeadersBackoff() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            f.reply(0, false);
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(1);

            f.bumpLeader(0);
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(2);
            f.reply(1, true);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testRecoveryIgnoresRetentionAndLakeConfigChangesAndRejectsWrongServer() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            f.reply(0, true, false);
            f.manager.close();
            TableRegistration table = zk.getTable(f.path).get();
            Map<String, String> properties = new HashMap<>(table.properties);
            properties.put(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED.key(), "false");
            properties.put(ConfigOptions.TABLE_DATALAKE_ENABLED.key(), "false");
            zk.updateTable(f.path, table.newProperties(properties, table.customProperties));
            f.manager = f.newManager();
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(2);
            NotifyLeaderAndIsrResponseReceivedEvent valid = f.responseEvent(1, true, true);
            f.manager.onResponse(
                    new NotifyLeaderAndIsrResponseReceivedEvent(
                            valid.getNotifyLeaderAndIsrResultForBuckets(),
                            99,
                            valid.getRequestContexts()));
            assertThat(f.exists()).isTrue();
            f.manager.onResponse(valid);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testTerminalFailureAndMissingReadinessRetryWithoutLosingFreeze() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            f.channel.callbacks.get(0).accept(null, new IllegalArgumentException("failed"));
            f.drain();
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.checkTasks();
            // An old TS omitting the optional field cannot authorize deletion.
            NotifyLeaderAndIsrResponse absent = new NotifyLeaderAndIsrResponse();
            f.channel
                    .requests
                    .get(1)
                    .getNotifyBucketsLeaderReqsList()
                    .forEach(
                            b ->
                                    absent.addNotifyBucketsLeaderResp()
                                            .setTableBucket(b.getTableBucket()));
            f.channel.callbacks.get(1).accept(absent, null);
            f.drain();
            assertThat(f.registration().isFrozen()).isTrue();
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.checkTasks();
            f.reply(2, true, true);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testCurrentRetentionIsRecheckedBeforeFreeze() throws Exception {
        try (Fixture f = new Fixture()) {
            TableRegistration table = zk.getTable(f.path).get();
            Map<String, String> properties = new HashMap<>(table.properties);
            properties.put(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(), "100000");
            zk.updateTable(f.path, table.newProperties(properties, table.customProperties));
            f.begin();
            assertThat(f.registration().isFrozen()).isFalse();
            assertThat(f.channel.requests).isEmpty();
        }
    }

    @Test
    void testCoordinatorEpochFencesFinalDeletion() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            zk.fenceBecomeCoordinatorLeader("replacement");
            f.reply(0, true, true);
            assertThat(f.exists()).isTrue();
            assertThatThrownBy(
                            () ->
                                    zk.deleteFrozenPartitionIfMatches(
                                            f.path,
                                            "2024091000",
                                            1,
                                            f.partitionId,
                                            f.context.getCoordinatorZkVersion()))
                    .isInstanceOf(Exception.class);
        }
    }

    @Test
    void testSchedulerOnlyEnqueuesAndClosedManagerDoesNotRetry() throws Exception {
        try (Fixture f = new Fixture()) {
            f.manager.startup();
            f.begin();
            f.reply(0, false, false);
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.periodic.triggerPeriodicScheduledTasks();
            assertThat(f.channel.requests).hasSize(1);
            f.drain();
            assertThat(f.channel.requests).hasSize(2);
            f.manager.close();
            f.reply(1, true, true);
            assertThat(f.exists()).isTrue();
        }
    }

    @Test
    void testInFlightLimitDoesNotDuplicateRequestsOrStarveRemainingBuckets() throws Exception {
        try (Fixture f = new Fixture(40)) {
            f.begin();
            assertThat(f.channel.requests.get(0).getNotifyBucketsLeaderReqsCount()).isEqualTo(32);
            f.manager.checkTasks();
            assertThat(f.channel.requests).hasSize(1);
            f.reply(0, new boolean[32]);
            f.manager.checkTasks();
            assertThat(f.channel.requests.get(1).getNotifyBucketsLeaderReqsCount()).isEqualTo(8);
        }
    }

    @Test
    void testLateReadinessCannotDeleteAReplacementPartition() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            zk.updatePartitionRegistration(
                    f.path,
                    "2024091000",
                    new PartitionRegistration(1, f.partitionId + 100, "/dir", 2));
            f.reply(0, true, true);
            assertThat(f.registration().getPartitionId()).isEqualTo(f.partitionId + 100);
            assertThat(f.registration().isFrozen()).isFalse();
        }
    }

    private static final class CapturingChannel extends TestCoordinatorChannelManager {
        private final List<NotifyLeaderAndIsrRequest> requests = new ArrayList<>();
        private final List<BiConsumer<NotifyLeaderAndIsrResponse, ? super Throwable>> callbacks =
                new ArrayList<>();

        @Override
        public void sendBucketLeaderAndIsrRequest(
                int server,
                NotifyLeaderAndIsrRequest request,
                boolean partitionDropCheck,
                BiConsumer<NotifyLeaderAndIsrResponse, ? super Throwable> callback) {
            requests.add(request);
            callbacks.add(callback);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final TablePath path = TablePath.of("db", "retention");
        private final ManualClock clock =
                new ManualClock(Instant.parse("2024-09-10T03:00:00Z").toEpochMilli());
        private final CapturingChannel channel = new CapturingChannel();
        private final Queue<CoordinatorEvent> events = new ArrayDeque<>();
        private final ManuallyTriggeredScheduledExecutorService periodic =
                new ManuallyTriggeredScheduledExecutorService();
        private final MetadataManager metadata;
        private final AutoPartitionManager auto;
        private final CoordinatorContext context;
        private final TableInfo table;
        private final long partitionId;
        private PartitionRetentionManager manager;
        private boolean loseFreezeReply;

        private Fixture() throws Exception {
            this(2);
        }

        private Fixture(int buckets) throws Exception {
            ZkEpoch epoch = zk.fenceBecomeCoordinatorLeader("test");
            context = new CoordinatorContext(epoch);
            Configuration conf = new Configuration();
            conf.set(ConfigOptions.REMOTE_DATA_DIR, "/dir");
            metadata =
                    new MetadataManager(zk, conf, new LakeCatalogDynamicLoader(conf, null, true)) {
                        @Override
                        Optional<PartitionRegistration> markPartitionFrozen(
                                TablePath tablePath,
                                String partitionName,
                                long expectedTableId,
                                long expectedPartitionId,
                                int expectedTableVersion,
                                int expectedCoordinatorZkVersion) {
                            Optional<PartitionRegistration> stored =
                                    super.markPartitionFrozen(
                                            tablePath,
                                            partitionName,
                                            expectedTableId,
                                            expectedPartitionId,
                                            expectedTableVersion,
                                            expectedCoordinatorZkVersion);
                            if (loseFreezeReply) {
                                loseFreezeReply = false;
                                throw new NetworkException("Lost freeze reply");
                            }
                            return stored;
                        }
                    };
            TableDescriptor descriptor =
                    TableDescriptor.builder()
                            .schema(
                                    Schema.newBuilder()
                                            .column("id", DataTypes.INT())
                                            .column("dt", DataTypes.STRING())
                                            .build())
                            .distributedBy(buckets)
                            .partitionedBy("dt")
                            .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                            .property(ConfigOptions.TABLE_AUTO_PARTITION_KEY, "dt")
                            .property(
                                    ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT,
                                    AutoPartitionTimeUnit.HOUR)
                            .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                            .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, 1)
                            .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                            .build();
            zk.registerFirstSchema(path, descriptor.getSchema());
            zk.registerTable(path, TableRegistration.newTable(1, "/dir", descriptor), false);
            table = metadata.getTable(path);
            Map<Integer, BucketAssignment> assignment = new HashMap<>();
            for (int i = 0; i < buckets; i++) {
                assignment.put(i, BucketAssignment.of(0));
            }
            ResolvedPartitionSpec spec =
                    ResolvedPartitionSpec.fromPartitionName(table.getPartitionKeys(), "2024091000");
            metadata.createPartition(
                    path, 1, "/dir", new PartitionAssignment(1, assignment), spec, false, buckets);
            partitionId = zk.getPartition(path, "2024091000").get().getPartitionId();
            context.putTablePath(1, path);
            context.putTableInfo(table);
            context.putPartition(
                    partitionId,
                    PhysicalTablePath.of(path, "2024091000"),
                    new PartitionInfo(partitionId, spec, "/dir", buckets));
            context.putPartitionBucketCount(new TablePartition(1, partitionId), buckets);
            context.setLiveTabletServers(
                    Collections.singletonList(
                            new ServerInfo(
                                    0,
                                    null,
                                    Collections.singletonList(
                                            new Endpoint("localhost", 12345, "CLIENT")),
                                    ServerType.TABLET_SERVER)));
            for (int i = 0; i < buckets; i++) {
                TableBucket bucket = new TableBucket(1, partitionId, i);
                context.updateBucketReplicaAssignment(bucket, Collections.singletonList(0));
                context.putBucketLeaderAndIsr(
                        bucket,
                        new LeaderAndIsr(
                                0,
                                1,
                                Collections.singletonList(0),
                                Collections.emptyList(),
                                epoch.getCoordinatorEpoch(),
                                0));
            }
            CoordinatorMetadataCache cache = new CoordinatorMetadataCache();
            auto =
                    new AutoPartitionManager(
                            cache,
                            metadata,
                            new RemoteDirDynamicLoader(conf),
                            conf,
                            new ReplicaCapacityController(conf, cache),
                            clock,
                            new ManuallyTriggeredScheduledExecutorService());
            manager = newManager();
        }

        private PartitionRetentionManager newManager() {
            return new PartitionRetentionManager(
                    metadata,
                    zk,
                    channel,
                    events::add,
                    context,
                    auto,
                    new Scheduler() {
                        @Override
                        public void startup() {}

                        @Override
                        public void shutdown() {
                            periodic.shutdownNow();
                        }

                        @Override
                        public ScheduledFuture<?> schedule(
                                String name, Runnable task, long delay, long period) {
                            return periodic.scheduleAtFixedRate(
                                    task, delay, period, TimeUnit.MILLISECONDS);
                        }
                    },
                    clock,
                    Runnable::run);
        }

        private void begin() {
            manager.tryDrop(table, "2024091000");
            drain();
        }

        private void drain() {
            CoordinatorEvent event;
            while ((event = events.poll()) != null) {
                if (event instanceof AccessContextEvent) {
                    ((AccessContextEvent<?>) event).getAccessFunction().apply(context);
                } else if (event instanceof CheckPartitionDropTasksEvent) {
                    manager.checkTasks();
                } else if (event instanceof NotifyLeaderAndIsrResponseReceivedEvent) {
                    manager.onResponse((NotifyLeaderAndIsrResponseReceivedEvent) event);
                }
            }
        }

        private NotifyLeaderAndIsrResponseReceivedEvent responseEvent(
                int request, boolean... ready) {
            captureOnly = true;
            reply(request, ready);
            captureOnly = false;
            return (NotifyLeaderAndIsrResponseReceivedEvent) events.remove();
        }

        private void reply(int index, boolean... ready) {
            Long[] offsets = new Long[ready.length];
            for (int i = 0; i < ready.length; i++) {
                offsets[i] = ready[i] ? 0L : null;
            }
            replyWithFrozenOffsets(index, offsets);
        }

        private void replyWithFrozenOffsets(int index, Long... offsets) {
            NotifyLeaderAndIsrResponse response = new NotifyLeaderAndIsrResponse();
            int i = 0;
            for (PbNotifyLeaderAndIsrReqForBucket bucket :
                    channel.requests.get(index).getNotifyBucketsLeaderReqsList()) {
                PbNotifyLeaderAndIsrRespForBucket result =
                        response.addNotifyBucketsLeaderResp()
                                .setTableBucket(bucket.getTableBucket());
                Long offset = offsets[i++];
                if (offset != null) {
                    result.setFrozenLogEndOffset(offset);
                }
            }
            channel.callbacks.get(index).accept(response, null);
            // responseEvent needs the unprocessed callback; normal callers drain below.
            if (!captureOnly) {
                drain();
            }
        }

        private void replyWithUnloggedBase() {
            NotifyLeaderAndIsrResponse response = new NotifyLeaderAndIsrResponse();
            response.addNotifyBucketsLeaderResp()
                    .setTableBucket(
                            channel.requests.get(0).getNotifyBucketsLeaderReqAt(0).getTableBucket())
                    .setUnloggedBase(true);
            channel.callbacks.get(0).accept(response, null);
            drain();
        }

        private void commitLakeOffset(long offset) throws Exception {
            TableBucket bucket = new TableBucket(table.getTableId(), partitionId, 0);
            new LakeTableHelper(zk)
                    .registerLakeTableSnapshotV1(
                            table.getTableId(),
                            new LakeTableSnapshot(
                                    offset, Collections.singletonMap(bucket, offset)));
            manager.onLakeSnapshotCommit(Collections.singleton(table.getTableId()));
            drain();
        }

        private boolean captureOnly;

        private void bumpLeader(int bucketId) {
            TableBucket bucket = new TableBucket(1, partitionId, bucketId);
            LeaderAndIsr old = context.getBucketLeaderAndIsr(bucket).get();
            context.putBucketLeaderAndIsr(
                    bucket,
                    new LeaderAndIsr(
                            0,
                            old.leaderEpoch() + 1,
                            old.isr(),
                            Collections.emptyList(),
                            context.getCoordinatorEpoch(),
                            old.bucketEpoch() + 1));
        }

        private PartitionRegistration registration() throws Exception {
            return zk.getPartition(path, "2024091000").get();
        }

        private boolean exists() throws Exception {
            return zk.getPartition(path, "2024091000").isPresent();
        }

        @Override
        public void close() throws Exception {
            manager.close();
            auto.close();
            channel.close();
        }
    }
}
