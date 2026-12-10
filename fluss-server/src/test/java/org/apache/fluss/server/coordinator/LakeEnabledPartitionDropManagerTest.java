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
import org.apache.fluss.server.coordinator.event.CoordinatorEvent;
import org.apache.fluss.server.coordinator.event.NotifyLeaderAndIsrResponseReceivedEvent;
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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises task recovery, aggregation and stale callbacks with real ZooKeeper metadata. */
class LakeEnabledPartitionDropManagerTest {
    private static final String PARTITION_NAME = "2024091000";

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
    void testDropRequestCanBeRetriedAfterLostFreezeReply() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.loseFreezeReply = true;
            f.begin();
            assertThat(f.registration().isFrozen()).isTrue();
            f.manager.processPendingPartitionDrops();
            assertThat(f.channel.requests).isEmpty();

            f.begin();
            assertThat(f.context.isPartitionFrozen(f.partitionId)).isTrue();
            assertThat(f.channel.requests).hasSize(1);
            assertThat(f.channel.requests.get(0).getNotifyBucketsLeaderReqAt(0).isFrozen())
                    .isTrue();
        }
    }

    @Test
    void testWaitsForAllLeadersBeforeDroppingPartition() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            assertThat(f.registration().isFrozen()).isTrue();
            assertThat(f.metadata.dropPartition(f.table, f.partitionSpec, true, true)).isFalse();
            f.reply(0, 0L, null);
            assertThat(f.exists()).isTrue();
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.processPendingPartitionDrops();
            assertThat(f.channel.requests.get(1).getNotifyBucketsLeaderReqsCount()).isEqualTo(1);
            f.reply(1, 0L);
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
            f.reply(0, 120L);

            if (!commitBeforeAck) {
                f.commitLakeOffset(119);
                assertThat(f.exists()).isTrue();
                f.clock.advanceTime(Duration.ofMinutes(5));
                f.manager.processPendingPartitionDrops();
                f.commitLakeOffset(120);
            }
            assertThat(f.exists()).isFalse();
            assertThat(f.channel.requests).hasSize(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPeriodicCheckRefreshesLakeOffsetsWithoutCommitNotification(boolean failFirstRead)
            throws Exception {
        AtomicBoolean rejectNextRead = new AtomicBoolean(failFirstRead);
        Queue<Runnable> reads = new ArrayDeque<>();
        try (Fixture f =
                new Fixture(
                        1,
                        read -> {
                            if (rejectNextRead.getAndSet(false)) {
                                throw new RejectedExecutionException("Lake read rejected");
                            }
                            reads.add(read);
                        })) {
            f.storeLakeOffset(failFirstRead ? 120 : 119);
            f.begin();
            f.reply(0, 120L);
            if (!failFirstRead) {
                f.completeLakeRead(reads);
                f.storeLakeOffset(120);
            }
            assertThat(reads).isEmpty();
            assertThat(f.registration().isFrozen()).isTrue();

            f.manager.startup();
            f.runScheduledCheckAfter(Duration.ofMinutes(9));
            assertThat(reads).isEmpty();

            f.clock.advanceTime(Duration.ofMinutes(1));
            f.periodic.triggerPeriodicScheduledTasks();
            assertThat(reads).isEmpty();
            f.drain();
            assertThat(reads).hasSize(1);
            // Leave the read in flight across another periodic check.
            f.runScheduledCheckAfter(Duration.ofMinutes(10));
            f.completeLakeRead(reads);
            assertThat(reads).isEmpty();
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testRetriesOnLeaderChangeAndIgnoresOldReplies() throws Exception {
        try (Fixture f = new Fixture()) {
            f.begin();
            f.reply(0, 120L, null);
            f.commitLakeOffset(120);
            // The new epochs invalidate both the acknowledgement and the retry delay.
            f.bumpLeader(0);
            f.bumpLeader(1);
            f.manager.processPendingPartitionDrops();
            assertThat(f.channel.requests).hasSize(2);
            assertThat(f.channel.requests.get(1).getNotifyBucketsLeaderReqsCount()).isEqualTo(2);
            // Re-deliver the first callback after the new epoch's request is pending.
            f.reply(0, 0L, 0L);
            assertThat(f.exists()).isTrue();
            f.manager.processPendingPartitionDrops();
            assertThat(f.channel.requests).hasSize(2);
            // The cached lake offset covers the old leader's boundary only.
            f.reply(1, 125L, 0L);
            assertThat(f.exists()).isTrue();
            f.commitLakeOffset(125);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testRetriesFreezeAfterRpcTimeout() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            f.channel.callbacks.get(0).accept(null, new TimeoutException());
            f.drain();
            assertThat(f.registration().isFrozen()).isTrue();
            f.clock.advanceTime(Duration.ofMinutes(5));
            f.manager.processPendingPartitionDrops();
            f.reply(1, 0L);
            assertThat(f.exists()).isFalse();
        }
    }

    @Test
    void testStaleIdentityCannotFreezeOrDeleteReplacement() throws Exception {
        try (Fixture f = new Fixture(1)) {
            f.begin();
            long replacementId = f.partitionId + 100;
            zk.updatePartitionRegistration(
                    f.path, PARTITION_NAME, new PartitionRegistration(1, replacementId, "/dir", 1));
            assertThat(
                            zk.markPartitionFrozen(
                                    f.path, PARTITION_NAME, new TablePartition(1, f.partitionId)))
                    .isEmpty();
            assertThat(
                            zk.markPartitionFrozen(
                                    f.path, PARTITION_NAME, new TablePartition(2, replacementId)))
                    .isEmpty();
            assertThat(f.registration().isFrozen()).isFalse();

            zk.markPartitionFrozen(f.path, PARTITION_NAME, new TablePartition(1, replacementId));
            f.reply(0, 0L);
            assertThat(f.registration().getPartitionId()).isEqualTo(replacementId);
            assertThat(f.registration().isFrozen()).isTrue();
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
        private final CoordinatorContext context;
        private final TableInfo table;
        private final ResolvedPartitionSpec partitionSpec;
        private final long partitionId;
        private final Executor ioExecutor;
        private final LakeEnabledPartitionDropManager manager;
        private boolean loseFreezeReply;

        private Fixture() throws Exception {
            this(2);
        }

        private Fixture(int buckets) throws Exception {
            this(buckets, Runnable::run);
        }

        private Fixture(int buckets, Executor ioExecutor) throws Exception {
            this.ioExecutor = ioExecutor;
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
                                TablePartition expectedPartition) {
                            Optional<PartitionRegistration> stored =
                                    super.markPartitionFrozen(
                                            tablePath, partitionName, expectedPartition);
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
            partitionSpec =
                    ResolvedPartitionSpec.fromPartitionName(
                            table.getPartitionKeys(), PARTITION_NAME);
            metadata.createPartition(
                    path,
                    1,
                    "/dir",
                    new PartitionAssignment(1, assignment),
                    partitionSpec,
                    false,
                    buckets);
            partitionId = registration().getPartitionId();
            context.putTablePath(1, path);
            context.putTableInfo(table);
            context.putPartition(
                    partitionId,
                    PhysicalTablePath.of(path, PARTITION_NAME),
                    new PartitionInfo(partitionId, partitionSpec, "/dir", buckets));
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
            manager = newManager();
        }

        private LakeEnabledPartitionDropManager newManager() {
            return new LakeEnabledPartitionDropManager(
                    metadata,
                    zk,
                    channel,
                    events::add,
                    context,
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
                    ioExecutor);
        }

        private void begin() {
            manager.requestDrop(path, table.getTableId(), PARTITION_NAME);
            drain();
        }

        private void runScheduledCheckAfter(Duration elapsed) {
            clock.advanceTime(elapsed);
            periodic.triggerPeriodicScheduledTasks();
            drain();
        }

        private void drain() {
            CoordinatorEvent event;
            while ((event = events.poll()) != null) {
                if (event instanceof AccessContextEvent) {
                    ((AccessContextEvent<?>) event).getAccessFunction().apply(context);
                } else if (event instanceof NotifyLeaderAndIsrResponseReceivedEvent) {
                    manager.onResponse((NotifyLeaderAndIsrResponseReceivedEvent) event);
                }
            }
        }

        private void reply(int index, Long... offsets) {
            NotifyLeaderAndIsrResponse response = new NotifyLeaderAndIsrResponse();
            List<PbNotifyLeaderAndIsrReqForBucket> buckets =
                    new ArrayList<>(channel.requests.get(index).getNotifyBucketsLeaderReqsList());
            buckets.sort(Comparator.comparingInt(bucket -> bucket.getTableBucket().getBucketId()));
            assertThat(offsets).hasSize(buckets.size());
            int i = 0;
            for (PbNotifyLeaderAndIsrReqForBucket bucket : buckets) {
                PbNotifyLeaderAndIsrRespForBucket result =
                        response.addNotifyBucketsLeaderResp()
                                .setTableBucket(bucket.getTableBucket());
                Long offset = offsets[i++];
                if (offset != null) {
                    result.setFrozenLogEndOffset(offset);
                }
            }
            channel.callbacks.get(index).accept(response, null);
            drain();
        }

        private void completeLakeRead(Queue<Runnable> reads) {
            reads.remove().run();
            drain();
        }

        private void commitLakeOffset(long offset) throws Exception {
            storeLakeOffset(offset);
            manager.onLakeSnapshotCommit(Collections.singleton(table.getTableId()));
            drain();
        }

        private void storeLakeOffset(long offset) throws Exception {
            TableBucket bucket = new TableBucket(table.getTableId(), partitionId, 0);
            new LakeTableHelper(zk)
                    .registerLakeTableSnapshotV1(
                            table.getTableId(),
                            new LakeTableSnapshot(
                                    offset, Collections.singletonMap(bucket, offset)));
        }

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
            return zk.getPartition(path, PARTITION_NAME).get();
        }

        private boolean exists() throws Exception {
            return zk.getPartition(path, PARTITION_NAME).isPresent();
        }

        @Override
        public void close() throws Exception {
            manager.close();
            channel.close();
        }
    }
}
