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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.checkpoint.OffsetCheckpointFile;
import org.apache.fluss.server.testutils.ServerTestTags;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.testutils.common.CheckedThread;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.log.LogTestUtils.blockRecoveryCheckpoints;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests directory grouping and real log recovery through the follower transition. */
class FollowerRecoveryTest extends ReplicaTestBase {
    private Consumer<Replica> beforeRecovery = ignored -> {};
    private Consumer<Replica> afterRecovery = ignored -> {};

    @Override
    protected void beforeFollowerTruncation(Replica replica) {
        beforeRecovery.accept(replica);
    }

    @Override
    protected void afterFollowerTruncation(Replica replica) {
        afterRecovery.accept(replica);
    }

    @Override
    protected Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        conf.set(ConfigOptions.LOG_REPLICA_FOLLOWER_RECOVERY_ENABLED, true);
        conf.set(ConfigOptions.LOG_FLUSH_OFFSET_CHECKPOINT_INTERVAL, Duration.ofDays(1));
        return conf;
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    @Tag(ServerTestTags.JBOD_MULTI_DIR_TAG)
    void testDirectoryThreadsControlOverlappingRealTruncation(int threadsPerDirectory)
            throws Exception {
        replicaManager.shutdown();
        conf.set(
                ConfigOptions.LOG_REPLICA_FOLLOWER_RECOVERY_THREADS_PER_DATA_DIR,
                threadsPerDirectory);
        replicaManager = buildReplicaManager(testCoordinatorGateway);
        replicaManager.startup();
        List<Replica> replicas = createReplicas(3);
        prepareLogs(replicas);
        File firstDirectory = replicas.get(0).getLogTablet().getDataDir();
        File secondDirectory = replicas.get(1).getLogTablet().getDataDir();
        assertThat(replicas.get(2).getLogTablet().getDataDir()).isEqualTo(firstDirectory);
        assertThat(firstDirectory).isNotEqualTo(secondDirectory);
        CountDownLatch checkpointsStarted = new CountDownLatch(2);
        List<Thread> workers = new CopyOnWriteArrayList<>();
        AtomicInteger completed = new AtomicInteger();
        beforeRecovery = replica -> workers.add(Thread.currentThread());
        afterRecovery = replica -> completed.incrementAndGet();
        CheckedThread coordinator = recoveryThread(replicas);
        try {
            try (AutoCloseable ignored = blockRecoveryCheckpoints(logManager, checkpointsStarted)) {
                coordinator.start();
                assertThat(checkpointsStarted.await(10, TimeUnit.SECONDS)).isTrue();
                // A second worker in the first directory can truncate before acquiring the lock.
                long thirdEndOffset = threadsPerDirectory == 1 ? 20L : 10L;
                waitUntil(
                        () ->
                                replicas.get(0).getLogTablet().localLogEndOffset() == 10
                                        && replicas.get(2).getLogTablet().localLogEndOffset()
                                                == thirdEndOffset,
                        Duration.ofSeconds(10),
                        "Configured directory workers did not overlap real truncation");
                assertThat(replicas.get(1).getLogTablet().localLogEndOffset()).isEqualTo(10);
                assertThat(coordinator.isAlive()).isTrue();
                assertThat(completed.get()).isZero();
                assertThat(workers.stream().distinct().count()).isEqualTo(threadsPerDirectory + 1);
                assertThat(fetcherBucketCount()).isZero();
            }
            coordinator.sync(10000);
            assertThat(completed.get()).isEqualTo(3);
            for (Thread worker : workers) {
                worker.join(10000);
                assertThat(worker.isAlive()).isFalse();
            }
            assertRecoveredLogs(replicas);
        } finally {
            coordinator.join(10000);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Tag(ServerTestTags.JBOD_MULTI_DIR_TAG)
    void testMakeFollowersRecoversRealLogsBeforeCompletion(boolean enabled) throws Exception {
        if (!enabled) {
            useDefaultSerialRecovery();
        }
        List<Replica> replicas = createReplicas(3);
        prepareLogs(replicas);
        Collections.reverse(replicas);
        List<Replica> visited = new ArrayList<>();
        if (!enabled) {
            Thread caller = Thread.currentThread();
            beforeRecovery =
                    replica -> {
                        assertThat(Thread.currentThread()).isSameAs(caller);
                        visited.add(replica);
                    };
        }
        AtomicInteger callbackCount = new AtomicInteger();
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                followerNotifications(replicas, LeaderAndIsr.NO_LEADER, 1),
                result -> {
                    assertThat(result)
                            .hasSize(3)
                            .allSatisfy(
                                    bucket -> assertThat(bucket.getError().isFailure()).isFalse());
                    for (Replica replica : replicas) {
                        assertThat(replica.getLogTablet().localLogEndOffset()).isEqualTo(10);
                    }
                    callbackCount.incrementAndGet();
                });
        assertThat(callbackCount.get()).isEqualTo(1);
        if (!enabled) {
            assertThat(visited).containsExactlyElementsOf(replicas);
        }
        assertRecoveredLogs(replicas);
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    @Tag(ServerTestTags.JBOD_MULTI_DIR_TAG)
    void testFetcherAdmissionAfterRecovery(boolean fail, boolean interrupt) throws Exception {
        List<Replica> replicas = createReplicas(2);
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH, followerNotifications(replicas, 2, 1), ignored -> {});
        assertThat(fetcherBucketCount()).isEqualTo(2);

        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        LogStorageException failure = new LogStorageException("injected recovery failure");
        beforeRecovery =
                replica -> {
                    assertThat(fetcherBucketCount()).isZero();
                    started.countDown();
                    if (replica == replicas.get(1)) {
                        await(release);
                    } else if (fail) {
                        throw failure;
                    }
                };
        AtomicBoolean callback = new AtomicBoolean();
        AtomicBoolean interrupted = new AtomicBoolean();
        CheckedThread coordinator =
                new CheckedThread() {
                    @Override
                    public void go() {
                        try {
                            replicaManager.becomeLeaderOrFollower(
                                    INITIAL_COORDINATOR_EPOCH,
                                    followerNotifications(replicas, 3, 2),
                                    result -> {
                                        assertThat(Thread.currentThread().isInterrupted())
                                                .isFalse();
                                        callback.set(true);
                                    });
                        } finally {
                            interrupted.set(Thread.currentThread().isInterrupted());
                        }
                    }
                };
        coordinator.start();
        try {
            assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
            if (interrupt) {
                coordinator.interrupt();
                waitUntil(
                        () -> !coordinator.isInterrupted(),
                        Duration.ofSeconds(10),
                        "Coordinator did not defer the interrupt while waiting for recovery");
            }
            assertThat(coordinator.isAlive()).isTrue();
            assertThat(callback).isFalse();
            assertThat(fetcherBucketCount()).isZero();
        } finally {
            release.countDown();
            coordinator.join(10000);
        }
        if (fail) {
            assertThatThrownBy(() -> coordinator.sync(10000)).isSameAs(failure);
            assertThat(failure.getSuppressed()).isEmpty();
        } else {
            coordinator.sync(10000);
        }
        assertThat(callback.get()).isEqualTo(!fail);
        assertThat(fetcherBucketCount()).isEqualTo(fail ? 0 : 2);
        assertThat(interrupted.get()).isEqualTo(interrupt);
    }

    @Test
    @Tag(ServerTestTags.JBOD_MULTI_DIR_TAG)
    void testShutdownWaitsForParallelTruncation() throws Exception {
        List<Replica> replicas = createReplicas(2);
        prepareLogs(replicas);
        CountDownLatch checkpoints = new CountDownLatch(2);
        CheckedThread coordinator = recoveryThread(replicas);
        CheckedThread shutdown =
                new CheckedThread() {
                    @Override
                    public void go() throws Exception {
                        replicaManager.shutdown();
                    }
                };
        // Shutdown must wait for the coordinator even if graceful shutdown interrupts it.
        try (AutoCloseable ignored = blockRecoveryCheckpoints(logManager, checkpoints)) {
            coordinator.start();
            assertThat(checkpoints.await(10, TimeUnit.SECONDS)).isTrue();
            coordinator.interrupt();
            shutdown.start();
            waitUntil(
                    () -> {
                        ThreadInfo info =
                                ManagementFactory.getThreadMXBean().getThreadInfo(shutdown.getId());
                        return info != null && info.getLockOwnerId() == coordinator.getId();
                    },
                    Duration.ofSeconds(10),
                    "Shutdown did not wait for the recovery coordinator");
        } finally {
            coordinator.join(10000);
            shutdown.join(10000);
        }
        coordinator.sync(10000);
        shutdown.sync(10000);
        replicaManager = null;
        assertRecoveredLogs(replicas);
    }

    @ParameterizedTest
    @CsvSource({"false,3,1,1", "true,1,2,1", "true,3,1,3"})
    void testInlineRecoveryFailure(
            boolean enabled, int count, int threadsPerDirectory, int expectedAttempts) {
        List<Replica> replicas = createReplicas(count);
        List<Replica> visited = new ArrayList<>();
        Thread caller = Thread.currentThread();
        LogStorageException first = new LogStorageException("first failure");
        LogStorageException next = new LogStorageException("second failure");
        FollowerRecoveryExecutor recovery =
                new FollowerRecoveryExecutor(enabled, threadsPerDirectory);
        assertThatThrownBy(
                        () ->
                                recovery.recover(
                                        replicas,
                                        replica -> {
                                            assertThat(Thread.currentThread()).isSameAs(caller);
                                            visited.add(replica);
                                            if (replica == replicas.get(0)) {
                                                throw first;
                                            }
                                            if (replica == replicas.get(1)) {
                                                throw next;
                                            }
                                        }))
                .isSameAs(first);
        assertThat(visited).containsExactlyElementsOf(replicas.subList(0, expectedAttempts));
        if (expectedAttempts > 1) {
            assertThat(first.getSuppressed()).containsExactly(next);
        }
    }

    private CheckedThread recoveryThread(List<Replica> replicas) {
        return new CheckedThread() {
            @Override
            public void go() {
                replicaManager.becomeLeaderOrFollower(
                        INITIAL_COORDINATOR_EPOCH,
                        followerNotifications(replicas, LeaderAndIsr.NO_LEADER, 1),
                        ignored -> {});
            }
        };
    }

    private void useDefaultSerialRecovery() throws Exception {
        replicaManager.shutdown();
        conf.removeConfig(ConfigOptions.LOG_REPLICA_FOLLOWER_RECOVERY_ENABLED);
        replicaManager = buildReplicaManager(testCoordinatorGateway);
        replicaManager.startup();
    }

    private int fetcherBucketCount() {
        return replicaManager.getReplicaFetcherManager().getBucketCount();
    }

    private List<Replica> createReplicas(int count) {
        List<Replica> replicas = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            makeLogTableAsLeader(i);
            replicas.add(replicaManager.getReplicaOrException(new TableBucket(DATA1_TABLE_ID, i)));
        }
        return replicas;
    }

    private void prepareLogs(List<Replica> replicas) throws Exception {
        for (Replica replica : replicas) {
            replica.appendRecordsToLeader(genMemoryLogRecordsWithWriterId(DATA1, 101, 0, 0), 0);
            replica.appendRecordsToLeader(genMemoryLogRecordsWithWriterId(DATA1, 101, 1, 10), 0);
            LogTablet log = replica.getLogTablet();
            log.flush(true);
            log.updateHighWatermark(10);
            assertThat(log.getRecoveryPoint()).isEqualTo(20);
            assertThat(log.writerStateManager().lastEntry(101).get().lastBatchSequence())
                    .isEqualTo(1);
        }
    }

    private void assertRecoveredLogs(List<Replica> replicas) throws Exception {
        for (Replica replica : replicas) {
            LogTablet log = replica.getLogTablet();
            assertThat(log.localLogEndOffset()).isEqualTo(10);
            assertThat(log.getHighWatermark()).isEqualTo(10);
            assertThat(log.getRecoveryPoint()).isEqualTo(10);
            assertThat(log.writerStateManager().mapEndOffset()).isEqualTo(10);
            assertThat(log.writerStateManager().lastEntry(101).get().lastBatchSequence())
                    .isEqualTo(0);
            assertThat(
                            new OffsetCheckpointFile(
                                            new File(
                                                    log.getDataDir(),
                                                    "recovery-point-offset-checkpoint"))
                                    .read())
                    .containsEntry(replica.getTableBucket(), 10L);
        }
    }

    private List<NotifyLeaderAndIsrData> followerNotifications(
            List<Replica> replicas, int leader, int epochDelta) {
        List<NotifyLeaderAndIsrData> notifications = new ArrayList<>();
        for (Replica replica : replicas) {
            notifications.add(followerNotification(replica.getTableBucket(), leader, epochDelta));
        }
        return notifications;
    }

    private NotifyLeaderAndIsrData followerNotification(
            TableBucket bucket, int leader, int epochDelta) {
        return new NotifyLeaderAndIsrData(
                DATA1_PHYSICAL_TABLE_PATH,
                bucket,
                Arrays.asList(TABLET_SERVER_ID, 2, 3),
                new LeaderAndIsr(
                        leader,
                        INITIAL_LEADER_EPOCH + epochDelta,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        INITIAL_BUCKET_EPOCH + epochDelta),
                TEST_ROUTING_BUCKET_COUNT,
                0L);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
