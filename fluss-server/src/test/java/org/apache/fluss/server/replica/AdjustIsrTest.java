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
import org.apache.fluss.exception.FencedLeaderEpochException;
import org.apache.fluss.exception.IneligibleReplicaException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.zk.data.LeaderAndIsr;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** UT test for adjust isr for tablet server. */
public class AdjustIsrTest extends ReplicaTestBase {

    @Override
    public Configuration getServerConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(3));
        return conf;
    }

    @Test
    void testExpandIsr() throws Exception {
        // replica set is 1,2,3 , isr set is 1.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb, Arrays.asList(1, 2, 3), Collections.singletonList(1), false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1);

        // 1. append one batch to leader.
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));

        // mock follower 2 to fetch data from leader. fetch offset is 10 (which indicate the
        // follower catch up the leader, it will be added into isr list).
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(
                                2,
                                (int)
                                        conf.get(ConfigOptions.LOG_REPLICA_FETCH_MAX_BYTES)
                                                .getBytes())
                        .build(),
                Collections.singletonMap(
                        tb, new FetchReqInfo(tb.getTableId(), 10L, Integer.MAX_VALUE)),
                null,
                result -> {});
        retry(
                Duration.ofSeconds(20),
                () -> {
                    Replica replica1 = replicaManager.getReplicaOrException(tb);
                    assertThat(replica1.getIsr()).containsExactlyInAnyOrder(1, 2);
                });

        // mock follower 3 to fetch data from leader. fetch offset is 10 (which indicate the
        // follower catch up the leader, it will be added into isr list).
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(
                                3,
                                (int)
                                        conf.get(ConfigOptions.LOG_REPLICA_FETCH_MAX_BYTES)
                                                .getBytes())
                        .build(),
                Collections.singletonMap(
                        tb, new FetchReqInfo(tb.getTableId(), 10L, Integer.MAX_VALUE)),
                null,
                result -> {});
        retry(
                Duration.ofSeconds(20),
                () -> {
                    Replica replica1 = replicaManager.getReplicaOrException(tb);
                    assertThat(replica1.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
                });
    }

    @Test
    void testShrinkIsr() throws Exception {
        // replica set is 1,2,3 , isr set is 1,2,3.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3), false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);

        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);

        manualClock.advanceTime(
                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis() + 1,
                TimeUnit.MILLISECONDS);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1);
    }

    @Test
    void testShrinkIsrUsesLatestStateAfterLeaderChange() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        Replica replica = makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, tb);
        NotifyLeaderAndIsrData leaderData =
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH,
                        tb,
                        Arrays.asList(1, 2),
                        new LeaderAndIsr(1, 0, Arrays.asList(1, 2), Collections.emptyList(), 0, 0),
                        3,
                        0L);

        ReentrantReadWriteLock leaderIsrUpdateLock = replica.getLeaderIsrUpdateLock();

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            AtomicReference<Thread> makeLeaderThread = new AtomicReference<>();
            AtomicReference<Thread> advanceClockThread = new AtomicReference<>();
            AtomicReference<Thread> shrinkIsrThread = new AtomicReference<>();

            leaderIsrUpdateLock.writeLock().lock();
            CompletableFuture<Void> makeLeaderFuture;
            CompletableFuture<Void> advanceClockFuture;
            CompletableFuture<Void> shrinkIsrFuture;
            try {
                makeLeaderFuture =
                        CompletableFuture.runAsync(
                                () -> {
                                    makeLeaderThread.set(Thread.currentThread());
                                    try {
                                        replica.makeLeader(leaderData);
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                },
                                executor);
                waitUntilQueued(leaderIsrUpdateLock, makeLeaderThread);

                advanceClockFuture =
                        CompletableFuture.runAsync(
                                () -> {
                                    advanceClockThread.set(Thread.currentThread());
                                    leaderIsrUpdateLock.writeLock().lock();
                                    try {
                                        manualClock.advanceTime(
                                                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME)
                                                                .toMillis()
                                                        + 1,
                                                TimeUnit.MILLISECONDS);
                                    } finally {
                                        leaderIsrUpdateLock.writeLock().unlock();
                                    }
                                },
                                executor);
                waitUntilQueued(leaderIsrUpdateLock, advanceClockThread);

                shrinkIsrFuture =
                        CompletableFuture.runAsync(
                                () -> {
                                    shrinkIsrThread.set(Thread.currentThread());
                                    replica.maybeShrinkIsr();
                                },
                                executor);
                waitUntilQueued(leaderIsrUpdateLock, shrinkIsrThread);
            } finally {
                leaderIsrUpdateLock.writeLock().unlock();
            }

            makeLeaderFuture.get(10, TimeUnit.SECONDS);
            advanceClockFuture.get(10, TimeUnit.SECONDS);
            shrinkIsrFuture.get(10, TimeUnit.SECONDS);
            assertThat(replica.getIsr()).containsExactly(1);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testDoNotShrinkIsrAfterRepeatedNotifyLeaderAndIsr() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        List<Integer> replicas = Arrays.asList(1, 2, 3);
        makeLogTableAsLeader(tb, replicas, replicas, false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);
        long leaderEndOffset = replica.getLocalLogEndOffset();
        fetchFromFollower(tb, 2, leaderEndOffset);
        fetchFromFollower(tb, 3, leaderEndOffset);

        int newBucketEpoch = replica.getBucketEpoch() + 1;
        notifyLeaderAndIsr(replica, replicas, replica.getLeaderEpoch(), newBucketEpoch);
        assertThat(replica.getBucketEpoch()).isEqualTo(newBucketEpoch);

        // Move the leader LEO ahead so isCaughtUp relies on the preserved lastCaughtUpTimeMs.
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
    }

    @Test
    void testPreserveFollowerStateOnLeaderReelection() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        List<Integer> replicas = Arrays.asList(1, 2, 3);
        makeLogTableAsLeader(tb, replicas, replicas, false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);
        long leaderEndOffset = replica.getLocalLogEndOffset();
        fetchFromFollower(tb, 2, leaderEndOffset);
        fetchFromFollower(tb, 3, leaderEndOffset);

        int newLeaderEpoch = replica.getLeaderEpoch() + 1;
        testCoordinatorGateway.setCurrentLeaderEpoch(tb, newLeaderEpoch);
        notifyLeaderAndIsr(replica, replicas, newLeaderEpoch, replica.getBucketEpoch() + 1);
        assertThat(replica.getLeaderEpoch()).isEqualTo(newLeaderEpoch);

        manualClock.advanceTime(
                conf.get(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME).toMillis() + 1,
                TimeUnit.MILLISECONDS);
        replica.maybeShrinkIsr();
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);
    }

    @Test
    void testSubmitShrinkIsrAsLeaderFenced() {
        // replica set is 1,2,3 , isr set is 1,2,3.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3), false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);

        // To mock we prepare an isr shrink in Replica#maybeShrinkIsr();
        IsrState.PendingShrinkIsrState pendingShrinkIsrState =
                replica.prepareIsrShrink(
                        new IsrState.CommittedIsrState(
                                Arrays.asList(1, 2, 3), Collections.emptyList()),
                        Arrays.asList(1, 2),
                        Collections.singletonList(3));

        // Set leader epoch of this bucket in coordinatorServer gateway to 1 to mock leader epoch is
        // fenced.
        testCoordinatorGateway.setCurrentLeaderEpoch(tb, 1);
        assertThatThrownBy(
                        () ->
                                replica.submitAdjustIsr(pendingShrinkIsrState)
                                        .get(1, TimeUnit.MINUTES))
                .rootCause()
                .isInstanceOf(FencedLeaderEpochException.class)
                .hasMessageContaining("request leader epoch is fenced.");
    }

    @Test
    void testSubmitShrinkIsrAsServerAlreadyShutdown() {
        // replica set is 1,2,3 , isr set is 1,2,3.
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb, Arrays.asList(1, 2, 3), Arrays.asList(1, 2, 3), false);

        Replica replica = replicaManager.getReplicaOrException(tb);
        assertThat(replica.getIsr()).containsExactlyInAnyOrder(1, 2, 3);

        // To mock we prepare an isr shrink in Replica#maybeShrinkIsr();
        IsrState.PendingShrinkIsrState pendingShrinkIsrState =
                replica.prepareIsrShrink(
                        new IsrState.CommittedIsrState(
                                Arrays.asList(1, 2, 3), Collections.emptyList()),
                        Arrays.asList(1, 2),
                        Collections.singletonList(3));

        // Set tabletServer-2 as shutdown tabletServers to mock server already shutdown.
        testCoordinatorGateway.setShutdownTabletServers(Collections.singleton(2));
        assertThatThrownBy(
                        () ->
                                replica.submitAdjustIsr(pendingShrinkIsrState)
                                        .get(1, TimeUnit.MINUTES))
                .rootCause()
                .isInstanceOf(IneligibleReplicaException.class)
                .hasMessage(
                        "Rejecting adjustIsr request for table bucket "
                                + "TableBucket{tableId=150001, bucket=1} because it specified ineligible replicas [2] "
                                + "in the new ISR LeaderAndIsr{leader=1, leaderEpoch=0, isr=[1, 2], standbyReplicas=[], coordinatorEpoch=0, bucketEpoch=0}");
    }

    private void fetchFromFollower(TableBucket tb, int followerId, long fetchOffset) {
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(
                                followerId,
                                (int)
                                        conf.get(ConfigOptions.LOG_REPLICA_FETCH_MAX_BYTES)
                                                .getBytes())
                        .build(),
                Collections.singletonMap(
                        tb, new FetchReqInfo(tb.getTableId(), fetchOffset, Integer.MAX_VALUE)),
                null,
                result -> {});
    }

    private static void waitUntilQueued(
            ReentrantReadWriteLock lock, AtomicReference<Thread> threadReference) {
        retry(
                Duration.ofSeconds(10),
                () -> {
                    Thread thread = threadReference.get();
                    assertThat(thread).isNotNull();
                    assertThat(lock.hasQueuedThread(thread)).isTrue();
                });
    }

    private void notifyLeaderAndIsr(
            Replica replica, List<Integer> replicas, int leaderEpoch, int bucketEpoch) {
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                replica.getPhysicalTablePath(),
                                replica.getTableBucket(),
                                replicas,
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        leaderEpoch,
                                        replicas,
                                        Collections.emptyList(),
                                        replica.getCoordinatorEpoch(),
                                        bucketEpoch),
                                3,
                                0L)));
    }
}
