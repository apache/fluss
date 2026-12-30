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

package org.apache.fluss.server.replica.delay;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager.LogReadResult;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.replica.delay.DelayedFetchLog.FetchBucketStatus;
import org.apache.fluss.server.utils.timer.DefaultTimer;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA_1_WITH_KEY_AND_VALUE;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.assertLogRecordsEquals;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link DelayedFetchLog}. */
public class DelayedFetchLogTest extends ReplicaTestBase {

    @Test
    void testIdleFollowerFetchWaitsFullMaxWaitTime() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 3);
        makeFollowerLogLeader(tb, 2);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 5, timers, response::complete);
            assertThat(
                            timers.manager.tryCompleteElseWatch(
                                    op, Collections.singletonList(new DelayedTableBucketKey(tb))))
                    .isFalse();
            timers.advance(5);
            assertThat(response).isNotDone();
            assertThat(timers.manager.numDelayed()).isEqualTo(1);
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            timers.advance(95);
            assertThat(response).isNotDone();
            timers.advance(399);
            assertThat(response).isNotDone();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);

            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes()).isZero();
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore + 1);
        }
    }

    @Test
    void testInitialPartialDataArmsLingerTimerImmediately() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(
                tb,
                Arrays.asList(TABLET_SERVER_ID, 2),
                Arrays.asList(TABLET_SERVER_ID, 2),
                false);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
        long followerExpiresBefore =
                TestingMetricGroups.TABLET_SERVER_METRICS
                        .delayedFetchFromFollowerExpireCount()
                        .getCount();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 5, timers, response::complete);
            assertThat(
                            timers.manager.tryCompleteElseWatch(
                                    op, Collections.singletonList(new DelayedTableBucketKey(tb))))
                    .isFalse();
            assertThat(timers.manager.numDelayed()).isEqualTo(1);
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            timers.advance(4);
            assertThat(response).isNotDone();
            assertThat(timers.manager.numDelayed()).isEqualTo(1);

            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(
                            TestingMetricGroups.TABLET_SERVER_METRICS
                                    .delayedFetchFromFollowerExpireCount()
                                    .getCount())
                    .isEqualTo(followerExpiresBefore);
        }
    }

    @Test
    void testDelayedFirstWriteTransitionsFromMaxWaitToLinger() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 4);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 5, timers, response::complete);
            assertThat(
                            timers.manager.tryCompleteElseWatch(
                                    op, Collections.singletonList(new DelayedTableBucketKey(tb))))
                    .isFalse();

            timers.advance(200);
            assertThat(response).isNotDone();
            assertThat(timers.manager.numDelayed()).isEqualTo(1);
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();

            replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(tb))).isZero();
            assertThat(response).isNotDone();
            assertThat(timers.manager.numDelayed()).isEqualTo(1);
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            timers.advance(4);
            assertThat(response).isNotDone();
            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);
        }
    }

    @Test
    void testTrickleWritesDoNotResetLingerDeadline() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 5);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 5, timers, response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));

            timers.advance(10);
            appendAndWake(tb, records, timers);
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);
            timers.advance(2);
            appendAndWake(tb, records, timers);
            timers.advance(2);
            appendAndWake(tb, records, timers);
            assertThat(response).isNotDone();
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo((long) records.sizeInBytes() * 3);
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
        }
    }

    @Test
    void testAccumulatedBytesReachingMinBytesCompletesBeforeLingerExpires() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 6);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords initial = repeatedData(1);
        MemoryLogRecords added = repeatedDataAtLeast(16384);
        replicaManager.getReplicaOrException(tb).appendRecordsToLeader(initial, 1);
        long followerExpiresBefore = followerExpires();
        AtomicInteger callbackCount = new AtomicInteger();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb,
                            2,
                            16384,
                            500,
                            5,
                            timers,
                            results -> {
                                callbackCount.incrementAndGet();
                                response.complete(results);
                            });
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            timers.advance(2);
            assertThat(appendAndWake(tb, added, timers)).isEqualTo(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(initial.sizeInBytes() + added.sizeInBytes());
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);

            timers.advance(10);
            assertThat(callbackCount).hasValue(1);
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);
        }
    }

    @Test
    void testRemainingMaxWaitCapsLingerDeadline() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 7);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 20, timers, response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));
            timers.advance(490);

            replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(tb))).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();

            timers.advance(9);
            assertThat(response).isNotDone();
            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore + 1);
        }
    }

    @Test
    void testZeroLingerMsCompletesImmediatelyOnFirstBytes() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 8);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 500, 0, timers, response::complete);
            assertThat(
                            timers.manager.tryCompleteElseWatch(
                                    op, Collections.singletonList(new DelayedTableBucketKey(tb))))
                    .isFalse();
            timers.advance(50);
            assertThat(response).isNotDone();

            replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(tb)))
                    .isEqualTo(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);
        }

        TableBucket initialDataBucket = new TableBucket(DATA1_TABLE_ID, 9);
        makeFollowerLogLeader(initialDataBucket, 2);
        replicaManager.getReplicaOrException(initialDataBucket).appendRecordsToLeader(records, 1);
        int delayedBefore = replicaManager.getDelayedFetchLogManager().numDelayed();
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> immediate =
                new CompletableFuture<>();
        FetchParams immediateParams =
                new FetchParamsBuilder(2, 1024 * 1024)
                        .withMinFetchBytes(16384)
                        .withMaxWaitMs(500)
                        .withLingerMs(0)
                        .build();
        replicaManager.fetchLogRecords(
                immediateParams,
                Collections.singletonMap(
                        initialDataBucket,
                        new FetchReqInfo(initialDataBucket.getTableId(), 0L, Integer.MAX_VALUE)),
                null,
                immediate::complete);
        assertThat(immediate).isDone();
        assertThat(immediate.get().get(initialDataBucket).recordsOrEmpty().sizeInBytes())
                .isEqualTo(records.sizeInBytes());
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isEqualTo(delayedBefore);
    }

    @Test
    void testLingerGreaterThanOrEqualMaxWaitClampedToMaxWait() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 10);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createLingeringDelayedFetchLog(
                            tb, 2, 16384, 50, 200, timers, response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();

            timers.advance(49);
            assertThat(response).isNotDone();
            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore + 1);
        }
    }

    @Test
    void testClientFetchIsolationIgnoresFollowerLinger() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 11);
        makeLogTableAsLeader(tb.getBucket());
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        long followerExpiresBefore = followerExpires();
        long clientExpiresBefore = clientExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            FetchParams params =
                    new FetchParamsBuilder(-1, 1024 * 1024)
                            .withMinFetchBytes(16384)
                            .withMaxWaitMs(500)
                            .build();
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(
                            params,
                            Collections.singletonMap(tb, localEmptyStatus(tb, Integer.MAX_VALUE)),
                            FetchParams.DEFAULT_LINGER_MS,
                            timers,
                            response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));
            timers.advance(10);
            replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(tb))).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();

            timers.advance(5);
            assertThat(response).isNotDone();
            timers.advance(85);
            assertThat(response).isNotDone();
            timers.advance(399);
            assertThat(response).isNotDone();
            assertThat(clientExpires()).isEqualTo(clientExpiresBefore);
            timers.advance(1);
            assertThat(response).isDone();
            assertThat(response.get().get(tb).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(records.sizeInBytes());
            assertThat(clientExpires()).isEqualTo(clientExpiresBefore + 1);
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);
        }
    }

    @Test
    void testMultiBucketRefetchPreservesFullMaxBytesAndMinOneMessage() throws Exception {
        TableBucket b0 = new TableBucket(DATA1_TABLE_ID, 12);
        TableBucket b1 = new TableBucket(DATA1_TABLE_ID, 13);
        TableBucket b2 = new TableBucket(DATA1_TABLE_ID, 14);
        for (TableBucket tb : Arrays.asList(b0, b1, b2)) {
            makeFollowerLogLeader(tb, 2);
        }
        MemoryLogRecords initialB0 = repeatedData(1);
        MemoryLogRecords addB0 =
                repeatedDataBetween(3 * 1024 - initialB0.sizeInBytes(), 4096 - initialB0.sizeInBytes());
        MemoryLogRecords addB1 = repeatedDataBetween(3 * 1024, 4096);
        replicaManager.getReplicaOrException(b0).appendRecordsToLeader(initialB0, 1);
        FetchParams params =
                new FetchParamsBuilder(2, 8 * 1024)
                        .withMinFetchBytes(6 * 1024)
                        .withMaxWaitMs(500)
                        .withLingerMs(5)
                        .build();
        Map<TableBucket, FetchReqInfo> fetches = new LinkedHashMap<>();
        for (TableBucket tb : Arrays.asList(b0, b1, b2)) {
            fetches.put(tb, new FetchReqInfo(tb.getTableId(), 0L, 4 * 1024));
        }
        Map<TableBucket, LogReadResult> initialRead =
                replicaManager.readFromLog(params, fetches, null);

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            Map<TableBucket, FetchBucketStatus> statuses = new LinkedHashMap<>();
            for (Map.Entry<TableBucket, LogReadResult> entry : initialRead.entrySet()) {
                statuses.put(
                        entry.getKey(),
                        new FetchBucketStatus(
                                fetches.get(entry.getKey()),
                                entry.getValue().getLogOffsetMetadata(),
                                entry.getValue().getFetchLogResultForBucket()));
            }
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(params, statuses, 5, timers, response::complete);
            timers.manager.tryCompleteElseWatch(
                    op,
                    statuses.keySet().stream()
                            .map(DelayedTableBucketKey::new)
                            .collect(java.util.stream.Collectors.toList()));
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            timers.advance(1);
            replicaManager.getReplicaOrException(b0).appendRecordsToLeader(addB0, 1);
            replicaManager.getReplicaOrException(b1).appendRecordsToLeader(addB1, 1);
            timers.manager.checkAndComplete(new DelayedTableBucketKey(b0));
            assertThat(response).isNotDone();
            timers.manager.checkAndComplete(new DelayedTableBucketKey(b1));
            assertThat(response).isDone();
            assertThat(response.get().get(b0).succeeded()).isTrue();
            assertThat(response.get().get(b1).succeeded()).isTrue();
            assertThat(response.get().get(b0).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(initialB0.sizeInBytes() + addB0.sizeInBytes());
            assertThat(response.get().get(b1).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(addB1.sizeInBytes());
        }

        TableBucket oversized = new TableBucket(DATA1_TABLE_ID, 15);
        makeFollowerLogLeader(oversized, 2);
        MemoryLogRecords bigBatch = repeatedDataAtLeast(1024);
        assertThat(bigBatch.sizeInBytes()).isGreaterThan(256);
        replicaManager.getReplicaOrException(oversized).appendRecordsToLeader(bigBatch, 1);
        FetchParams oversizedParams =
                new FetchParamsBuilder(2, 8 * 1024)
                        .withMinFetchBytes(16384)
                        .withMaxWaitMs(500)
                        .withLingerMs(5)
                        .build();
        Map<TableBucket, FetchReqInfo> oversizedFetches =
                Collections.singletonMap(
                        oversized, new FetchReqInfo(oversized.getTableId(), 0L, 256));
        Map<TableBucket, LogReadResult> oversizedRead =
                replicaManager.readFromLog(oversizedParams, oversizedFetches, null);
        assertThat(oversizedRead.get(oversized).getFetchLogResultForBucket().succeeded())
                .isTrue();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(
                            oversizedParams,
                            Collections.singletonMap(
                                    oversized,
                                    new FetchBucketStatus(
                                            oversizedFetches.get(oversized),
                                            oversizedRead.get(oversized).getLogOffsetMetadata(),
                                            oversizedRead
                                                    .get(oversized)
                                                    .getFetchLogResultForBucket())),
                            5,
                            timers,
                            response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(oversized)));
            timers.advance(5);
            assertThat(response).isDone();
            FetchLogResultForBucket result = response.get().get(oversized);
            assertThat(result.succeeded()).isTrue();
            assertThat(result.recordsOrEmpty().sizeInBytes())
                    .isEqualTo(bigBatch.sizeInBytes());
        }
    }

    @Test
    void testMetricsSingleCountOnDelayedPartialFetch() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 16);
        makeFollowerLogLeader(tb, 2);
        MemoryLogRecords initial = repeatedData(4);
        MemoryLogRecords added = repeatedData(7);
        replicaManager.getReplicaOrException(tb).appendRecordsToLeader(initial, 1);
        Replica replica = replicaManager.getReplicaOrException(tb);
        long requestsBefore = replica.tableMetrics().totalFetchLogRequests().getCount();
        long bytesOutBefore =
                replicaManager.getServerMetricGroup().replicationBytesOut().getCount();
        FetchParams params =
                new FetchParamsBuilder(2, 1024 * 1024)
                        .withMinFetchBytes(16384)
                        .withMaxWaitMs(500)
                        .withLingerMs(5)
                        .build();
        FetchReqInfo reqInfo = new FetchReqInfo(tb.getTableId(), 0L, Integer.MAX_VALUE);
        Map<TableBucket, LogReadResult> initialRead =
                replicaManager.readFromLog(params, Collections.singletonMap(tb, reqInfo), null);
        assertThat(replica.tableMetrics().totalFetchLogRequests().getCount())
                .isEqualTo(requestsBefore + 1);
        assertThat(replicaManager.getServerMetricGroup().replicationBytesOut().getCount())
                .isEqualTo(bytesOutBefore);

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(
                            params,
                            Collections.singletonMap(
                                    tb,
                                    new FetchBucketStatus(
                                            reqInfo,
                                            initialRead.get(tb).getLogOffsetMetadata(),
                                            initialRead.get(tb).getFetchLogResultForBucket())),
                            5,
                            timers,
                            response::complete);
            timers.manager.tryCompleteElseWatch(
                    op, Collections.singletonList(new DelayedTableBucketKey(tb)));
            timers.advance(2);
            replicaManager.getReplicaOrException(tb).appendRecordsToLeader(added, 1);
            timers.manager.checkAndComplete(new DelayedTableBucketKey(tb));
            timers.advance(3);
            assertThat(response).isDone();
            int returnedBytes = response.get().get(tb).recordsOrEmpty().sizeInBytes();
            assertThat(returnedBytes).isEqualTo(initial.sizeInBytes() + added.sizeInBytes());
            assertThat(replica.tableMetrics().totalFetchLogRequests().getCount())
                    .isEqualTo(requestsBefore + 1);
            assertThat(replicaManager.getServerMetricGroup().replicationBytesOut().getCount())
                    .isEqualTo(bytesOutBefore + returnedBytes);
        }
    }

    @Test
    void testKeyAwareWakeupAcrossManyBucketsAndCaseCImmediateBypass() throws Exception {
        List<TableBucket> buckets = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            TableBucket tb = new TableBucket(DATA1_TABLE_ID, 100 + i);
            makeFollowerLogLeader(tb, 2);
            buckets.add(tb);
        }
        MemoryLogRecords partial = repeatedData(2);
        MemoryLogRecords enough = repeatedDataAtLeast(16384);
        long followerExpiresBefore = followerExpires();

        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            FetchParams params =
                    new FetchParamsBuilder(2, 1024 * 1024)
                            .withMinFetchBytes(16384)
                            .withMaxWaitMs(500)
                            .withLingerMs(5)
                            .build();
            Map<TableBucket, FetchBucketStatus> statuses = new LinkedHashMap<>();
            for (TableBucket tb : buckets) {
                statuses.put(tb, localEmptyStatus(tb, Integer.MAX_VALUE));
            }
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(params, statuses, 5, timers, response::complete);
            timers.manager.tryCompleteElseWatch(
                    op,
                    buckets.stream()
                            .map(DelayedTableBucketKey::new)
                            .collect(java.util.stream.Collectors.toList()));
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();

            TableBucket first = buckets.get(0);
            replicaManager.getReplicaOrException(first).appendRecordsToLeader(partial, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(first)))
                    .isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isEqualTo(1);

            // Keyed wakeup for an unwatched bucket is a no-op.
            TableBucket unwatched = new TableBucket(DATA1_TABLE_ID, 999);
            assertThat(op.tryComplete(new DelayedTableBucketKey(unwatched))).isFalse();
            assertThat(response).isNotDone();

            TableBucket second = buckets.get(1);
            replicaManager.getReplicaOrException(second).appendRecordsToLeader(enough, 1);
            assertThat(timers.manager.checkAndComplete(new DelayedTableBucketKey(second)))
                    .isEqualTo(1);
            assertThat(response).isDone();
            assertThat(response.get().get(first).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(partial.sizeInBytes());
            assertThat(response.get().get(second).recordsOrEmpty().sizeInBytes())
                    .isEqualTo(enough.sizeInBytes());
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
            assertThat(followerExpires()).isEqualTo(followerExpiresBefore);
        }

        TableBucket unknown = new TableBucket(DATA1_TABLE_ID, 998);
        try (ManualFetchTimers timers = new ManualFetchTimers()) {
            FetchParams params =
                    new FetchParamsBuilder(2, 1024 * 1024)
                            .withMinFetchBytes(16384)
                            .withMaxWaitMs(500)
                            .withLingerMs(5)
                            .build();
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                    new CompletableFuture<>();
            DelayedFetchLog op =
                    createDelayedFetchLog(
                            params,
                            Collections.singletonMap(
                                    unknown, localEmptyStatus(unknown, Integer.MAX_VALUE)),
                            5,
                            timers,
                            response::complete);
            assertThat(
                            timers.manager.tryCompleteElseWatch(
                                    op,
                                    Collections.singletonList(
                                            new DelayedTableBucketKey(unknown))))
                    .isTrue();
            assertThat(response).isDone();
            assertThat(timers.manager.numDelayed()).isZero();
            assertThat(timers.lingerTimer.numPendingTasks()).isZero();
        }
    }

    @Test
    void testRefetchRespectsBucketOrderWithSmallBudget() throws Exception {
        TableBucket first = new TableBucket(DATA1_TABLE_ID, 0);
        TableBucket second = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(first.getBucket());
        makeLogTableAsLeader(second.getBucket());

        Map<TableBucket, FetchReqInfo> fetches = new LinkedHashMap<>();
        fetches.put(first, new FetchReqInfo(first.getTableId(), 0L, Integer.MAX_VALUE));
        fetches.put(second, new FetchReqInfo(second.getTableId(), 0L, Integer.MAX_VALUE));
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(-1, 1)
                        .withMinFetchBytes(1)
                        .withMaxWaitMs(Duration.ofMinutes(3).toMillis())
                        .build(),
                fetches,
                null,
                response::complete);
        DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager =
                replicaManager.getDelayedFetchLogManager();
        assertThat(delayedFetchLogManager.numDelayed()).isEqualTo(1);

        replicaManager
                .getReplicaOrException(first)
                .appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replicaManager
                .getReplicaOrException(second)
                .appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        assertThat(delayedFetchLogManager.checkAndComplete(new DelayedTableBucketKey(first)))
                .isEqualTo(1);

        assertThat(response.get().get(first).recordsOrEmpty().sizeInBytes()).isPositive();
        assertThat(response.get().get(second).recordsOrEmpty().sizeInBytes()).isZero();
    }

    @Test
    void testCompleteDelayedFetchLog() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());

        FetchLogResultForBucket preFetchResultForBucket =
                FetchLogResultForBucket.records(tb, MemoryLogRecords.EMPTY, 0L, -1L, -1L);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> delayedResponse =
                new CompletableFuture<>();
        DelayedFetchLog delayedFetchLog =
                createDelayedFetchLogRequest(
                        tb,
                        100,
                        Duration.ofMinutes(3).toMillis(), // max wait ms large enough.
                        new FetchBucketStatus(
                                new FetchReqInfo(150001L, 0L, Integer.MAX_VALUE),
                                new LogOffsetMetadata(0L, 0L, 0),
                                preFetchResultForBucket),
                        delayedResponse::complete);

        DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager =
                replicaManager.getDelayedFetchLogManager();
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tb);
        boolean completed =
                delayedFetchLogManager.tryCompleteElseWatch(
                        delayedFetchLog, Collections.singletonList(delayedTableBucketKey));
        assertThat(completed).isFalse();
        assertThat(delayedFetchLogManager.numDelayed()).isEqualTo(1);
        assertThat(delayedFetchLogManager.watched()).isEqualTo(1);

        int numComplete = delayedFetchLogManager.checkAndComplete(delayedTableBucketKey);
        assertThat(numComplete).isEqualTo(0);
        assertThat(delayedFetchLogManager.numDelayed()).isEqualTo(1);
        assertThat(delayedFetchLogManager.watched()).isEqualTo(1);

        // Appending data completes the fetch without an additional completion trigger.
        assertThat(delayedResponse.isDone()).isFalse();
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                -1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));
        assertThat(delayedResponse.isDone()).isTrue();
        assertThat(delayedFetchLogManager.numDelayed()).isEqualTo(0);
        assertThat(delayedFetchLogManager.watched()).isEqualTo(0);

        Map<TableBucket, FetchLogResultForBucket> result = delayedResponse.get();
        assertThat(result.containsKey(tb)).isTrue();
        FetchLogResultForBucket resultForBucket = result.get(tb);
        assertThat(resultForBucket.getHighWatermark()).isEqualTo(10L);
        assertLogRecordsEquals(DATA1_ROW_TYPE, resultForBucket.records(), DATA1);
    }

    @Test
    void testSuccessfulBucketCompletesWhenAnotherBucketAppendFails() throws Exception {
        TableBucket successfulBucket = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket failedBucket = new TableBucket(DATA1_TABLE_ID, 2);
        makeLogTableAsLeader(successfulBucket.getBucket());
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> delayedResponse =
                watchDelayedFetch(successfulBucket);

        Map<TableBucket, MemoryLogRecords> entries = new HashMap<>();
        entries.put(successfulBucket, genMemoryLogRecordsByObject(DATA1));
        entries.put(failedBucket, genMemoryLogRecordsByObject(DATA1));
        CompletableFuture<List<ProduceLogResultForBucket>> produceResponse =
                new CompletableFuture<>();

        replicaManager.appendRecordsToLog(20000, 1, entries, null, produceResponse::complete);

        List<ProduceLogResultForBucket> produceResults = produceResponse.get();
        assertThat(produceResults).hasSize(2);
        assertThat(produceResults)
                .filteredOn(result -> result.getTableBucket().equals(successfulBucket))
                .hasSize(1)
                .allSatisfy(result -> assertThat(result.succeeded()).isTrue());
        assertThat(produceResults)
                .filteredOn(result -> result.getTableBucket().equals(failedBucket))
                .hasSize(1)
                .allSatisfy(result -> assertThat(result.failed()).isTrue());
        assertThat(delayedResponse).isDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isZero();
    }

    @Test
    void testAppendCompletesDelayedFetchesForMultipleBuckets() throws Exception {
        TableBucket firstBucket = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket secondBucket = new TableBucket(DATA1_TABLE_ID, 2);
        makeLogTableAsLeader(firstBucket.getBucket());
        makeLogTableAsLeader(secondBucket.getBucket());
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> firstResponse =
                watchDelayedFetch(firstBucket);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> secondResponse =
                watchDelayedFetch(secondBucket);

        Map<TableBucket, MemoryLogRecords> entries = new HashMap<>();
        entries.put(firstBucket, genMemoryLogRecordsByObject(DATA1));
        entries.put(secondBucket, genMemoryLogRecordsByObject(DATA1));
        CompletableFuture<List<ProduceLogResultForBucket>> produceResponse =
                new CompletableFuture<>();

        replicaManager.appendRecordsToLog(20000, 1, entries, null, produceResponse::complete);

        assertThat(produceResponse.get())
                .hasSize(2)
                .allSatisfy(result -> assertThat(result.succeeded()).isTrue());
        assertThat(firstResponse).isDone();
        assertThat(secondResponse).isDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isZero();
    }

    @Test
    void testDelayedFollowerFetchesWithAllAcks() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID, 1);
        int firstFollowerId = 2;
        int secondFollowerId = 3;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, firstFollowerId, secondFollowerId);
        makeLogTableAsLeader(tableBucket, replicas, replicas, false);
        Replica leader = replicaManager.getReplicaOrException(tableBucket);
        long logEndOffset = DATA1.size();

        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> firstFollowerFetch =
                fetchLog(tableBucket, firstFollowerId, 0L, 1);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> secondFollowerFetch =
                fetchLog(tableBucket, secondFollowerId, 0L, 1);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> consumerFetch =
                fetchLog(tableBucket, -1, 0L, 1);
        assertThat(firstFollowerFetch).isNotDone();
        assertThat(secondFollowerFetch).isNotDone();
        assertThat(consumerFetch).isNotDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isEqualTo(3);

        CompletableFuture<List<ProduceLogResultForBucket>> produceResponse =
                new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                (int) Duration.ofMinutes(3).toMillis(),
                -1,
                Collections.singletonMap(tableBucket, genMemoryLogRecordsByObject(DATA1)),
                null,
                produceResponse::complete);

        assertThat(leader.getLogTablet().localLogEndOffset()).isEqualTo(logEndOffset);
        assertThat(leader.getLogHighWatermark()).isZero();
        assertThat(produceResponse).isNotDone();
        assertThat(consumerFetch).isNotDone();
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isOne();

        // Followers read up to LEO, while the consumer and acks=all produce must wait for HW.
        assertFetchedRecords(firstFollowerFetch, tableBucket, 0L);
        assertFetchedRecords(secondFollowerFetch, tableBucket, 0L);
        assertThat(leader.getLogHighWatermark()).isZero();
        assertThat(produceResponse).isNotDone();
        assertThat(consumerFetch).isNotDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isOne();

        // Fetching from the new LEO acknowledges the records returned by the previous fetch.
        acknowledgeFetchedRecords(tableBucket, firstFollowerId, logEndOffset);
        assertThat(leader.getLogHighWatermark()).isZero();
        assertThat(produceResponse).isNotDone();
        assertThat(consumerFetch).isNotDone();

        acknowledgeFetchedRecords(tableBucket, secondFollowerId, logEndOffset);
        assertThat(leader.getLogHighWatermark()).isEqualTo(logEndOffset);
        assertThat(produceResponse).isDone();
        assertThat(produceResponse.join())
                .containsExactly(new ProduceLogResultForBucket(tableBucket, 0L, logEndOffset));
        assertFetchedRecords(consumerFetch, tableBucket, logEndOffset);
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isZero();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isZero();
    }

    @Test
    void testFetchCompletionFailureDoesNotFailProduceOrOtherBuckets() throws Exception {
        TableBucket firstBucket = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket secondBucket = new TableBucket(DATA1_TABLE_ID, 2);
        int followerId = 2;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, followerId);
        Map<TableBucket, MemoryLogRecords> entries = new HashMap<>();
        Map<TableBucket, FetchLogResultForBucket> fetchResults = new HashMap<>();
        AtomicInteger completedFetches = new AtomicInteger();
        AtomicInteger pendingWritesAtFirstFetch = new AtomicInteger(-1);
        for (TableBucket tableBucket : Arrays.asList(firstBucket, secondBucket)) {
            makeLogTableAsLeader(tableBucket, replicas, replicas, false);
            entries.put(tableBucket, genMemoryLogRecordsByObject(DATA1));
            fetchLog(
                    tableBucket,
                    followerId,
                    0L,
                    1,
                    results -> {
                        fetchResults.putAll(results);
                        // Fail the first callback regardless of bucket iteration order.
                        if (completedFetches.getAndIncrement() == 0) {
                            pendingWritesAtFirstFetch.set(
                                    replicaManager.getDelayedWriteManager().numDelayed());
                            throw new IllegalStateException("Expected fetch callback failure");
                        }
                    });
        }
        assertThat(completedFetches).hasValue(0);
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isEqualTo(2);
        CompletableFuture<List<ProduceLogResultForBucket>> produceResponse =
                new CompletableFuture<>();

        replicaManager.appendRecordsToLog(
                (int) Duration.ofMinutes(3).toMillis(),
                -1,
                entries,
                null,
                produceResponse::complete);

        assertThat(completedFetches).hasValue(2);
        assertThat(pendingWritesAtFirstFetch).hasValue(1);
        assertThat(fetchResults).containsOnlyKeys(firstBucket, secondBucket);
        for (FetchLogResultForBucket result : fetchResults.values()) {
            assertThat(result.succeeded()).isTrue();
            assertThat(result.getHighWatermark()).isZero();
            assertLogRecordsEquals(DATA1_ROW_TYPE, result.records(), DATA1);
        }
        assertThat(produceResponse).isNotDone();
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isOne();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isZero();

        acknowledgeFetchedRecords(firstBucket, followerId, DATA1.size());
        assertThat(produceResponse).isNotDone();
        acknowledgeFetchedRecords(secondBucket, followerId, DATA1.size());
        assertThat(produceResponse).isDone();
        assertThat(produceResponse.join())
                .containsExactlyInAnyOrder(
                        new ProduceLogResultForBucket(firstBucket, 0L, DATA1.size()),
                        new ProduceLogResultForBucket(secondBucket, 0L, DATA1.size()));
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isZero();
    }

    @Test
    void testKvPutCompletesDelayedFetches() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        int followerId = 2;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, followerId);
        makeKvTableAsLeader(
                tableBucket, DATA1_TABLE_PATH_PK, replicas, replicas, INITIAL_LEADER_EPOCH, false);
        Replica leader = replicaManager.getReplicaOrException(tableBucket);

        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> followerFetch =
                fetchLog(tableBucket, followerId, 0L, 1);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> consumerFetch =
                fetchLog(tableBucket, -1, 0L, 1);
        assertThat(followerFetch).isNotDone();
        assertThat(consumerFetch).isNotDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isEqualTo(2);

        CompletableFuture<List<PutKvResultForBucket>> putResponse = new CompletableFuture<>();
        replicaManager.putRecordsToKv(
                (int) Duration.ofMinutes(3).toMillis(),
                -1,
                Collections.singletonMap(tableBucket, genKvRecordBatch(DATA_1_WITH_KEY_AND_VALUE)),
                null,
                MergeMode.DEFAULT,
                ApiKeys.PUT_KV.highestSupportedVersion,
                putResponse::complete);

        // The cdc log appended by the put wakes the follower fetch without waiting for max wait.
        long logEndOffset = leader.getLocalLogEndOffset();
        assertThat(logEndOffset).isPositive();
        assertThat(followerFetch).isDone();
        FetchLogResultForBucket followerResult = followerFetch.join().get(tableBucket);
        assertThat(followerResult.succeeded()).isTrue();
        assertThat(followerResult.records().sizeInBytes()).isPositive();
        assertThat(putResponse).isNotDone();
        assertThat(consumerFetch).isNotDone();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isOne();

        // For KV tables the high watermark only advances after the asynchronous KV flush, which
        // then completes the delayed write and the consumer fetch.
        acknowledgeFetchedRecords(tableBucket, followerId, logEndOffset);
        retry(
                Duration.ofMinutes(1),
                () -> {
                    assertThat(leader.getLogHighWatermark()).isEqualTo(logEndOffset);
                    assertThat(putResponse).isDone();
                    assertThat(consumerFetch).isDone();
                });
        assertThat(putResponse.join())
                .containsExactly(new PutKvResultForBucket(tableBucket, logEndOffset));
        assertThat(consumerFetch.join().get(tableBucket).getHighWatermark())
                .isEqualTo(logEndOffset);
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isZero();
        assertThat(replicaManager.getDelayedFetchLogManager().numDelayed()).isZero();
    }

    @Test
    void testDelayFetchLogTimeout() {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());

        FetchLogResultForBucket preFetchResultForBucket =
                FetchLogResultForBucket.records(tb, MemoryLogRecords.EMPTY, 0L, -1L, -1L);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> delayedResponse =
                new CompletableFuture<>();
        DelayedFetchLog delayedFetchLog =
                createDelayedFetchLogRequest(
                        tb,
                        100,
                        1000, // wait time is small enough.
                        new FetchBucketStatus(
                                new FetchReqInfo(150001L, 0L, Integer.MAX_VALUE),
                                new LogOffsetMetadata(0L, 0L, 0),
                                preFetchResultForBucket),
                        delayedResponse::complete);

        DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager =
                replicaManager.getDelayedFetchLogManager();
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tb);
        boolean completed =
                delayedFetchLogManager.tryCompleteElseWatch(
                        delayedFetchLog, Collections.singletonList(delayedTableBucketKey));
        assertThat(completed).isFalse();
        retry(
                Duration.ofMinutes(1),
                () -> {
                    delayedFetchLogManager.checkAndComplete(delayedTableBucketKey);
                    assertThat(delayedFetchLogManager.numDelayed()).isEqualTo(0);
                    assertThat(delayedFetchLogManager.watched()).isEqualTo(0);

                    assertThat(delayedResponse.isDone()).isTrue();
                    Map<TableBucket, FetchLogResultForBucket> result = delayedResponse.get();
                    assertThat(result.containsKey(tb)).isTrue();
                    FetchLogResultForBucket resultForBucket = result.get(tb);
                    assertThat(resultForBucket.getHighWatermark()).isEqualTo(0L);
                    assertThat(resultForBucket.recordsOrEmpty()).isEqualTo(MemoryLogRecords.EMPTY);
                });
    }

    private void makeFollowerLogLeader(TableBucket tb, int followerId) {
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, followerId);
        makeLogTableAsLeader(tb, replicas, replicas, false);
    }

    private long followerExpires() {
        return TestingMetricGroups.TABLET_SERVER_METRICS
                .delayedFetchFromFollowerExpireCount()
                .getCount();
    }

    private long clientExpires() {
        return TestingMetricGroups.TABLET_SERVER_METRICS
                .delayedFetchFromClientExpireCount()
                .getCount();
    }

    private static FetchBucketStatus localEmptyStatus(TableBucket tb, int maxBytes) {
        return new FetchBucketStatus(
                new FetchReqInfo(tb.getTableId(), 0L, maxBytes),
                new LogOffsetMetadata(0L, 0L, 0),
                FetchLogResultForBucket.records(tb, MemoryLogRecords.EMPTY, 0L, -1L, -1L));
    }

    private DelayedFetchLog createDelayedFetchLog(
            FetchParams params,
            Map<TableBucket, FetchBucketStatus> statuses,
            long lingerMs,
            ManualFetchTimers timers,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        return new DelayedFetchLog(
                params,
                replicaManager,
                statuses,
                responseCallback,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                null,
                lingerMs,
                timers.lingerTimer);
    }

    private int appendAndWake(
            TableBucket tb, MemoryLogRecords records, ManualFetchTimers timers)
            throws Exception {
        replicaManager.getReplicaOrException(tb).appendRecordsToLeader(records, 1);
        return timers.manager.checkAndComplete(new DelayedTableBucketKey(tb));
    }

    private static MemoryLogRecords repeatedData(int copies) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (int i = 0; i < copies; i++) {
            rows.addAll(DATA1);
        }
        return genMemoryLogRecordsByObject(rows);
    }

    private static MemoryLogRecords repeatedDataBetween(int minBytes, int maxBytes)
            throws Exception {
        MemoryLogRecords best = null;
        for (int copies = 1; ; copies++) {
            MemoryLogRecords records = repeatedData(copies);
            if (records.sizeInBytes() > maxBytes) {
                return best;
            }
            if (records.sizeInBytes() >= minBytes) {
                return records;
            }
            best = records;
        }
    }

    private static MemoryLogRecords repeatedDataAtLeast(int minBytes) throws Exception {
        int copies = 1;
        while (true) {
            MemoryLogRecords records = repeatedData(copies);
            if (records.sizeInBytes() >= minBytes) {
                return records;
            }
            copies *= 2;
        }
    }

    private DelayedFetchLog createLingeringDelayedFetchLog(
            TableBucket tb,
            int replicaId,
            int minFetchBytes,
            long maxWaitMs,
            long lingerMs,
            ManualFetchTimers timers,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        FetchParams params =
                new FetchParamsBuilder(replicaId, 1024 * 1024)
                        .withMinFetchBytes(minFetchBytes)
                        .withMaxWaitMs(maxWaitMs)
                        .withLingerMs(lingerMs)
                        .build();
        FetchBucketStatus status =
                new FetchBucketStatus(
                        new FetchReqInfo(tb.getTableId(), 0L, Integer.MAX_VALUE),
                        new LogOffsetMetadata(0L, 0L, 0),
                        FetchLogResultForBucket.records(
                                tb, MemoryLogRecords.EMPTY, 0L, -1L, -1L));
        return new DelayedFetchLog(
                params,
                replicaManager,
                Collections.singletonMap(tb, status),
                responseCallback,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                null,
                lingerMs,
                timers.lingerTimer);
    }

    private static final class ManualFetchTimers implements AutoCloseable {
        private final ManualClock clock = new ManualClock(1_000_000L);
        private final DefaultTimer maxWaitTimer =
                new DefaultTimer("test-max-wait", 1, 20, clock, Runnable::run);
        private final DefaultTimer lingerUnderlying =
                new DefaultTimer("test-linger", 1, 20, clock, Runnable::run);
        private final DelayedFetchLingerTimer lingerTimer =
                new DelayedFetchLingerTimer(lingerUnderlying, clock, false);
        private final DelayedOperationManager<DelayedFetchLog> manager =
                new DelayedOperationManager<>("test-fetch", 0, 1000, maxWaitTimer, false);

        private void advance(long millis) throws InterruptedException {
            for (long i = 0; i < millis; i++) {
                clock.advanceTime(1, TimeUnit.MILLISECONDS);
                maxWaitTimer.advanceClock(0);
                lingerUnderlying.advanceClock(0);
            }
        }

        @Override
        public void close() {
            manager.shutdown();
            lingerTimer.shutdown();
            maxWaitTimer.shutdown();
            lingerUnderlying.shutdown();
        }
    }

    private CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> fetchLog(
            TableBucket tableBucket, int replicaId, long fetchOffset, int minFetchBytes) {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                new CompletableFuture<>();
        fetchLog(tableBucket, replicaId, fetchOffset, minFetchBytes, response::complete);
        return response;
    }

    private void fetchLog(
            TableBucket tableBucket,
            int replicaId,
            long fetchOffset,
            int minFetchBytes,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(replicaId, Integer.MAX_VALUE)
                        .withMinFetchBytes(minFetchBytes)
                        .withMaxWaitMs(Duration.ofMinutes(3).toMillis())
                        .build(),
                Collections.singletonMap(
                        tableBucket,
                        new FetchReqInfo(tableBucket.getTableId(), fetchOffset, Integer.MAX_VALUE)),
                null,
                responseCallback);
    }

    private void acknowledgeFetchedRecords(TableBucket tableBucket, int followerId, long offset) {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                fetchLog(tableBucket, followerId, offset, 0);
        assertThat(response).isDone();
        FetchLogResultForBucket result = response.join().get(tableBucket);
        assertThat(result.succeeded()).isTrue();
        assertThat(result.recordsOrEmpty().sizeInBytes()).isZero();
    }

    private void assertFetchedRecords(
            CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response,
            TableBucket tableBucket,
            long expectedHighWatermark)
            throws Exception {
        assertThat(response).isDone();
        assertThat(response.join()).containsOnlyKeys(tableBucket);
        FetchLogResultForBucket result = response.join().get(tableBucket);
        assertThat(result.succeeded()).isTrue();
        assertThat(result.getHighWatermark()).isEqualTo(expectedHighWatermark);
        assertLogRecordsEquals(DATA1_ROW_TYPE, result.records(), DATA1);
    }

    private DelayedFetchLog createDelayedFetchLogRequest(
            TableBucket tb,
            int minFetchSize,
            long maxWaitMs,
            FetchBucketStatus prevFetchBucketStatus,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        FetchParams fetchParams =
                new FetchParamsBuilder(-1, Integer.MAX_VALUE)
                        .withMinFetchBytes(minFetchSize)
                        .withMaxWaitMs(maxWaitMs)
                        .build();
        return new DelayedFetchLog(
                fetchParams,
                replicaManager,
                Collections.singletonMap(tb, prevFetchBucketStatus),
                responseCallback,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                null);
    }

    private CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> watchDelayedFetch(
            TableBucket tableBucket) {
        FetchLogResultForBucket previousResult =
                FetchLogResultForBucket.records(tableBucket, MemoryLogRecords.EMPTY, 0L, -1L, -1L);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> response =
                new CompletableFuture<>();
        DelayedFetchLog delayedFetchLog =
                createDelayedFetchLogRequest(
                        tableBucket,
                        1,
                        Duration.ofMinutes(3).toMillis(),
                        new FetchBucketStatus(
                                new FetchReqInfo(150001L, 0L, Integer.MAX_VALUE),
                                new LogOffsetMetadata(0L, 0L, 0),
                                previousResult),
                        response::complete);
        replicaManager
                .getDelayedFetchLogManager()
                .tryCompleteElseWatch(
                        delayedFetchLog,
                        Collections.singletonList(new DelayedTableBucketKey(tableBucket)));
        return response;
    }
}
