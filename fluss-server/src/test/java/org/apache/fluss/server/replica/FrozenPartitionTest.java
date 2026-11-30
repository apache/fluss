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

import org.apache.fluss.exception.PartitionFrozenException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.lake.LakeTableHelper;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.utils.function.FunctionWithException;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests write fencing, empty buckets, role epochs and recovery of a lost lake notification. */
class FrozenPartitionTest extends ReplicaTestBase {
    @Test
    void testEmptyBucketIsSafeAndDuplicateRoleNotificationInstallsPermanentFence()
            throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        assertThat(replica.isSafeToDrop()).isFalse();
        assertThat(check(bucket, true).isSafeToDrop()).isTrue();
        assertThatThrownBy(
                        () -> replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1))
                .isInstanceOf(PartitionFrozenException.class);
        assertThat(check(bucket, false).isSafeToDrop()).isTrue();
        assertThatThrownBy(
                        () -> replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1))
                .isInstanceOf(PartitionFrozenException.class);
    }

    @Test
    void testCoverageMustReachLeoAndFollowerCannotConfirm() throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        long end = replica.getLogTablet().localLogEndOffset();
        assertThat(check(bucket, true).isSafeToDrop()).isFalse();
        replica.getLogTablet().updateLakeLogEndOffset(end - 1);
        assertThat(check(bucket, true).isSafeToDrop()).isFalse();
        replica.getLogTablet().updateLakeLogEndOffset(end);
        assertThat(check(bucket, true).isSafeToDrop()).isTrue();
        replica.makeFollower(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                        bucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                TABLET_SERVER_ID + 1,
                                INITIAL_LEADER_EPOCH + 1,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                2)));
        assertThat(replica.isSafeToDrop()).isFalse();
        assertThat(replica.applyFrozenLakeProgress(INITIAL_LEADER_EPOCH, 1, end)).isFalse();
    }

    @Test
    void testLostFinalNotificationIsRepairedWithoutAnotherCommit() throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        long end = replica.getLogTablet().localLogEndOffset();
        assertThat(check(bucket, true).isSafeToDrop()).isFalse();
        // Persist the final committed progress without delivering NotifyLakeTableOffset.
        new LakeTableHelper(zkClient)
                .registerLakeTableSnapshotV1(
                        bucket.getTableId(),
                        new LakeTableSnapshot(900, Collections.singletonMap(bucket, end)));
        waitUntil(
                () -> {
                    check(bucket, true);
                    return replica.getLogTablet().getLakeLogEndOffset() == end;
                },
                Duration.ofSeconds(30),
                "Frozen leader did not reload committed progress");
        assertThat(check(bucket, true).isSafeToDrop()).isTrue();
    }

    @Test
    void testPrimaryKeyWritesAreFencedUntilCommittedCoverage() throws Exception {
        TableBucket bucket = makeTableBucket(true, true);
        makeKvTableAsLeader(bucket, DATA1_TABLE_PATH_PK, INITIAL_LEADER_EPOCH, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        replica.putRecordsToLeader(
                genKvRecordBatch(Tuple2.of("k", new Object[] {1, "a"})),
                null,
                MergeMode.DEFAULT,
                1);
        long end = replica.getLocalLogEndOffset();
        assertThat(end).isPositive();
        assertThat(check(bucket, true).isSafeToDrop()).isFalse();
        assertThatThrownBy(
                        () ->
                                replica.putRecordsToLeader(
                                        genKvRecordBatch(Tuple2.of("k", new Object[] {2, "b"})),
                                        null,
                                        MergeMode.DEFAULT,
                                        1))
                .isInstanceOf(PartitionFrozenException.class);
        replica.getLogTablet().updateLakeLogEndOffset(end);
        assertThat(check(bucket, true).isSafeToDrop()).isTrue();
    }

    @Test
    void testNonemptyBaseSnapshotAtZeroOffsetCannotBeTreatedAsEmpty() throws Exception {
        TableBucket bucket = makeTableBucket(true, true);
        TestSnapshotContext source = new TestSnapshotContext(tempDir + "/source");
        Replica producer = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024, bucket, source);
        producer.makeLeader(role(bucket, 0, false));
        producer.putRecordsToLeader(
                genKvRecordBatch(Tuple2.of("k", new Object[] {1, "a"})),
                null,
                MergeMode.DEFAULT,
                1);
        flushAndWait(producer.getKvTablet(), producer.getLocalLogEndOffset());
        source.scheduledExecutorService.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                source.testKvSnapshotStore.waitUntilSnapshotComplete(bucket, 0);
        CompletedSnapshot base =
                new CompletedSnapshot(
                        bucket,
                        snapshot.getSnapshotID(),
                        snapshot.getSnapshotLocation(),
                        snapshot.getKvSnapshotHandle(),
                        0L,
                        snapshot.getRowCount(),
                        snapshot.getAutoIncIDRanges());
        producer.makeFollower(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024,
                        bucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                TABLET_SERVER_ID + 1,
                                1,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                1)));
        producer.truncateFullyAndStartAt(0);
        TestSnapshotContext recovery =
                new TestSnapshotContext(tempDir + "/recovery") {
                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        return ignored -> base;
                    }
                };
        Replica recovered = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024, bucket, recovery);
        recovered.makeLeader(role(bucket, 2, true));
        assertThat(recovered.getLocalLogEndOffset()).isZero();
        assertThat(recovered.getKvTablet().getRowCount()).isPositive();
        recovered.getLogTablet().updateLakeLogEndOffset(0);
        assertThat(recovered.isSafeToDrop()).isFalse();
    }

    private NotifyLeaderAndIsrData role(TableBucket bucket, int epoch, boolean frozen) {
        return new NotifyLeaderAndIsrData(
                bucket.getTableId() == DATA1_TABLE_ID_PK
                        ? DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024
                        : DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                bucket,
                Collections.singletonList(TABLET_SERVER_ID),
                new LeaderAndIsr(
                        TABLET_SERVER_ID,
                        epoch,
                        Collections.singletonList(TABLET_SERVER_ID),
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        epoch),
                3,
                0L,
                frozen);
    }

    private NotifyLeaderAndIsrResultForBucket check(TableBucket bucket, boolean frozen) {
        CompletableFuture<List<NotifyLeaderAndIsrResultForBucket>> response =
                new CompletableFuture<>();
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                bucket.getTableId() == DATA1_TABLE_ID_PK
                                        ? DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024
                                        : DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                                bucket,
                                Collections.singletonList(TABLET_SERVER_ID),
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        Collections.singletonList(TABLET_SERVER_ID),
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        0),
                                3,
                                0L,
                                frozen)),
                response::complete);
        NotifyLeaderAndIsrResultForBucket result = response.join().get(0);
        assertThat(result.failed()).isFalse();
        return result;
    }
}
