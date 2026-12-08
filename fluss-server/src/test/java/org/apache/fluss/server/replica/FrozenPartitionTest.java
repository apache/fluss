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
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests write fencing and the frozen log boundary reported by a bucket leader. */
class FrozenPartitionTest extends ReplicaTestBase {
    @ParameterizedTest(name = "withRecords = {0}")
    @ValueSource(booleans = {false, true})
    void testFreezeReportsLogOffsetAndRejectsAppends(boolean withRecords) throws Exception {
        TableBucket bucket = makeTableBucket(true);
        makeLogTableAsLeader(bucket, true);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        long expectedOffset = 0;
        if (withRecords) {
            replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
            expectedOffset = replica.getLocalLogEndOffset();
            assertThat(expectedOffset).isPositive();
            replica.getLogTablet().updateLakeLogEndOffset(expectedOffset - 1);
        }

        assertThat(replica.getFreezeResult().getFrozenLogEndOffset()).isNull();
        assertThat(notifyLeader(bucket, true)).isEqualTo(expectedOffset);
        assertThat(notifyLeader(bucket, false)).isNull();
        assertThatThrownBy(
                        () -> replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1))
                .isInstanceOf(PartitionFrozenException.class);

        assertThat(notifyRole(bucket, LeaderAndIsr.NO_LEADER, INITIAL_LEADER_EPOCH + 1, false))
                .isNull();
    }

    @Test
    void testFrozenPrimaryKeyPartitionRejectsUpserts() throws Exception {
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
        assertThat(notifyLeader(bucket, true)).isEqualTo(end);
        assertThatThrownBy(
                        () ->
                                replica.putRecordsToLeader(
                                        genKvRecordBatch(Tuple2.of("k", new Object[] {2, "b"})),
                                        null,
                                        MergeMode.DEFAULT,
                                        1))
                .isInstanceOf(PartitionFrozenException.class);
    }

    private Long notifyLeader(TableBucket bucket, boolean frozen) {
        return notifyRole(bucket, TABLET_SERVER_ID, INITIAL_LEADER_EPOCH, frozen);
    }

    private Long notifyRole(TableBucket bucket, int leader, int epoch, boolean frozen) {
        NotifyLeaderAndIsrData data =
                new NotifyLeaderAndIsrData(
                        bucket.getTableId() == DATA1_TABLE_ID_PK
                                ? DATA1_PHYSICAL_TABLE_PATH_PK_PA_2024
                                : DATA1_PHYSICAL_TABLE_PATH_PA_2024,
                        bucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                leader,
                                epoch,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                epoch),
                        TEST_ROUTING_BUCKET_COUNT,
                        0L,
                        frozen);
        CompletableFuture<List<NotifyLeaderAndIsrResultForBucket>> response =
                new CompletableFuture<>();
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH, Collections.singletonList(data), response::complete);
        NotifyLeaderAndIsrResultForBucket result = response.join().get(0);
        assertThat(result.failed()).isFalse();
        return result.getFrozenLogEndOffset();
    }
}
