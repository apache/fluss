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

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema;
import org.apache.fluss.server.zk.data.LeaderAndIsr;

import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** Tests ordered notifications for local replica transitions. */
class ReplicaLeadershipListenerTest extends ReplicaTestBase {

    private static final TableBucket OFFSETS_BUCKET = new TableBucket(100L, 1);
    private static final PhysicalTablePath OFFSETS_PATH =
            PhysicalTablePath.of(SystemTables.CONSUMER_OFFSETS);
    private static final List<Integer> REPLICAS = Collections.singletonList(TABLET_SERVER_ID);
    private static final LeaderAndIsr LEADER =
            new LeaderAndIsr(TABLET_SERVER_ID, INITIAL_COORDINATOR_EPOCH).newLeaderAndIsr(REPLICAS);
    // A vacancy demotes the replica without starting a fetcher against another server.
    private static final LeaderAndIsr FOLLOWER =
            LEADER.newLeaderAndIsr(
                    LeaderAndIsr.NO_LEADER, Collections.emptyList(), Collections.emptyList());

    @Test
    void testOffsetsTransitionsNotifyRegisteredListenersSynchronously() throws Exception {
        registerTableInZkClient(
                SystemTables.CONSUMER_OFFSETS,
                ConsumerOffsetSchema.getTableSchema(),
                OFFSETS_BUCKET.getTableId(),
                Collections.singletonList(ConsumerOffsetSchema.getBucketKeyColumn()),
                Collections.emptyMap());
        RecordingListener failing =
                new RecordingListener() {
                    /** {@inheritDoc} */
                    @Override
                    public void onBecomeLeader(TableBucket bucket, int leaderEpoch) {
                        super.onBecomeLeader(bucket, leaderEpoch);
                        throw new IllegalStateException("Listener failed");
                    }
                };
        RecordingListener listener = new RecordingListener();
        replicaManager.registerReplicaLeadershipListener(failing);
        replicaManager.registerReplicaLeadershipListener(listener);
        replicaManager.registerReplicaLeadershipListener(listener);

        Thread caller = Thread.currentThread();
        Tuple first = tuple("leader", OFFSETS_BUCKET, LEADER.leaderEpoch(), caller);
        notifyRole(OFFSETS_PATH, OFFSETS_BUCKET, LEADER, Errors.NONE);
        assertThat(listener.events).containsExactly(first);
        replicaManager.unregisterReplicaLeadershipListener(failing);

        notifyRole(OFFSETS_PATH, OFFSETS_BUCKET, LEADER, Errors.NONE);
        notifyRole(OFFSETS_PATH, OFFSETS_BUCKET, FOLLOWER, Errors.NONE);
        notifyRole(OFFSETS_PATH, OFFSETS_BUCKET, FOLLOWER, Errors.NONE);
        notifyRole(OFFSETS_PATH, OFFSETS_BUCKET, LEADER, Errors.FENCED_LEADER_EPOCH_EXCEPTION);
        stop(OFFSETS_BUCKET, LEADER.leaderEpoch(), Errors.FENCED_LEADER_EPOCH_EXCEPTION);
        Tuple second = tuple("follower", OFFSETS_BUCKET, FOLLOWER.leaderEpoch(), caller);
        assertThat(listener.events).containsExactly(first, second);

        int nextEpoch = FOLLOWER.leaderEpoch() + 1;
        makeKvTableAsLeader(OFFSETS_BUCKET, SystemTables.CONSUMER_OFFSETS, nextEpoch, false);
        stop(OFFSETS_BUCKET, nextEpoch, Errors.NONE);
        assertThat(replicaManager.getReplica(OFFSETS_BUCKET))
                .isInstanceOf(ReplicaManager.NoneReplica.class);
        assertThat(listener.events)
                .containsExactly(
                        first,
                        second,
                        tuple("leader", OFFSETS_BUCKET, nextEpoch, caller),
                        tuple("stop", OFFSETS_BUCKET, caller));
        assertThat(failing.events).containsExactly(first);
    }

    @Test
    void testUserTableTransitionsDoNotNotifyListeners() {
        RecordingListener listener = new RecordingListener();
        replicaManager.registerReplicaLeadershipListener(listener);
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID, 1);

        notifyRole(DATA1_PHYSICAL_TABLE_PATH, bucket, LEADER, Errors.NONE);
        notifyRole(DATA1_PHYSICAL_TABLE_PATH, bucket, FOLLOWER, Errors.NONE);
        stop(bucket, FOLLOWER.leaderEpoch(), Errors.NONE);
        assertThat(listener.events).isEmpty();
    }

    private void notifyRole(
            PhysicalTablePath path, TableBucket bucket, LeaderAndIsr role, Errors expected) {
        NotifyLeaderAndIsrData data =
                new NotifyLeaderAndIsrData(
                        path, bucket, REPLICAS, role, TEST_ROUTING_BUCKET_COUNT, 0L);
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(data),
                results ->
                        assertThat(results)
                                .extracting(r -> r.getError().error())
                                .containsExactly(expected));
    }

    private void stop(TableBucket bucket, int leaderEpoch, Errors expected) {
        replicaManager.stopReplicas(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new StopReplicaData(
                                bucket, true, false, INITIAL_COORDINATOR_EPOCH, leaderEpoch)),
                results ->
                        assertThat(results)
                                .extracting(r -> r.getError().error())
                                .containsExactly(expected));
    }

    private static class RecordingListener implements ReplicaLeadershipListener {
        private final List<Tuple> events = new ArrayList<>();

        /** {@inheritDoc} */
        @Override
        public void onBecomeLeader(TableBucket bucket, int leaderEpoch) {
            events.add(tuple("leader", bucket, leaderEpoch, Thread.currentThread()));
        }

        /** {@inheritDoc} */
        @Override
        public void onBecomeFollower(TableBucket bucket, int leaderEpoch) {
            events.add(tuple("follower", bucket, leaderEpoch, Thread.currentThread()));
        }

        /** {@inheritDoc} */
        @Override
        public void onStopReplica(TableBucket bucket) {
            events.add(tuple("stop", bucket, Thread.currentThread()));
        }
    }
}
