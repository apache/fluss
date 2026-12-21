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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests ordered notifications for local replica transitions. */
class ReplicaLeadershipListenerTest extends ReplicaTestBase {

    private static final TableBucket BUCKET = new TableBucket(DATA1_TABLE_ID, 1);
    private static final List<Integer> REPLICAS = Collections.singletonList(TABLET_SERVER_ID);

    @Test
    void testOnlySuccessfulTransitionsNotifyRegisteredListeners() throws Exception {
        RecordingListener removed = new RecordingListener();
        RecordingListener listener = new RecordingListener();
        replicaManager.registerReplicaLeadershipListener(removed);
        replicaManager.registerReplicaLeadershipListener(listener);

        LeaderAndIsr leader =
                new LeaderAndIsr(TABLET_SERVER_ID, INITIAL_COORDINATOR_EPOCH)
                        .newLeaderAndIsr(REPLICAS);
        notifyRole(leader, Errors.NONE);
        assertThat(replicaManager.getReplicaOrException(BUCKET).isLeader()).isTrue();
        removed.assertNext("leader");
        listener.assertNext("leader");
        replicaManager.unregisterReplicaLeadershipListener(removed);

        // A vacancy demotes the replica without starting a fetcher against another server.
        LeaderAndIsr follower =
                leader.newLeaderAndIsr(
                        LeaderAndIsr.NO_LEADER, Collections.emptyList(), Collections.emptyList());
        notifyRole(leader, Errors.NONE);
        notifyRole(follower, Errors.NONE);
        assertThat(replicaManager.getReplicaOrException(BUCKET).isLeader()).isFalse();
        listener.assertNext("follower");

        notifyRole(follower, Errors.NONE);
        notifyRole(leader, Errors.FENCED_LEADER_EPOCH_EXCEPTION);
        stop(leader.leaderEpoch(), Errors.FENCED_LEADER_EPOCH_EXCEPTION);
        LeaderAndIsr nextLeader =
                follower.newLeaderAndIsr(TABLET_SERVER_ID, REPLICAS, Collections.emptyList());
        notifyRole(nextLeader, Errors.NONE);
        listener.assertNext("leader");

        stop(nextLeader.leaderEpoch(), Errors.NONE);
        assertThat(replicaManager.getReplica(BUCKET))
                .isInstanceOf(ReplicaManager.NoneReplica.class);
        listener.assertNext("stop");
        assertThat(removed.events).isEmpty();
    }

    private void notifyRole(LeaderAndIsr role, Errors expected) {
        NotifyLeaderAndIsrData data =
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH,
                        BUCKET,
                        REPLICAS,
                        role,
                        TEST_ROUTING_BUCKET_COUNT,
                        0L);
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(data),
                results ->
                        assertThat(results)
                                .extracting(r -> r.getError().error())
                                .containsExactly(expected));
    }

    private void stop(int leaderEpoch, Errors expected) {
        replicaManager.stopReplicas(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new StopReplicaData(
                                BUCKET, true, false, INITIAL_COORDINATOR_EPOCH, leaderEpoch)),
                results ->
                        assertThat(results)
                                .extracting(r -> r.getError().error())
                                .containsExactly(expected));
    }

    private static final class RecordingListener implements ReplicaLeadershipListener {
        private final BlockingQueue<Tuple2<String, TableBucket>> events =
                new LinkedBlockingQueue<>();

        /** {@inheritDoc} */
        @Override
        public void onBecomeLeader(TableBucket bucket) {
            events.add(Tuple2.of("leader", bucket));
        }

        /** {@inheritDoc} */
        @Override
        public void onBecomeFollower(TableBucket bucket) {
            events.add(Tuple2.of("follower", bucket));
        }

        /** {@inheritDoc} */
        @Override
        public void onStopReplica(TableBucket bucket) {
            events.add(Tuple2.of("stop", bucket));
        }

        private void assertNext(String action) throws InterruptedException {
            assertThat(events.poll(10, TimeUnit.SECONDS)).isEqualTo(Tuple2.of(action, BUCKET));
        }
    }
}
