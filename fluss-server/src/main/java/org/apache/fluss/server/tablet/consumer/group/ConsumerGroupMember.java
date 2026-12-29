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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroupMember;
import org.apache.fluss.rpc.messages.PbTablePath;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.NON_PARTITIONED_PARTITION_ID;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.fromTablePath;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toTablePath;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Mutable member state. All access is serialized by the owning group. */
final class ConsumerGroupMember {
    enum State {
        STABLE(0),
        UNREVOKED_BUCKETS(1),
        UNRELEASED_BUCKETS(2);

        final int code;

        State(int code) {
            this.code = code;
        }

        static State fromCode(int code) {
            for (State state : values()) {
                if (state.code == code) {
                    return state;
                }
            }
            throw new IllegalArgumentException("Unknown member state " + code);
        }
    }

    final String id;
    @Nullable String instanceId;
    @Nullable String clientId;
    @Nullable String clientHost;
    @Nullable Long boundTableId;
    int memberEpoch;
    int previousMemberEpoch;
    int rebalanceTimeoutMs;
    State state = State.UNRELEASED_BUCKETS;
    Set<TablePath> subscriptions = Collections.emptySet();
    final Set<TableBucket> assignedBuckets = new LinkedHashSet<>();
    final Set<TableBucket> bucketsPendingRevocation = new LinkedHashSet<>();
    private final Map<TableBucket, Integer> assignmentEpoch = new HashMap<>();
    Set<TableBucket> targetBuckets = Collections.emptySet();

    long sessionDeadline;
    @Nullable ConsumerGroupTimeout sessionTimer;
    @Nullable ConsumerGroupTimeout rebalanceTimer;

    ConsumerGroupMember(String id) {
        this.id = id;
    }

    static ConsumerGroupMember restore(
            PersistedMember persisted,
            Map<Long, TablePath> paths,
            Map<Long, String> partitionNames) {
        ConsumerGroupMember member = new ConsumerGroupMember(persisted.getMemberId());
        member.instanceId = persisted.getInstanceId();
        member.clientId = persisted.getClientId();
        member.clientHost = persisted.getClientHost();
        member.boundTableId = persisted.getBoundTableId();
        member.memberEpoch = persisted.getMemberEpoch();
        member.previousMemberEpoch = persisted.getPreviousMemberEpoch();
        member.rebalanceTimeoutMs = persisted.getRebalanceTimeoutMs();
        member.state = State.fromCode(persisted.getMemberState());
        member.subscriptions = new LinkedHashSet<>(persisted.getSubscribedTables());
        member.targetBuckets = new LinkedHashSet<>();
        for (PersistedTableAssignment table : persisted.getAssignments()) {
            long tableId = table.getTableId();
            paths.put(tableId, table.getTablePath());
            for (PersistedBucketSet buckets : table.getBucketSets()) {
                Long partitionId =
                        buckets.getPartitionId() == NON_PARTITIONED_PARTITION_ID
                                ? null
                                : buckets.getPartitionId();
                if (partitionId != null) {
                    partitionNames.put(partitionId, buckets.getPartitionName());
                }
                member.restoreBuckets(
                        member.assignedBuckets,
                        tableId,
                        partitionId,
                        buckets.getAssigned(),
                        buckets.getAssignmentEpochs());
                member.restoreBuckets(
                        member.bucketsPendingRevocation,
                        tableId,
                        partitionId,
                        buckets.getPendingRevocation(),
                        buckets.getAssignmentEpochs());
                member.restoreBuckets(
                        member.targetBuckets, tableId, partitionId, buckets.getTargetIds(), null);
            }
        }
        return member;
    }

    static Set<TablePath> subscriptions(List<PbTablePath> tables) {
        Set<TablePath> paths = new LinkedHashSet<>();
        for (PbTablePath table : tables) {
            TablePath path = toTablePath(table);
            path.validate();
            paths.add(path);
        }
        return paths;
    }

    PersistedMember snapshot(Map<Long, TablePath> paths, Map<Long, String> partitionNames) {
        return new PersistedMember(
                id,
                instanceId,
                clientId,
                clientHost,
                memberEpoch,
                previousMemberEpoch,
                state.code,
                rebalanceTimeoutMs,
                new ArrayList<>(subscriptions),
                boundTableId,
                ConsumerGroupBuckets.snapshot(this, paths, partitionNames));
    }

    /** The epoch at which ownership began, including buckets awaiting revocation. */
    @Nullable
    Integer assignmentEpoch(TableBucket bucket) {
        return assignmentEpoch.get(bucket);
    }

    /** Read-only view for use on the owning shard. */
    Map<TableBucket, Integer> assignmentEpochs() {
        return Collections.unmodifiableMap(assignmentEpoch);
    }

    void assign(TableBucket bucket) {
        assignedBuckets.add(bucket);
        assignmentEpoch.put(bucket, memberEpoch);
    }

    void completeRevocation() {
        bucketsPendingRevocation.forEach(assignmentEpoch::remove);
        bucketsPendingRevocation.clear();
        cancelRebalance();
    }

    void describe(PbDescribedConsumerGroupMember pb, Map<Long, TablePath> paths) {
        pb.setMemberId(id).setMemberEpoch(memberEpoch).setMemberState(state.code);
        if (instanceId != null) {
            pb.setInstanceId(instanceId);
        }
        if (clientId != null) {
            pb.setClientId(clientId);
        }
        if (clientHost != null) {
            pb.setClientHost(clientHost);
        }
        for (TablePath path : subscriptions) {
            pb.addSubscribedTable().copyFrom(fromTablePath(path));
        }
        ConsumerGroupBuckets.encode(assignedBuckets, paths, pb.setCurrentAssignment()::addTable);
        ConsumerGroupBuckets.encode(targetBuckets, paths, pb.setTargetAssignment()::addTable);
    }

    void cancelTimers() {
        if (sessionTimer != null) {
            sessionTimer.cancel();
            sessionTimer = null;
        }
        cancelRebalance();
    }

    private void cancelRebalance() {
        if (rebalanceTimer != null) {
            rebalanceTimer.cancel();
            rebalanceTimer = null;
        }
    }

    private void restoreBuckets(
            Set<TableBucket> buckets,
            long tableId,
            @Nullable Long partitionId,
            Set<Integer> ids,
            @Nullable Map<Integer, Integer> epochs) {
        for (int id : ids) {
            TableBucket bucket = new TableBucket(tableId, partitionId, id);
            buckets.add(bucket);
            if (epochs != null) {
                Integer epoch = epochs.get(id);
                checkState(epoch != null, "Missing assignment epoch for %s", bucket);
                assignmentEpoch.put(bucket, epoch);
            }
        }
    }
}
