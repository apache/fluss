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

import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.metadata.ServerMetadataSnapshot;
import org.apache.fluss.server.metrics.group.ConsumerGroupMetricGroup;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * One managed group's membership and ownership, confined to its offsets bucket's event thread. A
 * target describes intent, while only an acknowledgment or eviction frees ownership.
 */
final class ConsumerGroup {
    final GroupId id;
    final Map<String, ConsumerGroupMember> members = new HashMap<>();
    // Paths indexed by the owning bucket, including subscriptions with no current table ID.
    Set<TablePath> subscriptions = Collections.emptySet();
    final Map<TableBucket, String> currentBucketOwner = new HashMap<>();
    // Targets cover all live assignments, including both sides of a cooperative handoff.
    // A dropped or unsubscribed bucket may still have an owner for its final commit only.
    private Map<TableBucket, Long> lastCommitTs = new HashMap<>();
    // Keep old generations until revocation completes, even after the path leaves the cache.
    final Map<Long, TablePath> paths = new HashMap<>();
    int groupEpoch;
    int targetAssignmentEpoch;
    long groupStateTimestamp;
    // Metadata changes alone do not refresh the TTL of idle offset rows.
    long lastOffsetRenewal;
    ConsumerGroupState state = ConsumerGroupState.DEAD;
    CompletableFuture<Void> currentWrite = CompletableFuture.completedFuture(null);
    @Nullable CompletableFuture<Void> pendingWrite;
    @Nullable CompletableFuture<Void> recoveryWrite;
    boolean deleting;
    @Nullable ConsumerGroupTimeout writeRetry;
    @Nullable ConsumerGroupTimeout emptyTimer;

    private final ConsumerGroupMetricGroup metrics;
    private Map<Long, String> partitionNames = new HashMap<>();
    private int reconciled;

    ConsumerGroup(GroupId id, ConsumerGroupMetricGroup metrics) {
        this.id = id;
        this.metrics = metrics;
    }

    static ConsumerGroup restore(
            ConsumerGroupMetadataRecord record, ConsumerGroupMetricGroup metrics) {
        ConsumerGroup group = new ConsumerGroup(record.getGroupId(), metrics);
        group.groupEpoch = record.getGroupEpoch();
        group.targetAssignmentEpoch = record.getTargetAssignmentEpoch();
        group.groupStateTimestamp = record.getGroupStateTimestamp();
        group.lastOffsetRenewal = group.groupStateTimestamp;
        List<PersistedMember> members = record.getMembers();
        checkState(members != null, "Missing members for managed group %s", group.id);
        for (PersistedMember persisted : members) {
            ConsumerGroupMember member =
                    ConsumerGroupMember.restore(persisted, group.paths, group.partitionNames);
            checkState(
                    group.members.put(member.id, member) == null, "Duplicate member %s", member.id);
            for (TableBucket bucket : member.assignedBuckets) {
                group.restoreOwner(member, bucket);
            }
            for (TableBucket bucket : member.bucketsPendingRevocation) {
                group.restoreOwner(member, bucket);
            }
            member.targetBuckets.forEach(bucket -> group.lastCommitTs.put(bucket, 0L));
            if (member.memberEpoch == group.targetAssignmentEpoch
                    && member.state == ConsumerGroupMember.State.STABLE) {
                group.reconciled++;
            }
        }
        return group;
    }

    void activate() {
        metrics.addMembers(members.size());
        updateState();
    }

    void unload() {
        cancelMaintenance();
        subscriptions = Collections.emptySet();
        members.values().forEach(ConsumerGroupMember::cancelTimers);
        metrics.addMembers(-members.size());
        transition(ConsumerGroupState.DEAD);
    }

    void cancelMaintenance() {
        cancelEmptyTimer();
        if (writeRetry != null) {
            writeRetry.cancel();
            writeRetry = null;
        }
    }

    void add(ConsumerGroupMember member) {
        cancelEmptyTimer();
        members.put(member.id, member);
        metrics.addMembers(1);
    }

    void remove(ConsumerGroupMember member) {
        member.cancelTimers();
        members.remove(member.id);
        member.assignedBuckets.forEach(currentBucketOwner::remove);
        member.bucketsPendingRevocation.forEach(currentBucketOwner::remove);
        metrics.addMembers(-1);
    }

    void rebalance(ServerBucketAssignor assignor, ServerMetadataSnapshot snapshot, Clock clock) {
        groupEpoch++;
        updateState();
        computeTarget(assignor, snapshot, clock);
    }

    /** Refreshes a changed layout or finishes an incomplete assignment on recovery. */
    boolean refreshTarget(
            ServerBucketAssignor assignor, ServerMetadataSnapshot snapshot, Clock clock) {
        if (!members.isEmpty() && !matchesTopology(snapshot)) {
            rebalance(assignor, snapshot, clock);
            return true;
        }
        if (targetAssignmentEpoch < groupEpoch) {
            computeTarget(assignor, snapshot, clock);
            return true;
        }
        return false;
    }

    /** Returns whether the durable state changed. A partial release never restarts the deadline. */
    boolean reconcile(ConsumerGroupMember member, @Nullable Set<TableBucket> owned) {
        if (member.memberEpoch == targetAssignmentEpoch
                && member.state == ConsumerGroupMember.State.STABLE) {
            return false;
        }
        boolean changed = false;
        // Final offset commits remain valid for the entire batch until the client has released it.
        if (!member.bucketsPendingRevocation.isEmpty()
                && owned != null
                && Collections.disjoint(member.bucketsPendingRevocation, owned)) {
            member.bucketsPendingRevocation.forEach(currentBucketOwner::remove);
            member.completeRevocation();
            changed = true;
        }

        Iterator<TableBucket> assigned = member.assignedBuckets.iterator();
        while (assigned.hasNext()) {
            TableBucket bucket = assigned.next();
            if (!member.targetBuckets.contains(bucket)) {
                assigned.remove();
                member.bucketsPendingRevocation.add(bucket);
                changed = true;
            }
        }
        if (!member.bucketsPendingRevocation.isEmpty()) {
            member.state = ConsumerGroupMember.State.UNREVOKED_BUCKETS;
            return changed;
        }

        // Waiting for another owner does not delay the epoch of an otherwise valid partial grant.
        if (member.memberEpoch != targetAssignmentEpoch) {
            member.previousMemberEpoch = member.memberEpoch;
            member.memberEpoch = targetAssignmentEpoch;
            changed = true;
        }
        for (TableBucket bucket : member.targetBuckets) {
            if (currentBucketOwner.putIfAbsent(bucket, member.id) == null) {
                member.assign(bucket);
                changed = true;
            }
        }
        if (member.assignedBuckets.equals(member.targetBuckets)) {
            member.state = ConsumerGroupMember.State.STABLE;
            reconciled++;
            updateState();
            return true;
        }
        changed |= member.state != ConsumerGroupMember.State.UNRELEASED_BUCKETS;
        member.state = ConsumerGroupMember.State.UNRELEASED_BUCKETS;
        return changed;
    }

    void recordCommit(TableBucket bucket, long timestamp) {
        // A delayed acknowledgement must not reintroduce a bucket removed by a rebalance.
        lastCommitTs.replace(bucket, timestamp);
    }

    List<TableBucket> idleBuckets(long now, long interval, ServerMetadataSnapshot snapshot) {
        List<TableBucket> idle = new ArrayList<>();
        lastCommitTs.forEach(
                (bucket, timestamp) -> {
                    if (now - timestamp >= interval
                            && snapshot.getTablePath(bucket.getTableId()).isPresent()
                            && (bucket.getPartitionId() == null
                                    || snapshot.getPhysicalTablePath(bucket.getPartitionId())
                                            .isPresent())) {
                        idle.add(bucket);
                    }
                });
        return idle;
    }

    ConsumerGroupMetadataRecord snapshot(String assignor, long now) {
        List<PersistedMember> persisted = new ArrayList<>(members.size());
        for (ConsumerGroupMember member : members.values()) {
            persisted.add(member.snapshot(paths, partitionNames));
        }
        groupStateTimestamp = now;
        return ConsumerGroupMetadataRecord.of(
                id, groupEpoch, targetAssignmentEpoch, assignor, now, persisted);
    }

    /** Compare targets, since current ownership may still include revoked buckets. */
    private boolean matchesTopology(ServerMetadataSnapshot snapshot) {
        Set<Long> ids = new HashSet<>();
        Set<TableBucket> expected = new HashSet<>();
        for (ConsumerGroupMember member : members.values()) {
            for (TablePath path : member.subscriptions) {
                Long id = snapshot.getTableIdByPath().get(path);
                if (id != null && (member.boundTableId == null || member.boundTableId.equals(id))) {
                    ids.add(id);
                }
            }
            expected.addAll(member.targetBuckets);
        }
        for (Set<TableBucket> buckets :
                ClusterTopologySnapshot.from(snapshot, ids).bucketsByTable().values()) {
            for (TableBucket bucket : buckets) {
                if (!expected.remove(bucket)) {
                    return false;
                }
            }
        }
        return expected.isEmpty();
    }

    private void computeTarget(
            ServerBucketAssignor assignor, ServerMetadataSnapshot snapshot, Clock clock) {
        if (targetAssignmentEpoch >= groupEpoch) {
            return;
        }
        long start = clock.nanoseconds();
        Map<String, Set<Long>> eligible = new HashMap<>();
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        Set<Long> tables = new HashSet<>();
        for (ConsumerGroupMember member : members.values()) {
            Set<Long> ids = new HashSet<>();
            for (TablePath path : member.subscriptions) {
                Long tableId = snapshot.getTableIdByPath().get(path);
                if (tableId != null
                        && (member.boundTableId == null || member.boundTableId.equals(tableId))) {
                    paths.put(tableId, path);
                    ids.add(tableId);
                }
            }
            tables.addAll(ids);
            eligible.put(member.id, ids);
            previous.put(member.id, member.targetBuckets);
        }
        Map<String, Set<TableBucket>> target =
                assignor.assign(
                        new GroupSpec(eligible, previous),
                        ClusterTopologySnapshot.from(snapshot, tables));
        // A coalesced snapshot may run after a partition disappears from the cache. Capture its
        // name with the target and retain it until the last owner acknowledges revocation.
        Map<Long, String> names = new HashMap<>();
        for (TableBucket bucket : currentBucketOwner.keySet()) {
            tables.add(bucket.getTableId());
            Long partitionId = bucket.getPartitionId();
            if (partitionId != null) {
                names.put(partitionId, partitionNames.get(partitionId));
            }
        }
        Map<TableBucket, Long> active = new HashMap<>();
        for (ConsumerGroupMember member : members.values()) {
            member.targetBuckets = target.get(member.id);
            for (TableBucket bucket : member.targetBuckets) {
                active.put(bucket, lastCommitTs.getOrDefault(bucket, 0L));
                if (bucket.getPartitionId() != null) {
                    names.computeIfAbsent(
                            bucket.getPartitionId(),
                            id -> snapshot.getPhysicalTablePath(id).get().getPartitionName());
                }
            }
        }
        lastCommitTs = active;
        partitionNames = names;
        paths.keySet().retainAll(tables);
        targetAssignmentEpoch = groupEpoch;
        reconciled = 0;
        metrics.recordAssignment(TimeUnit.NANOSECONDS.toMillis(clock.nanoseconds() - start));
        updateState();
    }

    void cancelEmptyTimer() {
        if (emptyTimer != null) {
            emptyTimer.cancel();
            emptyTimer = null;
        }
    }

    private void updateState() {
        if (members.isEmpty()) {
            transition(ConsumerGroupState.EMPTY);
        } else if (targetAssignmentEpoch < groupEpoch) {
            transition(ConsumerGroupState.ASSIGNING);
        } else if (reconciled < members.size()) {
            transition(ConsumerGroupState.RECONCILING);
        } else {
            transition(ConsumerGroupState.STABLE);
        }
    }

    private void transition(ConsumerGroupState next) {
        metrics.transition(state, next);
        state = next;
    }

    private void restoreOwner(ConsumerGroupMember member, TableBucket bucket) {
        checkState(
                currentBucketOwner.put(bucket, member.id) == null, "Duplicate owner of %s", bucket);
    }
}
