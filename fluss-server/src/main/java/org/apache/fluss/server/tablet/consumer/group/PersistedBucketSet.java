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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableSet;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Sets;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.NON_PARTITIONED_PARTITION_ID;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** A member's current and target buckets for one partition or a non-partitioned table. */
@Internal
public final class PersistedBucketSet {
    private final long partitionId;
    @Nullable private final String partitionName;
    private final Set<Integer> assigned;
    private final Set<Integer> pendingRevocation;
    private final Set<Integer> targetIds;
    private final Map<Integer, Integer> assignmentEpochs;

    /** Captures bucket IDs as sets because their iteration order has no assignment semantics. */
    public PersistedBucketSet(
            long partitionId,
            @Nullable String partitionName,
            Collection<Integer> assigned,
            Collection<Integer> pendingRevocation,
            Collection<Integer> targetIds,
            Map<Integer, Integer> assignmentEpochs) {
        checkArgument(
                partitionId == NON_PARTITIONED_PARTITION_ID
                        ? partitionName == null
                        : partitionId >= 0 && partitionName != null,
                "Invalid partition ID and name: %s, %s",
                partitionId,
                partitionName);
        this.partitionId = partitionId;
        this.partitionName = partitionName;
        this.assigned = ImmutableSet.copyOf(assigned);
        this.pendingRevocation = ImmutableSet.copyOf(pendingRevocation);
        this.targetIds = targetIds == assigned ? this.assigned : ImmutableSet.copyOf(targetIds);
        this.assignmentEpochs = ImmutableMap.copyOf(assignmentEpochs);
    }

    /** Returns the partition ID, or -1 for a non-partitioned table. */
    public long getPartitionId() {
        return partitionId;
    }

    /** Returns the partition name, or null for a non-partitioned table. */
    @Nullable
    public String getPartitionName() {
        return partitionName;
    }

    /** Returns the buckets currently assigned to the member. */
    public Set<Integer> getAssigned() {
        return assigned;
    }

    /** Returns the buckets the member still needs to revoke. */
    public Set<Integer> getPendingRevocation() {
        return pendingRevocation;
    }

    /** Returns the complete target, including buckets omitted from storage in steady state. */
    public Set<Integer> getTargetIds() {
        return targetIds;
    }

    /** Returns the assignment epoch of each assigned bucket and each bucket pending revocation. */
    public Map<Integer, Integer> getAssignmentEpochs() {
        return assignmentEpochs;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof PersistedBucketSet)) {
            return false;
        }
        PersistedBucketSet other = (PersistedBucketSet) obj;
        return partitionId == other.partitionId
                && Objects.equals(partitionName, other.partitionName)
                && assigned.equals(other.assigned)
                && pendingRevocation.equals(other.pendingRevocation)
                && targetIds.equals(other.targetIds)
                && assignmentEpochs.equals(other.assignmentEpochs);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(
                partitionId,
                partitionName,
                assigned,
                pendingRevocation,
                targetIds,
                assignmentEpochs);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "PersistedBucketSet{partitionId="
                + partitionId
                + ", partitionName="
                + partitionName
                + ", assigned="
                + assigned
                + ", pendingRevocation="
                + pendingRevocation
                + ", targetIds="
                + targetIds
                + ", assignmentEpochs="
                + assignmentEpochs
                + '}';
    }

    PersistedBucketSet merge(PersistedBucketSet other) {
        checkArgument(
                Objects.equals(partitionName, other.partitionName),
                "Conflicting names for partition %s: %s and %s",
                partitionId,
                partitionName,
                other.partitionName);
        return new PersistedBucketSet(
                partitionId,
                partitionName,
                Sets.union(assigned, other.assigned),
                Sets.union(pendingRevocation, other.pendingRevocation),
                Sets.union(targetIds, other.targetIds),
                // Union identical entries, but reject conflicting epochs for the same bucket.
                ImmutableMap.copyOf(
                        Sets.union(
                                assignmentEpochs.entrySet(), other.assignmentEpochs.entrySet())));
    }
}
