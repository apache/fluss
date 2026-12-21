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
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Immutable contents of a group metadata row. Simple groups have no assignment state. */
@Internal
public final class ConsumerGroupMetadataRecord {
    private final GroupId groupId;
    @Nullable private final Integer groupEpoch;
    @Nullable private final Integer targetAssignmentEpoch;
    @Nullable private final String assignorName;
    @Nullable private final Long groupStateTimestamp;
    @Nullable private final List<PersistedMember> members;

    ConsumerGroupMetadataRecord(
            GroupId groupId,
            @Nullable Integer groupEpoch,
            @Nullable Integer targetAssignmentEpoch,
            @Nullable String assignorName,
            @Nullable Long groupStateTimestamp,
            @Nullable List<PersistedMember> members) {
        this.groupId = checkNotNull(groupId);
        this.groupEpoch = groupEpoch;
        this.targetAssignmentEpoch = targetAssignmentEpoch;
        this.assignorName = assignorName;
        this.groupStateTimestamp = groupStateTimestamp;
        this.members = members == null ? null : ImmutableList.copyOf(members);
    }

    /** Creates a marker for a group that commits offsets without managed assignments. */
    public static ConsumerGroupMetadataRecord simple(GroupId groupId) {
        return new ConsumerGroupMetadataRecord(groupId, null, null, null, null, null);
    }

    /** Captures a managed group, including its members and their assignments. */
    public static ConsumerGroupMetadataRecord of(
            GroupId groupId,
            int groupEpoch,
            int targetAssignmentEpoch,
            String assignorName,
            long groupStateTimestamp,
            List<PersistedMember> members) {
        return new ConsumerGroupMetadataRecord(
                groupId,
                groupEpoch,
                targetAssignmentEpoch,
                assignorName,
                groupStateTimestamp,
                checkNotNull(members));
    }

    /** Returns the group owning this row. */
    public GroupId getGroupId() {
        return groupId;
    }

    /** Returns the group epoch, or null for a simple group. */
    @Nullable
    public Integer getGroupEpoch() {
        return groupEpoch;
    }

    /** Returns the epoch of the target assignment. */
    @Nullable
    public Integer getTargetAssignmentEpoch() {
        return targetAssignmentEpoch;
    }

    /** Returns the server assignor selected for the group. */
    @Nullable
    public String getAssignorName() {
        return assignorName;
    }

    /** Returns the timestamp of the last group state change. */
    @Nullable
    public Long getGroupStateTimestamp() {
        return groupStateTimestamp;
    }

    /** Returns the members of a managed group (possibly empty), or null for a simple group. */
    @Nullable
    public List<PersistedMember> getMembers() {
        return members;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof ConsumerGroupMetadataRecord)) {
            return false;
        }
        ConsumerGroupMetadataRecord other = (ConsumerGroupMetadataRecord) obj;
        return groupId.equals(other.groupId)
                && Objects.equals(groupEpoch, other.groupEpoch)
                && Objects.equals(targetAssignmentEpoch, other.targetAssignmentEpoch)
                && Objects.equals(assignorName, other.assignorName)
                && Objects.equals(groupStateTimestamp, other.groupStateTimestamp)
                && Objects.equals(members, other.members);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(
                groupId,
                groupEpoch,
                targetAssignmentEpoch,
                assignorName,
                groupStateTimestamp,
                members);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "ConsumerGroupMetadataRecord{groupId="
                + groupId
                + ", groupEpoch="
                + groupEpoch
                + ", targetAssignmentEpoch="
                + targetAssignmentEpoch
                + ", assignorName="
                + assignorName
                + ", groupStateTimestamp="
                + groupStateTimestamp
                + ", members="
                + members
                + '}';
    }
}
