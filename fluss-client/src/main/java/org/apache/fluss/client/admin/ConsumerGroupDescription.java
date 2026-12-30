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

package org.apache.fluss.client.admin;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.metadata.ConsumerGroupState;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A snapshot of a consumer group and its members on the group's owner. */
@PublicEvolving
public final class ConsumerGroupDescription {
    private final String groupId;
    private final ConsumerGroupState state;
    private final int groupEpoch;
    private final int targetAssignmentEpoch;
    @Nullable private final String assignorName;
    private final Collection<MemberDescription> members;
    private final boolean simpleConsumerGroup;

    /**
     * Creates a group description.
     *
     * @param groupId the group ID
     * @param state the group state reported by the owner
     * @param groupEpoch the group epoch, or -1 for a simple group
     * @param targetAssignmentEpoch the epoch of the target assignment, or -1 for a simple group
     * @param assignorName the server assignor name, or null for a simple group
     * @param members the group's members, empty for a simple or inactive group
     * @param simpleConsumerGroup whether the group commits offsets without managed membership
     */
    public ConsumerGroupDescription(
            String groupId,
            ConsumerGroupState state,
            int groupEpoch,
            int targetAssignmentEpoch,
            @Nullable String assignorName,
            Collection<MemberDescription> members,
            boolean simpleConsumerGroup) {
        this.groupId = checkNotNull(groupId);
        this.state = checkNotNull(state);
        this.groupEpoch = groupEpoch;
        this.targetAssignmentEpoch = targetAssignmentEpoch;
        this.assignorName = assignorName;
        this.members = Collections.unmodifiableSet(new LinkedHashSet<>(checkNotNull(members)));
        this.simpleConsumerGroup = simpleConsumerGroup;
    }

    /** Returns the group ID. */
    public String getGroupId() {
        return groupId;
    }

    /** Returns the group state reported by the owner. */
    public ConsumerGroupState getState() {
        return state;
    }

    /** Returns the group epoch, or -1 for a simple group. */
    public int getGroupEpoch() {
        return groupEpoch;
    }

    /** Returns the epoch of the target assignment, or -1 for a simple group. */
    public int getTargetAssignmentEpoch() {
        return targetAssignmentEpoch;
    }

    /** Returns the server assignor name, or null for a simple group. */
    @Nullable
    public String getAssignorName() {
        return assignorName;
    }

    /** Returns the group's members, empty for a simple or inactive group. */
    public Collection<MemberDescription> getMembers() {
        return members;
    }

    /** Returns whether the group commits offsets without managed membership. */
    public boolean isSimpleConsumerGroup() {
        return simpleConsumerGroup;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ConsumerGroupDescription)) {
            return false;
        }
        ConsumerGroupDescription that = (ConsumerGroupDescription) obj;
        return groupId.equals(that.groupId)
                && state == that.state
                && groupEpoch == that.groupEpoch
                && targetAssignmentEpoch == that.targetAssignmentEpoch
                && Objects.equals(assignorName, that.assignorName)
                && members.equals(that.members)
                && simpleConsumerGroup == that.simpleConsumerGroup;
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(
                groupId,
                state,
                groupEpoch,
                targetAssignmentEpoch,
                assignorName,
                members,
                simpleConsumerGroup);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "ConsumerGroupDescription{groupId="
                + groupId
                + ", state="
                + state
                + ", groupEpoch="
                + groupEpoch
                + ", targetAssignmentEpoch="
                + targetAssignmentEpoch
                + ", assignorName="
                + assignorName
                + ", members="
                + members
                + ", simpleConsumerGroup="
                + simpleConsumerGroup
                + '}';
    }
}
