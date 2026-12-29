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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A managed consumer group member and its current and target bucket assignments. */
@PublicEvolving
public final class MemberDescription {
    private final String memberId;
    @Nullable private final String groupInstanceId;
    @Nullable private final String clientId;
    @Nullable private final String clientHost;
    private final int memberEpoch;
    private final Set<TablePath> subscribedTables;
    private final Set<TableBucket> currentAssignment;
    private final Set<TableBucket> targetAssignment;

    /**
     * Creates a member description.
     *
     * @param memberId the member ID
     * @param groupInstanceId the group instance ID, or null if absent
     * @param clientId the client ID, or null if absent
     * @param clientHost the client host, or null if absent
     * @param memberEpoch the member epoch accepted for offset commits
     * @param subscribedTables the tables to which the member subscribes
     * @param currentAssignment the buckets currently assigned to the member
     * @param targetAssignment the buckets assigned to the member by the latest rebalance
     */
    public MemberDescription(
            String memberId,
            @Nullable String groupInstanceId,
            @Nullable String clientId,
            @Nullable String clientHost,
            int memberEpoch,
            Set<TablePath> subscribedTables,
            Set<TableBucket> currentAssignment,
            Set<TableBucket> targetAssignment) {
        this.memberId = checkNotNull(memberId);
        this.groupInstanceId = groupInstanceId;
        this.clientId = clientId;
        this.clientHost = clientHost;
        this.memberEpoch = memberEpoch;
        this.subscribedTables =
                Collections.unmodifiableSet(new LinkedHashSet<>(checkNotNull(subscribedTables)));
        this.currentAssignment =
                Collections.unmodifiableSet(new LinkedHashSet<>(checkNotNull(currentAssignment)));
        this.targetAssignment =
                Collections.unmodifiableSet(new LinkedHashSet<>(checkNotNull(targetAssignment)));
    }

    /** Returns the member ID. */
    public String getMemberId() {
        return memberId;
    }

    /** Returns the group instance ID, or null if absent. */
    @Nullable
    public String getGroupInstanceId() {
        return groupInstanceId;
    }

    /** Returns the client ID, or null if absent. */
    @Nullable
    public String getClientId() {
        return clientId;
    }

    /** Returns the client host, or null if absent. */
    @Nullable
    public String getClientHost() {
        return clientHost;
    }

    /** Returns the member epoch accepted for offset commits. */
    public int getMemberEpoch() {
        return memberEpoch;
    }

    /** Returns the tables to which the member subscribes. */
    public Set<TablePath> getSubscribedTables() {
        return subscribedTables;
    }

    /** Returns the buckets currently assigned to the member. */
    public Set<TableBucket> getCurrentAssignment() {
        return currentAssignment;
    }

    /** Returns the buckets assigned to the member by the latest rebalance. */
    public Set<TableBucket> getTargetAssignment() {
        return targetAssignment;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof MemberDescription)) {
            return false;
        }
        MemberDescription that = (MemberDescription) obj;
        return memberId.equals(that.memberId)
                && Objects.equals(groupInstanceId, that.groupInstanceId)
                && Objects.equals(clientId, that.clientId)
                && Objects.equals(clientHost, that.clientHost)
                && memberEpoch == that.memberEpoch
                && subscribedTables.equals(that.subscribedTables)
                && currentAssignment.equals(that.currentAssignment)
                && targetAssignment.equals(that.targetAssignment);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(
                memberId,
                groupInstanceId,
                clientId,
                clientHost,
                memberEpoch,
                subscribedTables,
                currentAssignment,
                targetAssignment);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "MemberDescription{memberId="
                + memberId
                + ", groupInstanceId="
                + groupInstanceId
                + ", clientId="
                + clientId
                + ", clientHost="
                + clientHost
                + ", memberEpoch="
                + memberEpoch
                + ", subscribedTables="
                + subscribedTables
                + ", currentAssignment="
                + currentAssignment
                + ", targetAssignment="
                + targetAssignment
                + '}';
    }
}
