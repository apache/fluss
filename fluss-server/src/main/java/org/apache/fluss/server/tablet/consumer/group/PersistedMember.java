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
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Immutable member state used to persist and restore a managed consumer group. */
@Internal
public final class PersistedMember {
    private final String memberId;
    @Nullable private final String clientId;
    @Nullable private final String clientHost;
    private final int memberEpoch;
    private final int previousMemberEpoch;
    private final int memberState;
    private final int rebalanceTimeoutMs;
    @Nullable private final String serverAssignor;
    private final List<TablePath> subscribedTables;
    @Nullable private final Long boundTableId;
    private final List<PersistedTableAssignment> assignments;

    /** Captures the member's subscription and one assignment per table ID and path. */
    public PersistedMember(
            String memberId,
            @Nullable String clientId,
            @Nullable String clientHost,
            int memberEpoch,
            int previousMemberEpoch,
            int memberState,
            int rebalanceTimeoutMs,
            @Nullable String serverAssignor,
            List<TablePath> subscribedTables,
            @Nullable Long boundTableId,
            List<PersistedTableAssignment> assignments) {
        this.memberId = checkNotNull(memberId);
        this.clientId = clientId;
        this.clientHost = clientHost;
        this.memberEpoch = memberEpoch;
        this.previousMemberEpoch = previousMemberEpoch;
        this.memberState = memberState;
        this.rebalanceTimeoutMs = rebalanceTimeoutMs;
        this.serverAssignor = serverAssignor;
        this.subscribedTables = ImmutableList.copyOf(subscribedTables);
        this.boundTableId = boundTableId;
        this.assignments = PersistedTableAssignment.groupByTable(assignments);
    }

    /** Returns the member ID within the group. */
    public String getMemberId() {
        return memberId;
    }

    /** Returns the client ID, if supplied. */
    @Nullable
    public String getClientId() {
        return clientId;
    }

    /** Returns the client host, if known. */
    @Nullable
    public String getClientHost() {
        return clientHost;
    }

    /** Returns the member's current epoch. */
    public int getMemberEpoch() {
        return memberEpoch;
    }

    /** Returns the member's previous epoch. */
    public int getPreviousMemberEpoch() {
        return previousMemberEpoch;
    }

    /** Returns the state code (0 stable, 1 unrevoked buckets, 2 unreleased buckets). */
    public int getMemberState() {
        return memberState;
    }

    /** Returns the rebalance timeout in milliseconds. */
    public int getRebalanceTimeoutMs() {
        return rebalanceTimeoutMs;
    }

    /** Returns the member's preferred server assignor, if supplied. */
    @Nullable
    public String getServerAssignor() {
        return serverAssignor;
    }

    /** Returns the fully qualified table subscriptions. */
    public List<TablePath> getSubscribedTables() {
        return subscribedTables;
    }

    /** Returns the table ID bound to this member, if any. */
    @Nullable
    public Long getBoundTableId() {
        return boundTableId;
    }

    /** Returns the member's current, pending and target buckets by table. */
    public List<PersistedTableAssignment> getAssignments() {
        return assignments;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof PersistedMember)) {
            return false;
        }
        PersistedMember other = (PersistedMember) obj;
        return memberId.equals(other.memberId)
                && Objects.equals(clientId, other.clientId)
                && Objects.equals(clientHost, other.clientHost)
                && memberEpoch == other.memberEpoch
                && previousMemberEpoch == other.previousMemberEpoch
                && memberState == other.memberState
                && rebalanceTimeoutMs == other.rebalanceTimeoutMs
                && Objects.equals(serverAssignor, other.serverAssignor)
                && subscribedTables.equals(other.subscribedTables)
                && Objects.equals(boundTableId, other.boundTableId)
                && assignments.equals(other.assignments);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(
                memberId,
                clientId,
                clientHost,
                memberEpoch,
                previousMemberEpoch,
                memberState,
                rebalanceTimeoutMs,
                serverAssignor,
                subscribedTables,
                boundTableId,
                assignments);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "PersistedMember{memberId="
                + memberId
                + ", clientId="
                + clientId
                + ", clientHost="
                + clientHost
                + ", memberEpoch="
                + memberEpoch
                + ", previousMemberEpoch="
                + previousMemberEpoch
                + ", memberState="
                + memberState
                + ", rebalanceTimeoutMs="
                + rebalanceTimeoutMs
                + ", serverAssignor="
                + serverAssignor
                + ", subscribedTables="
                + subscribedTables
                + ", boundTableId="
                + boundTableId
                + ", assignments="
                + assignments
                + '}';
    }
}
