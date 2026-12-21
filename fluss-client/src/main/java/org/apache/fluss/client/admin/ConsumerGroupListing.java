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

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A group visible to the caller in a cluster-wide listing. */
@PublicEvolving
public final class ConsumerGroupListing {
    private final String groupId;
    private final ConsumerGroupState state;
    private final boolean simpleConsumerGroup;

    /**
     * Creates a group listing.
     *
     * @param groupId the group ID
     * @param state the group state reported by the owner
     * @param simpleConsumerGroup whether the group commits offsets without managed membership
     */
    public ConsumerGroupListing(
            String groupId, ConsumerGroupState state, boolean simpleConsumerGroup) {
        this.groupId = checkNotNull(groupId);
        this.state = checkNotNull(state);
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
        if (!(obj instanceof ConsumerGroupListing)) {
            return false;
        }
        ConsumerGroupListing that = (ConsumerGroupListing) obj;
        return groupId.equals(that.groupId)
                && state == that.state
                && simpleConsumerGroup == that.simpleConsumerGroup;
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(groupId, state, simpleConsumerGroup);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "ConsumerGroupListing{groupId="
                + groupId
                + ", state="
                + state
                + ", simpleConsumerGroup="
                + simpleConsumerGroup
                + '}';
    }
}
