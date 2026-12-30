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

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Immutable state filter for {@link Admin#listConsumerGroups(ListConsumerGroupsOptions)}. */
@PublicEvolving
public final class ListConsumerGroupsOptions {
    private final Set<ConsumerGroupState> states;

    /** Creates options that include all group states. */
    public ListConsumerGroupsOptions() {
        this.states = Collections.emptySet();
    }

    private ListConsumerGroupsOptions(Set<ConsumerGroupState> states) {
        this.states =
                states.isEmpty()
                        ? Collections.emptySet()
                        : Collections.unmodifiableSet(EnumSet.copyOf(states));
    }

    /**
     * Returns new options that select groups in any of the given states.
     *
     * @param states the selected states, or an empty set to include all states
     * @return a new immutable filter
     */
    public ListConsumerGroupsOptions inStates(Set<ConsumerGroupState> states) {
        return new ListConsumerGroupsOptions(checkNotNull(states));
    }

    /** Returns the selected states, or an empty set if all states are included. */
    public Set<ConsumerGroupState> states() {
        return states;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        return obj instanceof ListConsumerGroupsOptions
                && states.equals(((ListConsumerGroupsOptions) obj).states);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return states.hashCode();
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "ListConsumerGroupsOptions{states=" + states + '}';
    }
}
