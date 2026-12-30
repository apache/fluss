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

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Per-group futures returned by {@link Admin#describeConsumerGroups(java.util.Collection)}. */
@PublicEvolving
public final class DescribeConsumerGroupsResult {
    private final Map<String, CompletableFuture<ConsumerGroupDescription>> futures;

    /** Creates a result with a defensive copy of the group-to-future mapping. */
    public DescribeConsumerGroupsResult(
            Map<String, CompletableFuture<ConsumerGroupDescription>> futures) {
        this.futures = Collections.unmodifiableMap(new LinkedHashMap<>(checkNotNull(futures)));
    }

    /** Returns one future per distinct requested group, including groups that failed. */
    public Map<String, CompletableFuture<ConsumerGroupDescription>> describedGroups() {
        return futures;
    }

    /** Returns the group's future, or null if the group was not requested. */
    @Nullable
    public CompletableFuture<ConsumerGroupDescription> describedGroup(String groupId) {
        return futures.get(groupId);
    }

    /**
     * Returns an immutable map of descriptions once all groups succeed. If any group fails, the
     * aggregate future fails and individual results remain available through {@link
     * #describedGroups()}.
     */
    public CompletableFuture<Map<String, ConsumerGroupDescription>> all() {
        return CompletableFuture.allOf(futures.values().toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            Map<String, ConsumerGroupDescription> descriptions =
                                    new LinkedHashMap<>();
                            futures.forEach((id, future) -> descriptions.put(id, future.join()));
                            return Collections.unmodifiableMap(descriptions);
                        });
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        return obj instanceof DescribeConsumerGroupsResult
                && futures.equals(((DescribeConsumerGroupsResult) obj).futures);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return futures.hashCode();
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "DescribeConsumerGroupsResult{futures=" + futures + '}';
    }
}
