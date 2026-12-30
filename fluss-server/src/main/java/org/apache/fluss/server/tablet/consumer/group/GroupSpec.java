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
import org.apache.fluss.metadata.TableBucket;

import java.util.Map;
import java.util.Set;

/**
 * Read-only input to a synchronous assignment, with subscriptions resolved to table generations.
 */
@Internal
public final class GroupSpec {
    private final Map<String, Set<Long>> subscriptions;
    private final Map<String, Set<TableBucket>> previousAssignment;

    /** Takes ownership of the subscriptions and previous target assignment. */
    public GroupSpec(
            Map<String, Set<Long>> subscriptions,
            Map<String, Set<TableBucket>> previousAssignment) {
        this.subscriptions = subscriptions;
        this.previousAssignment = previousAssignment;
    }

    /** Returns the eligible table IDs per member. */
    public Map<String, Set<Long>> subscriptions() {
        return subscriptions;
    }

    /** Returns the previous target, which can differ from ownership during reconciliation. */
    public Map<String, Set<TableBucket>> previousAssignment() {
        return previousAssignment;
    }
}
