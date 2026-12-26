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

package org.apache.fluss.server.replica;

import org.apache.fluss.metadata.TableBucket;

/**
 * Observes local replica transitions for {@code sys.consumer_offsets} synchronously while {@link
 * ReplicaManager} holds its replica state lock.
 *
 * <p>Listeners must only perform lightweight, non-blocking work, such as enqueueing an event for
 * their own event processor. They must not block or call back into {@link ReplicaManager}.
 */
public interface ReplicaLeadershipListener {
    /** The local replica became leader for the given epoch. */
    void onBecomeLeader(TableBucket bucket, int leaderEpoch);

    /** The local replica became a follower for the given leader epoch. */
    void onBecomeFollower(TableBucket bucket, int leaderEpoch);

    /** A hosted replica was stopped, with or without local deletion. */
    void onStopReplica(TableBucket bucket);
}
