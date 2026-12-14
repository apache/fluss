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

package org.apache.fluss.rpc.entity;

import org.apache.fluss.annotation.Internal;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** WAL retention and optional index progress returned by a leader to a KV follower. */
@Internal
public final class FollowerFetchOffsets {
    private final long minRetainOffset;
    private final long allIndexAckedOffset;

    private FollowerFetchOffsets(long minRetainOffset, long allIndexAckedOffset) {
        this.minRetainOffset = minRetainOffset;
        this.allIndexAckedOffset = allIndexAckedOffset;
    }

    /** Creates a retention boundary without index progress. */
    public static FollowerFetchOffsets of(long minRetainOffset) {
        return of(minRetainOffset, -1L);
    }

    /** Creates follower offsets, using -1 for absent index progress. */
    public static FollowerFetchOffsets of(long minRetainOffset, long allIndexAckedOffset) {
        checkArgument(
                minRetainOffset >= 0,
                "Min retain offset must be non-negative: %s",
                minRetainOffset);
        checkArgument(
                allIndexAckedOffset >= -1L,
                "All-index acknowledged offset must be at least -1: %s",
                allIndexAckedOffset);
        return new FollowerFetchOffsets(minRetainOffset, allIndexAckedOffset);
    }

    /** Returns the leader-computed WAL retention boundary. */
    public long getMinRetainOffset() {
        return minRetainOffset;
    }

    /** Returns whether the leader supplied index progress. */
    public boolean hasAllIndexAckedOffset() {
        return allIndexAckedOffset >= 0;
    }

    /** Returns the exclusive offset acknowledged by all indexes, or -1 if absent. */
    public long getAllIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof FollowerFetchOffsets)) {
            return false;
        }
        FollowerFetchOffsets other = (FollowerFetchOffsets) obj;
        return minRetainOffset == other.minRetainOffset
                && allIndexAckedOffset == other.allIndexAckedOffset;
    }

    @Override
    public int hashCode() {
        return Objects.hash(minRetainOffset, allIndexAckedOffset);
    }

    @Override
    public String toString() {
        return "FollowerFetchOffsets{minRetainOffset="
                + minRetainOffset
                + ", allIndexAckedOffset="
                + allIndexAckedOffset
                + '}';
    }
}
