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

package org.apache.fluss.server.log;

import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.PbBucketOffset;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;

/** List offsets param. */
public class ListOffsetsParam {
    /**
     * Earliest offset type. If the list offsets request come from client, it represents listing the
     * lowest offset of LocalLogStartOffset and RemoteLogStartOffset. Otherwise, the request come
     * from follower, it represents listing LocalLogStartOffset.
     */
    public static final int EARLIEST_OFFSET_TYPE = 0;
    /**
     * Latest offset type. If the list offsets request come from client, it represents listing
     * HighWatermark. otherwise, the request come from follower, it represents listing
     * LocalLogEndOffset.
     */
    public static final int LATEST_OFFSET_TYPE = 1;

    /**
     * Timestamp offset type. It means list offset based on the startTimestamp. If this type is
     * setting, the {@link #startTimestamp} cannot be null.
     */
    public static final int TIMESTAMP_OFFSET_TYPE = 2;

    /** The offset type indicate the end offset snapshot when become leader. */
    public static final int LEADER_END_OFFSET_SNAPSHOT_TYPE = 3;

    private final int followerServerId;
    private final Integer offsetType;
    private @Nullable final Long startTimestamp;
    private final Map<Integer, Long> splitStarts;
    private final boolean remoteFirst;

    /** Decodes the optional segment boundary hints for client high watermark requests. */
    public ListOffsetsParam(ListOffsetsRequest request) {
        this.followerServerId = request.getFollowerServerId();
        this.offsetType = request.hasOffsetType() ? request.getOffsetType() : null;
        this.startTimestamp = request.hasStartTimestamp() ? request.getStartTimestamp() : null;
        this.remoteFirst =
                request.hasReadPreference()
                        && request.getReadPreference()
                                == FetchLogReadPreference.REMOTE_FIRST.value();
        if (request.getCommittedOffsetsCount() == 0) {
            this.splitStarts = Collections.emptyMap();
        } else {
            this.splitStarts = new HashMap<>();
            for (PbBucketOffset offset : request.getCommittedOffsetsList()) {
                if (offset.hasLogEndOffset()) {
                    splitStarts.put(offset.getBucketId(), offset.getLogEndOffset());
                }
            }
        }
    }

    public ListOffsetsParam(
            int followerServerId, Integer offsetType, @Nullable Long startTimestamp) {
        this.followerServerId = followerServerId;
        this.offsetType = offsetType;
        this.startTimestamp = startTimestamp;
        this.splitStarts = Collections.emptyMap();
        this.remoteFirst = false;
    }

    /** Returns the start of the planning interval, or -1 for an ordinary offset lookup. */
    public long splitStart(int bucket) {
        return splitStarts.getOrDefault(bucket, -1L);
    }

    /** Whether the scanner prefers remote WAL where both copies are available. */
    public boolean remoteFirst() {
        return remoteFirst;
    }

    public int getFollowerServerId() {
        return followerServerId;
    }

    public int getOffsetType() {
        return offsetType;
    }

    public OptionalLong startTimestamp() {
        return startTimestamp == null ? OptionalLong.empty() : OptionalLong.of(startTimestamp);
    }

    @Override
    public String toString() {
        return "ListOffsetsParam{"
                + "followerServerId="
                + followerServerId
                + ", offsetType="
                + offsetType
                + ", startTimestamp="
                + startTimestamp
                + '}';
    }
}
