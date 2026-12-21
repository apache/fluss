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

import org.apache.fluss.annotation.Internal;

import javax.annotation.Nullable;

/** Structure used for lower level reads. */
@Internal
public class LogReadInfo {

    private final FetchDataInfo fetchedData;
    private final long highWatermark;
    @Nullable private final Long syncIndexWatermark;
    private final long logEndOffset;
    private final long minRetainOffset;
    private final long allIndexAckedOffset;

    /** Creates a log read result with -1 for each omitted follower offset. */
    public LogReadInfo(
            FetchDataInfo fetchedData,
            long highWatermark,
            long logEndOffset,
            long minRetainOffset,
            long allIndexAckedOffset,
            @Nullable Long syncIndexWatermark) {
        this.fetchedData = fetchedData;
        this.highWatermark = highWatermark;
        this.syncIndexWatermark = syncIndexWatermark;
        this.logEndOffset = logEndOffset;
        this.minRetainOffset = minRetainOffset;
        this.allIndexAckedOffset = allIndexAckedOffset;
    }

    public FetchDataInfo getFetchedData() {
        return fetchedData;
    }

    public long getHighWatermark() {
        return highWatermark;
    }

    /** Returns the exclusive read limit for SYNC requests, otherwise null. */
    @Nullable
    public Long getSyncIndexWatermark() {
        return syncIndexWatermark;
    }

    public long getLogEndOffset() {
        return logEndOffset;
    }

    /** Returns the leader's safe WAL retention boundary, or -1 if absent. */
    public long getMinRetainOffset() {
        return minRetainOffset;
    }

    /**
     * Returns the exclusive end of the source prefix acknowledged by every secondary index,
     * including ASYNC indexes. Zero is valid and -1 indicates an absent field.
     */
    public long getAllIndexAckedOffset() {
        return allIndexAckedOffset;
    }

    @Override
    public String toString() {
        return "LogReadInfo("
                + "fetchedData="
                + fetchedData
                + ", highWatermark="
                + highWatermark
                + ", syncIndexWatermark="
                + syncIndexWatermark
                + ", logEndOffset="
                + logEndOffset
                + ", minRetainOffset="
                + minRetainOffset
                + ", allIndexAckedOffset="
                + allIndexAckedOffset
                + ')';
    }
}
