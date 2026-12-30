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

import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.rpc.protocol.ReadMode;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Fetch data params. */
public final class FetchParams {
    /** Value -2L means we will fetch from log start offset. */
    public static final long FETCH_FROM_EARLIEST_OFFSET = -2L;

    /**
     * Default min fetch bytes, which means the fetch request will be satisfied even if no bytes
     * fetched.
     */
    public static final int DEFAULT_MIN_FETCH_BYTES = -1;

    /** Default max wait ms, which means the fetch request will be satisfied immediately. */
    public static final long DEFAULT_MAX_WAIT_MS = -1L;

    /**
     * Default max wait ms when log fetch minBytes set in {@link FetchLogRequest} but maxWaitMs not
     * set.
     */
    public static final long DEFAULT_MAX_WAIT_MS_WHEN_MIN_BYTES_ENABLE = 100L;

    /** Default linger ms, which means the linger is not explicitly configured. */
    public static final long DEFAULT_LINGER_MS = -1L;

    private final int replicaId;
    // Currently, FetchOnlyLeader can be set to false only for test,
    // which indicate that the client can read log data from follower.
    private final boolean fetchOnlyLeader;
    private final FetchIsolation fetchIsolation;
    private final int requestMaxFetchBytes;
    private final long lingerMs;

    // need to read at least one message
    private boolean minOneMessage;
    // max bytes to fetch
    private int maxFetchBytes;
    // the offset to start fetching from
    private long fetchOffset;
    // whether column projection is enabled
    private boolean projectionEnabled = false;
    // filter info per table (predicate + schema ID), null if no filters
    @Nullable private final Map<Long, FilterInfo> tableFilterInfoMap;
    // the lazily initialized projection util to read and project file logs
    @Nullable private FileLogProjection fileLogProjection;
    private final int minFetchBytes;
    private final long maxWaitMs;
    private final FetchLogReadPreference readPreference;
    // TODO: add more params like epoch etc.

    FetchParams(
            int replicaId,
            boolean fetchOnlyLeader,
            int maxFetchBytes,
            int minFetchBytes,
            long maxWaitMs,
            @Nullable Map<Long, FilterInfo> tableFilterInfoMap,
            FetchLogReadPreference readPreference,
            ReadMode readMode,
            long lingerMs) {
        this.replicaId = replicaId;
        this.fetchOnlyLeader = fetchOnlyLeader;
        this.requestMaxFetchBytes = maxFetchBytes;
        this.maxFetchBytes = maxFetchBytes;
        this.lingerMs = lingerMs;
        this.fetchIsolation =
                readMode == ReadMode.SYNC_INDEX_WATERMARK && replicaId < 0
                        ? FetchIsolation.SYNC_INDEX_WATERMARK
                        : FetchIsolation.of(replicaId >= 0);
        this.minOneMessage = true;
        this.fetchOffset = -1;
        this.minFetchBytes = minFetchBytes;
        this.maxWaitMs = maxWaitMs;
        this.tableFilterInfoMap = tableFilterInfoMap;
        this.readPreference = readPreference;
    }

    public void setCurrentFetch(
            long tableId,
            long fetchOffset,
            int maxFetchBytes,
            SchemaGetter schemaGetter,
            ArrowCompressionInfo compressionInfo,
            @Nullable int[] projectedFields,
            ProjectionPushdownCache projectionCache,
            Map<Integer, List<String>> variantFields) {
        this.fetchOffset = fetchOffset;
        this.maxFetchBytes = maxFetchBytes;
        if (projectedFields != null) {
            projectionEnabled = true;
            if (fileLogProjection == null) {
                fileLogProjection = new FileLogProjection(projectionCache);
            }

            fileLogProjection.setCurrentProjection(
                    tableId, schemaGetter, compressionInfo, projectedFields, variantFields);
        } else {
            projectionEnabled = false;
        }
    }

    /**
     * Resets the mutable per-bucket read state so the params can be reused for another read pass
     * of the same fetch request, e.g. when a delayed fetch re-reads after completion.
     */
    public void resetForNewReadPass() {
        this.maxFetchBytes = this.requestMaxFetchBytes;
        this.minOneMessage = true;
        this.fetchOffset = -1;
        this.projectionEnabled = false;
    }

    /**
     * Returns the projection util to read and project file logs. Returns null if there is no
     * projection registered for the current fetch.
     */
    @Nullable
    public FileLogProjection projection() {
        if (projectionEnabled) {
            return fileLogProjection;
        } else {
            return null;
        }
    }

    /** Returns the filter info for the given table, or null if no filter is registered. */
    @Nullable
    public FilterInfo getFilterInfo(long tableId) {
        if (tableFilterInfoMap == null) {
            return null;
        }
        return tableFilterInfoMap.get(tableId);
    }

    /**
     * Marks that at least one message has been read. This turns off the {@link #minOneMessage}
     * flag.
     */
    public void markReadOneMessage() {
        this.minOneMessage = false;
    }

    /**
     * Returns true if at least one message should be read. This is used to determine if the fetcher
     * should read at least one message even if the message size exceeds the {@link #maxFetchBytes}.
     */
    public boolean minOneMessage() {
        return minOneMessage;
    }

    public FetchIsolation isolation() {
        return fetchIsolation;
    }

    public int maxFetchBytes() {
        return maxFetchBytes;
    }

    /** Returns the request-level max fetch bytes, unaffected by per-bucket fetches. */
    public int requestMaxFetchBytes() {
        return requestMaxFetchBytes;
    }

    /** Returns the configured linger in milliseconds, or {@link #DEFAULT_LINGER_MS} if unset. */
    public long lingerMs() {
        return lingerMs;
    }

    public int minFetchBytes() {
        return minFetchBytes;
    }

    public long maxWaitMs() {
        return maxWaitMs;
    }

    public int replicaId() {
        return replicaId;
    }

    public boolean isFromFollower() {
        return replicaId >= 0;
    }

    public FetchLogReadPreference readPreference() {
        return readPreference;
    }

    public boolean isRemoteFirstClientFetch() {
        return !isFromFollower() && readPreference == FetchLogReadPreference.REMOTE_FIRST;
    }

    public boolean fetchOnlyLeader() {
        return isFromFollower() || fetchOnlyLeader;
    }

    public long fetchOffset() {
        return fetchOffset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FetchParams that = (FetchParams) o;
        return replicaId == that.replicaId
                && requestMaxFetchBytes == that.requestMaxFetchBytes
                && minFetchBytes == that.minFetchBytes
                && maxWaitMs == that.maxWaitMs
                && lingerMs == that.lingerMs
                && fetchIsolation == that.fetchIsolation
                && readPreference == that.readPreference
                && Objects.equals(tableFilterInfoMap, that.tableFilterInfoMap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                fetchIsolation,
                replicaId,
                requestMaxFetchBytes,
                minFetchBytes,
                maxWaitMs,
                lingerMs,
                tableFilterInfoMap,
                readPreference);
    }

    @Override
    public String toString() {
        return "FetchParams("
                + "replicaId="
                + replicaId
                + ", maxFetchBytes="
                + requestMaxFetchBytes
                + ", minFetchBytes="
                + minFetchBytes
                + ", maxWaitMs="
                + maxWaitMs
                + ", lingerMs="
                + lingerMs
                + ", tableFilterInfoMap="
                + tableFilterInfoMap
                + ", readPreference="
                + readPreference
                + ')';
    }
}
