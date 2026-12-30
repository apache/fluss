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

package org.apache.fluss.server.replica.delay;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogOffsetMetadata;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.ReplicaManager.LogReadResult;
import org.apache.fluss.server.utils.timer.TimerTask;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A delayed fetch log operation that can be created by the {@link ReplicaManager} and watched in
 * the delayed fetch log operation manager. delayed fetch log operation can be sent by {@link
 * FetchLogRequest}.
 */
public class DelayedFetchLog extends DelayedOperation {

    private static final Logger LOG = LoggerFactory.getLogger(DelayedFetchLog.class);
    private static final int COMPLETE_NOW = -1;

    private final FetchParams params;
    private final ReplicaManager replicaManager;
    private final Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap;
    private final Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback;
    private final TabletServerMetricGroup serverMetricGroup;
    @Nullable private final UserContext userContext;
    private final long lingerMs;
    @Nullable private final DelayedFetchLingerTimer lingerTimer;
    private final long maxWaitDeadlineMs;
    private final long effectiveMinFetchBytes;
    @GuardedBy("lock")
    private boolean initialized = false;

    @GuardedBy("lock")
    private long totalAccumulatedBytes = 0L;

    @Nullable private volatile TimerTask lingerTask;

    public DelayedFetchLog(
            FetchParams params,
            ReplicaManager replicaManager,
            Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback,
            TabletServerMetricGroup serverMetricGroup,
            @Nullable UserContext userContext) {
        this(
                params,
                replicaManager,
                fetchBucketStatusMap,
                responseCallback,
                serverMetricGroup,
                userContext,
                FetchParams.DEFAULT_LINGER_MS,
                null);
    }

    public DelayedFetchLog(
            FetchParams params,
            ReplicaManager replicaManager,
            Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback,
            TabletServerMetricGroup serverMetricGroup,
            @Nullable UserContext userContext,
            long lingerMs,
            @Nullable DelayedFetchLingerTimer lingerTimer) {
        super(params.maxWaitMs());
        this.params = params;
        this.replicaManager = replicaManager;
        this.fetchBucketStatusMap = fetchBucketStatusMap;
        this.responseCallback = responseCallback;
        this.serverMetricGroup = serverMetricGroup;
        this.userContext = userContext;
        this.lingerMs = lingerMs;
        this.lingerTimer = lingerTimer;
        this.maxWaitDeadlineMs =
                lingerTimer != null
                        ? lingerTimer.clock().milliseconds() + params.maxWaitMs()
                        : -1L;
        this.effectiveMinFetchBytes =
                params.requestMaxFetchBytes() > 0
                        ? Math.min(params.minFetchBytes(), params.requestMaxFetchBytes())
                        : params.minFetchBytes();
    }

    /** Upon completion, read whatever data is available and pass to the complete callback. */
    @Override
    public void onComplete() {
        TimerTask task = this.lingerTask;
        if (task != null) {
            task.cancel();
        }
        Map<TableBucket, FetchLogResultForBucket> result = new HashMap<>();

        Map<TableBucket, FetchReqInfo> reFetchBuckets = new LinkedHashMap<>();
        for (Map.Entry<TableBucket, FetchBucketStatus> fetchBucketStatusEntry :
                fetchBucketStatusMap.entrySet()) {
            FetchBucketStatus fetchBucketStatus = fetchBucketStatusEntry.getValue();
            TableBucket tb = fetchBucketStatusEntry.getKey();
            if (fetchBucketStatus.previousFetchLogResultForBucket.fetchFromRemote()) {
                result.put(tb, fetchBucketStatus.previousFetchLogResultForBucket);
            } else {
                reFetchBuckets.put(tb, fetchBucketStatus.fetchReqInfo);
            }
        }

        // re-fetch data.
        Map<TableBucket, LogReadResult> reReadResult =
                replicaManager.readFromLog(params, reFetchBuckets, userContext, false);
        reReadResult.forEach((key, value) -> result.put(key, value.getFetchLogResultForBucket()));
        replicaManager.recordFetchResponseMetrics(params, result, userContext);
        responseCallback.accept(result);
    }

    /**
     * The delayed fetch operation can be completed if:
     *
     * <ul>
     *   <li>Case A: The server is no longer the leader for some buckets it tries to fetch
     *   <li>Case B: The replica is no longer available on this server
     *   <li>Case C: This server doesn't know of some buckets it tries to fetch
     *   <li>Case D: The fetch offset locates not on the last segment of the log
     *   <li>Case E: The accumulated bytes from all the fetching buckets exceeds the minimum bytes
     * </ul>
     *
     * <p>Upon completion, should return whatever data is available for each valid bucket.
     */
    @Override
    public boolean tryComplete() {
        totalAccumulatedBytes = 0L;
        for (Map.Entry<TableBucket, FetchBucketStatus> entry : fetchBucketStatusMap.entrySet()) {
            TableBucket tb = entry.getKey();
            FetchBucketStatus fetchBucketStatus = entry.getValue();
            int bytesAvailable = evaluateBucketBytesOrComplete(tb, fetchBucketStatus);
            if (bytesAvailable == COMPLETE_NOW) {
                return true;
            }
            fetchBucketStatus.cachedAvailableBytes = bytesAvailable;
            totalAccumulatedBytes += bytesAvailable;
            if (totalAccumulatedBytes >= effectiveMinFetchBytes) {
                return forceComplete();
            }
        }
        initialized = true;
        return maybeCompleteOrScheduleLinger();
    }

    @Override
    public boolean tryComplete(Object key) {
        if (!initialized || !(key instanceof DelayedTableBucketKey)) {
            return tryComplete();
        }
        TableBucket tb = ((DelayedTableBucketKey) key).getTableBucket();
        FetchBucketStatus status = fetchBucketStatusMap.get(tb);
        if (status == null) {
            return false;
        }
        int bytesAvailable = evaluateBucketBytesOrComplete(tb, status);
        if (bytesAvailable == COMPLETE_NOW) {
            return true;
        }
        totalAccumulatedBytes += (long) bytesAvailable - status.cachedAvailableBytes;
        status.cachedAvailableBytes = bytesAvailable;
        if (totalAccumulatedBytes >= effectiveMinFetchBytes) {
            return forceComplete();
        }
        return maybeCompleteOrScheduleLinger();
    }

    private boolean maybeCompleteOrScheduleLinger() {
        if (totalAccumulatedBytes <= 0L || lingerMs < 0L) {
            return false;
        }
        if (lingerMs == 0L) {
            return forceComplete();
        }
        if (lingerTimer == null) {
            return false;
        }
        long nowMs = lingerTimer.clock().milliseconds();
        long remainingMaxWaitMs = maxWaitDeadlineMs - nowMs;
        if (remainingMaxWaitMs <= 0L) {
            return forceComplete();
        }
        if (lingerTask == null && lingerMs < remainingMaxWaitMs) {
            TimerTask task =
                    new TimerTask(lingerMs) {
                        @Override
                        public void run() {
                            forceComplete();
                        }
                    };
            lingerTask = task;
            lingerTimer.schedule(task);
            if (isCompleted()) {
                task.cancel();
            }
        }
        return false;
    }

    private int evaluateBucketBytesOrComplete(
            TableBucket tb, FetchBucketStatus fetchBucketStatus) {
        LogOffsetMetadata fetchOffset = fetchBucketStatus.startOffsetMetadata;
        try {
            if (!fetchBucketStatus.previousFetchLogResultForBucket.fetchFromRemote()) {
                Replica replica = replicaManager.getReplicaOrException(tb);
                if (fetchOffset == LogOffsetMetadata.UNKNOWN_OFFSET_METADATA) {
                    // A remote-only range has no local position for the byte calculation.
                    long reqOffset = fetchBucketStatus.fetchReqInfo.getFetchOffset();
                    if (reqOffset == FetchParams.FETCH_FROM_EARLIEST_OFFSET) {
                        reqOffset = replica.getLogStartOffset();
                    }
                    if (params.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK
                            && replica.fetchVisibleEndOffset(params, replica.getLogHighWatermark())
                                    > reqOffset) {
                        forceComplete();
                        return COMPLETE_NOW;
                    }
                    return 0;
                }
                LogOffsetMetadata endOffset = replica.fetchEndOffsetMetadata(params);
                if (params.isolation() == FetchIsolation.SYNC_INDEX_WATERMARK
                        && endOffset.getMessageOffset() <= fetchOffset.getMessageOffset()) {
                    return 0;
                }

                // Go directly to the check for Case E if the log offsets are the same. If
                // the log segment has just rolled, then the high watermark offset will remain
                // the same but be on the old segment, which would incorrectly be seen as an
                // instance of Case D.
                if (endOffset.getMessageOffset() != fetchOffset.getMessageOffset()) {
                    if (endOffset.onOlderSegment(fetchOffset)) {
                        // Case D, this can happen when the new fetch log operation is on a
                        // truncated leader.
                        LOG.debug(
                                "Satisfying delayed fetch log since it is fetching later segments of bucket {}.",
                                tb);
                        forceComplete();
                        return COMPLETE_NOW;
                    } else if (fetchOffset.onOlderSegment(endOffset)) {
                        // Case D, this can happen when the fetch operation is falling behind
                        // the current segment or the bucket has just rolled a new segment.
                        LOG.debug(
                                "Satisfying delayed fetch log since it is fetching older segments of bucket {}.",
                                tb);
                        forceComplete();
                        return COMPLETE_NOW;
                    } else if (fetchOffset.getMessageOffset() < endOffset.getMessageOffset()) {
                        // We take the bucket fetch size as upper bound when accumulating the
                        // bytes.
                        return Math.min(
                                endOffset.positionDiff(fetchOffset),
                                fetchBucketStatus.fetchReqInfo.getMaxBytes());
                    }
                }
            }
        } catch (NotLeaderOrFollowerException e) {
            // case A and B.
            LOG.debug(
                    "TabletServer is no longer the leader or follower of table-bucket {}, satisfy delayFetchLog immediately.",
                    tb);
            forceComplete();
            return COMPLETE_NOW;
        } catch (UnknownTableOrBucketException e) {
            // case C
            LOG.debug(
                    "TabletServer os mp longer knows of table-bucket {}, satisfy delayFetchLog immediately.",
                    tb);
            forceComplete();
            return COMPLETE_NOW;
        } catch (IOException e) {
            LOG.debug(
                    "There is an storage exception append for table-bucket {}, satisfy delayFetchLog immediately.",
                    tb,
                    e);
            forceComplete();
            return COMPLETE_NOW;
        }
        return 0;
    }

    @Override
    public void onExpiration() {
        if (params.isFromFollower()) {
            serverMetricGroup.delayedFetchFromFollowerExpireCount().inc();
        } else {
            serverMetricGroup.delayedFetchFromClientExpireCount().inc();
        }
    }

    @Override
    public String toString() {
        return "DelayedFetchLog{"
                + "params="
                + params
                + ", numBuckets="
                + fetchBucketStatusMap.size()
                + '}';
    }

    /** The status of a bucket in a delayed log fetch operation. */
    public static final class FetchBucketStatus {
        private final FetchReqInfo fetchReqInfo;
        private final LogOffsetMetadata startOffsetMetadata;
        private final FetchLogResultForBucket previousFetchLogResultForBucket;
        // Guarded by DelayedFetchLog's lock.
        int cachedAvailableBytes = 0;

        public FetchBucketStatus(
                FetchReqInfo fetchReqInfo,
                LogOffsetMetadata startOffsetMetadata,
                FetchLogResultForBucket previousFetchLogResultForBucket) {
            this.fetchReqInfo = fetchReqInfo;
            this.startOffsetMetadata = startOffsetMetadata;
            this.previousFetchLogResultForBucket = previousFetchLogResultForBucket;
        }

        @Override
        public String toString() {
            return "FetchBucketStatus{"
                    + "fetchData="
                    + fetchReqInfo
                    + ", startOffsetMetadata="
                    + startOffsetMetadata
                    + ", previousFetchLogResultForBucket="
                    + previousFetchLogResultForBucket
                    + '}';
        }
    }
}
