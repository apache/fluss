/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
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
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.ReplicaManager.LogReadResult;
import org.apache.fluss.server.replica.delay.DelayedFetchLingerTimer;
import org.apache.fluss.server.replica.delay.DelayedFetchLog;
import org.apache.fluss.server.replica.delay.DelayedFetchLog.FetchBucketStatus;
import org.apache.fluss.server.replica.delay.DelayedOperationManager;
import org.apache.fluss.server.replica.delay.DelayedTableBucketKey;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Handles creating delayed fetch operations for a completed initial fetch read, including
 * two-phase linger wiring. Extracted from {@link ReplicaManager} to keep its size within the
 * Checkstyle file-length limit.
 */
final class DelayedFetchLogHandler {

    private DelayedFetchLogHandler() {}

    static void maybeAddDelayedFetchLog(
            ReplicaManager replicaManager,
            DelayedOperationManager<DelayedFetchLog> delayedFetchLogManager,
            TabletServerMetricGroup serverMetricGroup,
            long replicaFetchLingerMs,
            DelayedFetchLingerTimer delayedFetchLingerTimer,
            FetchParams params,
            Map<TableBucket, FetchReqInfo> bucketFetchInfo,
            Map<TableBucket, LogReadResult> logReadResults,
            @Nullable UserContext userContext,
            Consumer<Map<TableBucket, FetchLogResultForBucket>> responseCallback) {
        long bytesReadable = 0;
        boolean errorReadingData = false;
        boolean hasFetchFromLocal = false;
        boolean hasFetchFromRemote = false;
        Map<TableBucket, FetchBucketStatus> fetchBucketStatusMap = new LinkedHashMap<>();
        Map<TableBucket, FetchLogResultForBucket> expectedErrorBuckets = new HashMap<>();
        for (Map.Entry<TableBucket, LogReadResult> logReadResultEntry : logReadResults.entrySet()) {
            TableBucket tb = logReadResultEntry.getKey();
            LogReadResult logReadResult = logReadResultEntry.getValue();
            FetchLogResultForBucket fetchLogResultForBucket =
                    logReadResult.getFetchLogResultForBucket();
            if (fetchLogResultForBucket.failed()) {
                // Expected errors should not prevent other buckets from being delayed.
                Errors error = fetchLogResultForBucket.getError().error();
                if (isNonCriticalFetchError(error)) {
                    expectedErrorBuckets.put(tb, fetchLogResultForBucket);
                    continue;
                } else {
                    // Severe/unexpected error - short-circuit and return immediately
                    errorReadingData = true;
                    break;
                }
            }

            if (!fetchLogResultForBucket.fetchFromRemote()) {
                hasFetchFromLocal = true;
                bytesReadable += fetchLogResultForBucket.recordsOrEmpty().sizeInBytes();
            } else {
                hasFetchFromRemote = true;
            }

            fetchBucketStatusMap.put(
                    tb,
                    new FetchBucketStatus(
                            bucketFetchInfo.get(tb),
                            logReadResult.getLogOffsetMetadata(),
                            fetchLogResultForBucket));
        }

        long effectiveLingerMs =
                params.isFromFollower()
                        ? (params.lingerMs() >= 0L ? params.lingerMs() : replicaFetchLingerMs)
                        : params.lingerMs();
        long effectiveMinFetchBytes =
                params.requestMaxFetchBytes() > 0
                        ? Math.min(params.minFetchBytes(), params.requestMaxFetchBytes())
                        : params.minFetchBytes();
        if (!hasFetchFromLocal
                || hasFetchFromRemote
                || params.maxWaitMs() <= 0
                || bucketFetchInfo.isEmpty()
                || bytesReadable >= effectiveMinFetchBytes
                || (bytesReadable > 0 && effectiveLingerMs == 0L)
                || errorReadingData) {
            Map<TableBucket, FetchLogResultForBucket> resultMap =
                    logReadResults.entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey,
                                            entry ->
                                                    entry.getValue()
                                                            .getFetchLogResultForBucket()));
            replicaManager.recordFetchResponseMetrics(params, resultMap, userContext);
            responseCallback.accept(resultMap);
        } else {
            // need to put the fetch log request into delayed fetch log manager.
            DelayedFetchLog delayedFetchLog =
                    new DelayedFetchLog(
                            params,
                            replicaManager,
                            fetchBucketStatusMap,
                            delayedResponse -> {
                                // Merge expected error buckets with delayed response
                                delayedResponse.putAll(expectedErrorBuckets);
                                responseCallback.accept(delayedResponse);
                            },
                            serverMetricGroup,
                            userContext,
                            effectiveLingerMs,
                            delayedFetchLingerTimer);

            // try to complete the request immediately, otherwise put it into the
            // delayedFetchLogManager; this is because while the delayed fetch log operation is
            // being created, new requests may arrive and hence make this operation completable.
            delayedFetchLogManager.tryCompleteElseWatch(
                    delayedFetchLog,
                    fetchBucketStatusMap.keySet().stream()
                            .map(DelayedTableBucketKey::new)
                            .collect(Collectors.toList()));
        }
    }

    private static boolean isNonCriticalFetchError(Errors error) {
        return error == Errors.NOT_LEADER_OR_FOLLOWER
                || error == Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION;
    }
}
