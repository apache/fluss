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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.messages.PbListOffsetsRespForBucket;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.rpc.protocol.Errors;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeListOffsetsRequest;
import static org.apache.fluss.utils.ExceptionUtils.rethrow;
import static org.apache.fluss.utils.ExceptionUtils.stripFutureException;

/**
 * Resolves a log scanner's latest-offset subscriptions and resets using asynchronous ListOffsets
 * requests.
 */
final class OffsetFetcher implements AutoCloseable {

    private static final long RETRY_BACKOFF_MS = 100L;

    private final LogScannerStatus logScannerStatus;
    private final MetadataUpdater metadataUpdater;
    private final Consumer<Collection<TableBucket>> refreshMetadata;
    private final Executor completionExecutor;
    private final LogFetchBuffer logFetchBuffer;

    // Callbacks that have already checked this flag may finish after close.
    private volatile boolean closed;

    OffsetFetcher(
            LogScannerStatus logScannerStatus,
            MetadataUpdater metadataUpdater,
            Consumer<Collection<TableBucket>> refreshMetadata,
            Executor completionExecutor,
            LogFetchBuffer logFetchBuffer) {
        this.logScannerStatus = logScannerStatus;
        this.metadataUpdater = metadataUpdater;
        this.refreshMetadata = refreshMetadata;
        this.completionExecutor = completionExecutor;
        this.logFetchBuffer = logFetchBuffer;
    }

    /**
     * Resolves explicit seeks before changing any position, with one request per partition and
     * leader.
     */
    Map<TableBucket, Long> listOffsets(Set<TableBucket> buckets, OffsetSpec spec, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        refreshMetadata.accept(buckets);
        Cluster cluster = metadataUpdater.getCluster();
        Map<TableOrPartition, Map<Integer, List<TableBucket>>> groups = new HashMap<>();
        for (TableBucket bucket : buckets) {
            Integer leader = cluster.leaderFor(bucket);
            if (leader == null) {
                throw new LeaderNotAvailableException("No leader for bucket " + bucket);
            }
            groups.computeIfAbsent(
                            TableOrPartition.of(bucket.getTableId(), bucket.getPartitionId()),
                            ignored -> new HashMap<>())
                    .computeIfAbsent(leader, ignored -> new ArrayList<>())
                    .add(bucket);
        }
        List<CompletableFuture<Map<TableBucket, Long>>> requests = new ArrayList<>();
        for (Map<Integer, List<TableBucket>> leaders : groups.values()) {
            leaders.forEach(
                    (leader, group) ->
                            requests.add(
                                    requestOffsets(leader, cluster, group, spec)
                                            .thenApply(
                                                    response ->
                                                            readOffsets(group.get(0), response))));
        }
        Map<TableBucket, Long> result = new HashMap<>();
        try {
            for (CompletableFuture<Map<TableBucket, Long>> request : requests) {
                result.putAll(
                        request.get(
                                Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS));
            }
        } catch (java.util.concurrent.TimeoutException e) {
            throw new TimeoutException("Timed out resolving scanner positions", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlussRuntimeException("Interrupted resolving scanner positions", e);
        } catch (ExecutionException e) {
            rethrow(stripFutureException(e));
        }
        if (!result.keySet().equals(buckets)) {
            throw new IllegalStateException("Incomplete ListOffsets response for " + buckets);
        }
        return result;
    }

    private CompletableFuture<ListOffsetsResponse> requestOffsets(
            int leader, Cluster cluster, Collection<TableBucket> buckets, OffsetSpec spec) {
        TabletServerGateway gateway = metadataUpdater.newTabletServerClientForNode(leader);
        if (gateway == null) {
            throw new LeaderNotAvailableException("No tablet server for leader " + leader);
        }
        // TableOrPartition contains only the partition id for partitioned data. Use an actual
        // bucket to preserve both ids when constructing the request and interpreting its result.
        TableBucket first = buckets.iterator().next();
        List<Integer> ids = new ArrayList<>(buckets.size());
        buckets.forEach(bucket -> ids.add(bucket.getBucket()));
        ListOffsetsRequest request =
                makeListOffsetsRequest(
                        first.getTableId(), first.getPartitionId(), ids, spec, cluster);
        return gateway.listOffsets(request);
    }

    private static Map<TableBucket, Long> readOffsets(
            TableBucket first, ListOffsetsResponse response) {
        Map<TableBucket, Long> offsets = new HashMap<>();
        for (PbListOffsetsRespForBucket result : response.getBucketsRespsList()) {
            ApiError error = ApiError.fromErrorMessage(result);
            if (error.isFailure()) {
                throw error.exception();
            }
            if (result.hasOffset() && result.getOffset() >= 0) {
                offsets.put(
                        new TableBucket(
                                first.getTableId(), first.getPartitionId(), result.getBucketId()),
                        result.getOffset());
            }
        }
        return offsets;
    }

    /** Called by poll while it holds the scanner's guard against concurrent close. */
    void resetPositionsIfNeeded() {
        Map<TableBucket, BucketScanStatus> resets =
                logScannerStatus.beginOffsetResets(System.currentTimeMillis());
        if (resets.isEmpty()) {
            return;
        }
        Map<TableOrPartition, Map<TableBucket, BucketScanStatus>> groups = new HashMap<>();
        resets.forEach(
                (bucket, assignment) ->
                        groups.computeIfAbsent(
                                        TableOrPartition.of(
                                                bucket.getTableId(), bucket.getPartitionId()),
                                        ignored -> new HashMap<>())
                                .put(bucket, assignment));
        // Send requests to all known leaders before waiting for any missing route.
        List<Map<TableBucket, BucketScanStatus>> missingGroups = new ArrayList<>();
        for (Map<TableBucket, BucketScanStatus> group : groups.values()) {
            Map<TableBucket, BucketScanStatus> missing = sendToKnownLeaders(group);
            if (!missing.isEmpty()) {
                missingGroups.add(missing);
            }
        }
        missingGroups.forEach(this::refreshAndSendLatestOffsets);
    }

    /** Sends one request per leader and returns the buckets whose routes are still missing. */
    private Map<TableBucket, BucketScanStatus> sendToKnownLeaders(
            Map<TableBucket, BucketScanStatus> group) {
        Cluster cluster = metadataUpdater.getCluster();
        Map<Integer, Map<TableBucket, BucketScanStatus>> byLeader = new HashMap<>();
        Map<TableBucket, BucketScanStatus> missing = new HashMap<>();
        group.forEach(
                (bucket, assignment) -> {
                    Integer leader = cluster.leaderFor(bucket);
                    if (leader == null) {
                        missing.put(bucket, assignment);
                    } else {
                        byLeader.computeIfAbsent(leader, ignored -> new HashMap<>())
                                .put(bucket, assignment);
                    }
                });
        byLeader.forEach((leader, buckets) -> sendLatestOffsetsToLeader(leader, cluster, buckets));
        return missing;
    }

    private void refreshAndSendLatestOffsets(Map<TableBucket, BucketScanStatus> missing) {
        try {
            refreshMetadata.accept(missing.keySet());
            sendToKnownLeaders(missing)
                    .forEach(
                            (bucket, assignment) ->
                                    failOffsetReset(
                                            bucket,
                                            assignment,
                                            new LeaderNotAvailableException(
                                                    "No leader for bucket " + bucket)));
        } catch (Exception e) {
            missing.forEach((bucket, assignment) -> failOffsetReset(bucket, assignment, e));
        }
    }

    private void sendLatestOffsetsToLeader(
            int leader, Cluster cluster, Map<TableBucket, BucketScanStatus> assignments) {
        if (closed) {
            return;
        }
        TableBucket first = assignments.keySet().iterator().next();
        try {
            requestOffsets(leader, cluster, assignments.keySet(), new OffsetSpec.LatestSpec())
                    .whenCompleteAsync(
                            (response, error) -> {
                                if (error != null) {
                                    assignments.forEach(
                                            (bucket, assignment) ->
                                                    failOffsetReset(bucket, assignment, error));
                                } else {
                                    handleLatestOffsets(first, assignments, response);
                                }
                            },
                            completionExecutor);
        } catch (Exception e) {
            assignments.forEach((bucket, assignment) -> failOffsetReset(bucket, assignment, e));
        }
    }

    private void handleLatestOffsets(
            TableBucket first,
            Map<TableBucket, BucketScanStatus> assignments,
            ListOffsetsResponse response) {
        if (closed) {
            return;
        }
        for (PbListOffsetsRespForBucket result : response.getBucketsRespsList()) {
            TableBucket bucket =
                    new TableBucket(
                            first.getTableId(), first.getPartitionId(), result.getBucketId());
            BucketScanStatus assignment = assignments.remove(bucket);
            if (assignment == null) {
                continue;
            }
            if (result.hasErrorCode() && result.getErrorCode() != Errors.NONE.code()) {
                failOffsetReset(bucket, assignment, ApiError.fromErrorMessage(result).exception());
            } else if (result.hasOffset() && result.getOffset() >= 0) {
                logScannerStatus.completeOffsetReset(bucket, assignment, result.getOffset());
            } else {
                failOffsetReset(
                        bucket,
                        assignment,
                        new IllegalStateException("Missing latest offset for " + bucket));
            }
        }
        assignments.forEach(
                (bucket, assignment) ->
                        failOffsetReset(
                                bucket,
                                assignment,
                                new IllegalStateException(
                                        "ListOffsets response omitted " + bucket)));
        logFetchBuffer.signalOffsetReset();
    }

    private void failOffsetReset(TableBucket bucket, BucketScanStatus assignment, Throwable error) {
        if (closed) {
            return;
        }
        Throwable cause = stripFutureException(error);
        boolean staleRoute =
                cause instanceof InvalidMetadataException
                        || cause instanceof InvalidBucketRoutingException;
        boolean retry = staleRoute || cause instanceof RetriableException;
        long retryAtMs = retry ? System.currentTimeMillis() + RETRY_BACKOFF_MS : 0L;
        if (logScannerStatus.failOffsetReset(bucket, assignment, retry ? null : cause, retryAtMs)) {
            if (staleRoute) {
                metadataUpdater
                        .getBucketLocation(bucket)
                        .map(BucketLocation::getPhysicalTablePath)
                        .ifPresent(
                                path ->
                                        metadataUpdater.invalidPhysicalTableBucketMeta(
                                                Collections.singleton(path)));
            }
            logFetchBuffer.signalOffsetReset();
        }
    }

    @Override
    public void close() {
        closed = true;
    }
}
