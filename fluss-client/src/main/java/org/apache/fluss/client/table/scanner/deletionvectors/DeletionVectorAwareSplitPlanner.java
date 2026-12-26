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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.types.Tuple2;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.metadata.ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Plans a union read of lake and log data for tables with deletion vectors.
 *
 * <p>For each bucket, the planner fetches its deletion vectors, lake snapshot ID, and log offset
 * range from the bucket leader, and uses them to generate consistent lake and log splits.
 */
@Internal
public final class DeletionVectorAwareSplitPlanner {

    private static final int MAX_CONCURRENT_REQUESTS = 8;

    private final Admin admin;
    private final TablePath tablePath;
    private final LakeSource<LakeSplit> lakeSource;
    private final Duration retryTimeout;
    private final ExponentialBackoff retryBackoff = new ExponentialBackoff(100, 2, 5000, 0.2);

    /**
     * Creates a planner.
     *
     * @param lakeSource the lake source of the table, with the filters of the read already applied
     * @param retryTimeout how long to fetch the deletion vectors, including the retries of buckets
     *     whose leader is not ready or has moved
     */
    public DeletionVectorAwareSplitPlanner(
            Admin admin,
            TablePath tablePath,
            LakeSource<LakeSplit> lakeSource,
            Duration retryTimeout) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.lakeSource = lakeSource;
        this.retryTimeout = retryTimeout;
    }

    /**
     * Plans the splits of {@code buckets}. Data files of other buckets in the lake, such as those
     * of dropped partitions, are not planned.
     *
     * @param partitionNames the names of the buckets' partitions by id, empty if the table is not
     *     partitioned
     */
    public List<DeletionVectorAwareSplit> plan(
            Collection<TableBucket> buckets, Map<Long, String> partitionNames)
            throws IOException, InterruptedException {
        Map<TableBucket, DeletionVectors> deletionVectors = fetchDeletionVectors(buckets);
        List<DeletionVectorAwareSplit> splits = new ArrayList<>();
        planLakeSplits(deletionVectors, partitionNames, splits);
        planLogSplits(deletionVectors, splits);
        return splits;
    }

    private void planLakeSplits(
            Map<TableBucket, DeletionVectors> deletionVectors,
            Map<Long, String> partitionNames,
            List<DeletionVectorAwareSplit> splits)
            throws IOException {
        // the leaders may be on different lake snapshots
        Map<Long, Map<Tuple2<String, Integer>, TableBucket>> bucketsBySnapshot =
                new LinkedHashMap<>();
        for (Map.Entry<TableBucket, DeletionVectors> entry : deletionVectors.entrySet()) {
            long snapshotId = entry.getValue().getLakeSnapshotId();
            if (snapshotId >= 0) {
                TableBucket bucket = entry.getKey();
                bucketsBySnapshot
                        .computeIfAbsent(snapshotId, k -> new HashMap<>())
                        .put(
                                Tuple2.of(
                                        getPartitionName(bucket, partitionNames),
                                        bucket.getBucket()),
                                bucket);
            }
        }
        for (Map.Entry<Long, Map<Tuple2<String, Integer>, TableBucket>> entry :
                bucketsBySnapshot.entrySet()) {
            long snapshotId = entry.getKey();
            for (LakeSplit lakeSplit : lakeSource.createPlanner(() -> snapshotId).plan()) {
                String partitionName = String.join(PARTITION_SPEC_SEPARATOR, lakeSplit.partition());
                TableBucket bucket =
                        entry.getValue().get(Tuple2.of(partitionName, lakeSplit.bucket()));
                if (bucket != null) {
                    splits.add(
                            new DeletionVectorAwareLakeSplit(
                                    bucket,
                                    lakeSplit,
                                    getSplitDeletionVectors(
                                            lakeSplit,
                                            deletionVectors.get(bucket).getLakeDeletionVectors())));
                }
            }
        }
    }

    private static void planLogSplits(
            Map<TableBucket, DeletionVectors> deletionVectors,
            List<DeletionVectorAwareSplit> splits) {
        for (Map.Entry<TableBucket, DeletionVectors> entry : deletionVectors.entrySet()) {
            long startOffset = entry.getValue().getLogStartOffset();
            long endOffset = entry.getValue().getLogEndOffset();
            if (startOffset < endOffset) {
                splits.add(
                        new DeletionVectorAwareLogSplit(
                                entry.getKey(),
                                startOffset,
                                endOffset,
                                entry.getValue().getLogDeletionVector()));
            }
        }
    }

    private static String getPartitionName(TableBucket bucket, Map<Long, String> partitionNames) {
        if (bucket.getPartitionId() == null) {
            return "";
        }
        return checkNotNull(
                partitionNames.get(bucket.getPartitionId()),
                "The partition name of bucket %s is missing.",
                bucket);
    }

    /** Returns the deletion vectors of the data files the split reads. */
    private static Map<String, byte[]> getSplitDeletionVectors(
            LakeSplit lakeSplit, Map<String, byte[]> bucketDeletionVectors) {
        List<String> fileNames = lakeSplit.fileNames();
        checkState(
                fileNames != null,
                "The lake split %s has no data file names, which tables with deletion vectors"
                        + " require.",
                lakeSplit);
        Map<String, byte[]> splitDeletionVectors = new HashMap<>();
        for (String fileName : fileNames) {
            byte[] deletionVector = bucketDeletionVectors.get(fileName);
            if (deletionVector != null) {
                splitDeletionVectors.put(fileName, deletionVector);
            }
        }
        return splitDeletionVectors;
    }

    /**
     * Fetches the deletion vectors of the buckets, and retries those whose leader is not ready or
     * has moved.
     */
    private Map<TableBucket, DeletionVectors> fetchDeletionVectors(Collection<TableBucket> buckets)
            throws IOException, InterruptedException {
        long deadlineNanos = System.nanoTime() + retryTimeout.toNanos();
        Map<TableBucket, DeletionVectors> fetched = new ConcurrentHashMap<>();
        Collection<TableBucket> remaining = buckets;
        for (int attempt = 0; ; attempt++) {
            Map<TableBucket, Throwable> toRetry = new ConcurrentHashMap<>();
            Semaphore requestPermits = new Semaphore(MAX_CONCURRENT_REQUESTS);
            AtomicBoolean failed = new AtomicBoolean();
            List<CompletableFuture<Void>> requests = new ArrayList<>();
            for (TableBucket bucket : remaining) {
                requestPermits.acquire();
                if (failed.get()) {
                    break;
                }
                requests.add(
                        fetchDeletionVectors(
                                        bucket, remainingMillis(deadlineNanos), fetched, toRetry)
                                .whenComplete(
                                        (ignored, failure) -> {
                                            if (failure != null) {
                                                failed.set(true);
                                            }
                                            requestPermits.release();
                                        }));
            }
            try {
                FutureUtils.waitForAll(requests).get();
            } catch (ExecutionException e) {
                throw fetchFailure(ExceptionUtils.stripFutureException(e));
            }
            if (toRetry.isEmpty()) {
                return fetched;
            }
            long backoffMillis = retryBackoff.backoff(attempt);
            if (backoffMillis >= remainingMillis(deadlineNanos)) {
                throw fetchFailure(toRetry.values().iterator().next());
            }
            Thread.sleep(backoffMillis);
            remaining = toRetry.keySet();
        }
    }

    /**
     * Fetches the deletion vectors of a bucket into {@code fetched}. A retriable failure goes into
     * {@code toRetry}, any other fails the returned future.
     */
    private CompletableFuture<Void> fetchDeletionVectors(
            TableBucket bucket,
            long timeoutMillis,
            Map<TableBucket, DeletionVectors> fetched,
            Map<TableBucket, Throwable> toRetry) {
        CompletableFuture<DeletionVectors> future =
                admin.getDeletionVectors(tablePath, bucket, null);
        // TODO: Remove this once #279 adds RPC request timeouts.
        FutureUtils.orTimeout(
                future,
                timeoutMillis,
                TimeUnit.MILLISECONDS,
                String.format(
                        "The leader of bucket %s did not respond within %s ms.",
                        bucket, timeoutMillis));
        return future.handle(
                (deletionVectors, failure) -> {
                    if (failure == null) {
                        fetched.put(bucket, deletionVectors);
                        return null;
                    }
                    Throwable cause = ExceptionUtils.stripFutureException(failure);
                    if (!(cause instanceof RetriableException)) {
                        throw new CompletionException(cause);
                    }
                    toRetry.put(bucket, cause);
                    return null;
                });
    }

    private IOException fetchFailure(Throwable cause) {
        return new IOException(
                String.format(
                        "Failed to fetch the deletion vectors of table %s: %s",
                        tablePath, cause.getMessage()),
                cause);
    }

    private static long remainingMillis(long deadlineNanos) {
        return Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
    }
}
