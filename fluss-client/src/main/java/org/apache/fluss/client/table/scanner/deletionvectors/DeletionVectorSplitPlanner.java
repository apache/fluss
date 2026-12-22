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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Lists;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.concurrent.FutureUtils;
import org.apache.fluss.utils.types.Tuple2;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.metadata.ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Plans a union read of a table with deletion vectors. It fetches each bucket's deletion vectors
 * from its leader, then plans the bucket's data files in the lake snapshot they are on and the log
 * they cover, so all splits of a bucket read the same state.
 */
@Internal
public final class DeletionVectorSplitPlanner {

    private static final Duration RETRY_TIMEOUT = Duration.ofMinutes(2);
    private static final MemorySize MAX_DELETION_VECTORS_SIZE = MemorySize.ofMebiBytes(256);
    private static final int MAX_CONCURRENT_REQUESTS = 8;

    private final Admin admin;
    private final TablePath tablePath;
    private final LakeSource<LakeSplit> lakeSource;
    private final Duration retryTimeout;
    private final MemorySize maxDeletionVectorsSize;
    private final ExponentialBackoff retryBackoff = new ExponentialBackoff(100, 2, 5000, 0.2);

    public DeletionVectorSplitPlanner(
            Admin admin, TablePath tablePath, LakeSource<LakeSplit> lakeSource) {
        this(admin, tablePath, lakeSource, RETRY_TIMEOUT, MAX_DELETION_VECTORS_SIZE);
    }

    @VisibleForTesting
    DeletionVectorSplitPlanner(
            Admin admin,
            TablePath tablePath,
            LakeSource<LakeSplit> lakeSource,
            Duration retryTimeout,
            MemorySize maxDeletionVectorsSize) {
        this.admin = admin;
        this.tablePath = tablePath;
        this.lakeSource = lakeSource;
        this.retryTimeout = retryTimeout;
        this.maxDeletionVectorsSize = maxDeletionVectorsSize;
    }

    /**
     * Plans the splits of {@code buckets}. Data files of other buckets in the lake, such as those
     * of dropped partitions, are not planned.
     *
     * @param partitionNames the names of the buckets' partitions by id, empty if the table is not
     *     partitioned
     */
    public List<DeletionVectorSplit> plan(
            Collection<TableBucket> buckets, Map<Long, String> partitionNames)
            throws IOException, InterruptedException {
        List<DeletionVectorSplit> splits = new ArrayList<>();
        // the leaders may be on different lake snapshots
        Map<Long, Map<Tuple2<String, Integer>, List<LakeSplit>>> lakeSplitsBySnapshot =
                new HashMap<>();
        for (Map.Entry<TableBucket, DeletionVectors> entry :
                fetchDeletionVectors(buckets).entrySet()) {
            TableBucket bucket = entry.getKey();
            DeletionVectors deletionVectors = entry.getValue();
            long snapshotId = deletionVectors.getLakeSnapshotId();
            long startOffset = deletionVectors.getLogStartOffset();
            // with a log from offset 0, no row of the bucket is in the lake
            if (snapshotId >= 0 && startOffset > 0) {
                if (!lakeSplitsBySnapshot.containsKey(snapshotId)) {
                    lakeSplitsBySnapshot.put(snapshotId, planLakeSplits(snapshotId));
                }
                String partitionName =
                        bucket.getPartitionId() == null
                                ? ""
                                : checkNotNull(
                                        partitionNames.get(bucket.getPartitionId()),
                                        "The partition name of bucket %s is missing.",
                                        bucket);
                List<LakeSplit> lakeSplits =
                        lakeSplitsBySnapshot
                                .get(snapshotId)
                                .getOrDefault(
                                        Tuple2.of(partitionName, bucket.getBucket()),
                                        Collections.emptyList());
                addLakeSplits(splits, bucket, lakeSplits, deletionVectors.getLakeDeletionVectors());
            }
            if (startOffset < deletionVectors.getLogEndOffset()) {
                splits.add(
                        new DeletionVectorLogSplit(
                                bucket,
                                startOffset,
                                deletionVectors.getLogEndOffset(),
                                deletionVectors.getLogDeletionVector()));
            }
        }
        return splits;
    }

    private Map<Tuple2<String, Integer>, List<LakeSplit>> planLakeSplits(long snapshotId)
            throws IOException {
        Map<Tuple2<String, Integer>, List<LakeSplit>> lakeSplits = new HashMap<>();
        for (LakeSplit split : lakeSource.createPlanner(() -> snapshotId).plan()) {
            String partitionName = String.join(PARTITION_SPEC_SEPARATOR, split.partition());
            lakeSplits
                    .computeIfAbsent(
                            Tuple2.of(partitionName, split.bucket()), k -> new ArrayList<>())
                    .add(split);
        }
        return lakeSplits;
    }

    private static void addLakeSplits(
            List<DeletionVectorSplit> splits,
            TableBucket bucket,
            List<LakeSplit> lakeSplits,
            Map<String, byte[]> lakeDeletionVectors) {
        // the vectors of files the lake source's filters skip are not used
        for (LakeSplit lakeSplit : lakeSplits) {
            List<String> fileNames = lakeSplit.fileNames();
            checkState(
                    fileNames != null && fileNames.size() == 1,
                    "A lake split of a table with deletion vectors must read one data file, but %s"
                            + " reads %s.",
                    lakeSplit,
                    fileNames);
            splits.add(
                    new DeletionVectorLakeSplit(
                            bucket, lakeSplit, lakeDeletionVectors.get(fileNames.get(0))));
        }
    }

    /**
     * Fetches the deletion vectors of the buckets, and retries those whose leader is not ready or
     * has moved. Only a few requests are sent at a time, so a read over the size limit fails before
     * all of its deletion vectors are in memory.
     */
    private Map<TableBucket, DeletionVectors> fetchDeletionVectors(Collection<TableBucket> buckets)
            throws IOException, InterruptedException {
        Map<TableBucket, DeletionVectors> result = new LinkedHashMap<>();
        long size = 0;
        long startNanos = System.nanoTime();
        List<TableBucket> remaining = new ArrayList<>(buckets);
        for (int attempt = 0; ; attempt++) {
            boolean canRetry = System.nanoTime() - startNanos < retryTimeout.toNanos();
            for (List<TableBucket> batch : Lists.partition(remaining, MAX_CONCURRENT_REQUESTS)) {
                Map<TableBucket, DeletionVectors> fetched = fetchBatch(batch, canRetry);
                result.putAll(fetched);
                for (DeletionVectors deletionVectors : fetched.values()) {
                    size += sizeInBytes(deletionVectors);
                }
                if (size > maxDeletionVectorsSize.getBytes()) {
                    throw new IOException(
                            String.format(
                                    "The deletion vectors of a read of table %s take more than %s,"
                                            + " as tiering of the table lags behind its changes.",
                                    tablePath, maxDeletionVectorsSize));
                }
            }
            remaining.removeAll(result.keySet());
            if (remaining.isEmpty()) {
                return result;
            }
            Thread.sleep(retryBackoff.backoff(attempt));
        }
    }

    /** Fetches the deletion vectors of a batch. Buckets to retry are missing from the result. */
    private Map<TableBucket, DeletionVectors> fetchBatch(List<TableBucket> batch, boolean canRetry)
            throws IOException, InterruptedException {
        List<CompletableFuture<DeletionVectors>> futures = new ArrayList<>();
        for (TableBucket bucket : batch) {
            CompletableFuture<DeletionVectors> future =
                    admin.getDeletionVectors(tablePath, bucket, null);
            // TODO: Remove this once #279 adds RPC request timeouts.
            FutureUtils.orTimeout(
                    future,
                    retryTimeout.toMillis(),
                    TimeUnit.MILLISECONDS,
                    String.format(
                            "The leader of bucket %s did not answer within %s ms.",
                            bucket, retryTimeout.toMillis()));
            futures.add(future);
        }
        Map<TableBucket, DeletionVectors> fetched = new LinkedHashMap<>();
        for (int i = 0; i < batch.size(); i++) {
            try {
                fetched.put(batch.get(i), futures.get(i).get());
            } catch (ExecutionException e) {
                Throwable cause = ExceptionUtils.stripExecutionException(e);
                if (!canRetry || !(cause instanceof RetriableException)) {
                    throw new IOException(
                            String.format(
                                    "Failed to fetch the deletion vectors of bucket %s of table"
                                            + " %s: %s",
                                    batch.get(i), tablePath, cause.getMessage()),
                            cause);
                }
            }
        }
        return fetched;
    }

    private static long sizeInBytes(DeletionVectors deletionVectors) {
        byte[] logDeletionVector = deletionVectors.getLogDeletionVector();
        long size = logDeletionVector == null ? 0 : logDeletionVector.length;
        for (byte[] lakeDeletionVector : deletionVectors.getLakeDeletionVectors().values()) {
            size += lakeDeletionVector.length;
        }
        return size;
    }
}
