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

package org.apache.fluss.client.lookup;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.fluss.utils.ExceptionUtils.stripCompletionException;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * A client that lookups value of keys from server.
 *
 * <p>The lookup client contains of a queue of pending lookup operations and background I/O threads
 * that is responsible for turning these lookup operations into network requests and transmitting
 * them to the cluster.
 *
 * <p>The {@link #lookup(TablePath, TableBucket, byte[], boolean, String)} method is asynchronous,
 * when called, it adds the lookup operation to a queue of pending lookup operations and immediately
 * returns. This allows the lookup operations to batch together individual lookup operations for
 * efficiency.
 */
@ThreadSafe
@Internal
public class LookupClient {

    private static final Logger LOG = LoggerFactory.getLogger(LookupClient.class);

    public static final String LOOKUP_THREAD_PREFIX = "fluss-lookup-sender";
    public static final String LOOKUP_CONTINUATION_THREAD_PREFIX = "fluss-lookup-continuation";
    private static final String CLOSED_BEFORE_LOOKUP =
            "Lookup client closed before main table lookup.";
    private final int secondaryIndexMaxCandidates;
    private final ExecutorService lookupContinuationExecutor;

    private final LookupQueue lookupQueue;

    private final ExecutorService lookupSenderThreadPool;
    private final LookupSender lookupSender;

    public LookupClient(Configuration conf, MetadataUpdater metadataUpdater) {
        secondaryIndexMaxCandidates =
                conf.get(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES);
        checkArgument(
                secondaryIndexMaxCandidates > 0,
                "%s must be positive.",
                ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES.key());
        ExponentialBackoff retryBackoff = createRetryBackoff(conf);
        this.lookupQueue = new LookupQueue(conf);
        short acks = configureAcks(conf);
        this.lookupSender =
                new LookupSender(
                        metadataUpdater,
                        lookupQueue,
                        conf.getInt(ConfigOptions.CLIENT_LOOKUP_MAX_INFLIGHT_SIZE),
                        conf.getInt(ConfigOptions.CLIENT_LOOKUP_MAX_RETRIES),
                        retryBackoff,
                        acks,
                        (int) conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis());
        this.lookupContinuationExecutor =
                Executors.newFixedThreadPool(
                        1, new ExecutorThreadFactory(LOOKUP_CONTINUATION_THREAD_PREFIX));
        this.lookupSenderThreadPool = createThreadPool();
        lookupSenderThreadPool.submit(lookupSender);
    }

    private static ExponentialBackoff createRetryBackoff(Configuration conf) {
        Duration initial = conf.get(ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF);
        Duration maximum = conf.get(ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF_MAX);
        checkArgument(
                !initial.isNegative()
                        && initial.compareTo(maximum) <= 0
                        && maximum.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) <= 0,
                "%s and %s must satisfy 0ms <= initial <= maximum <= %sms.",
                ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF.key(),
                ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF_MAX.key(),
                Integer.MAX_VALUE);
        return new ExponentialBackoff(initial.toMillis(), 2, maximum.toMillis(), 0.2);
    }

    private short configureAcks(Configuration conf) {
        String acks = conf.get(ConfigOptions.CLIENT_WRITER_ACKS);
        short ack;
        if (acks.equals("all")) {
            ack = -1;
        } else {
            ack = Short.parseShort(acks);
        }

        return ack;
    }

    private ExecutorService createThreadPool() {
        // according to benchmark, increase the thread pool size improve not so much
        // performance, so we always use 1 thread for simplicity.
        return Executors.newFixedThreadPool(1, new ExecutorThreadFactory(LOOKUP_THREAD_PREFIX));
    }

    /**
     * Looks up a key from the specified table bucket.
     *
     * @param tablePath path of the table to look up
     * @param tableBucket bucket to look up
     * @param keyBytes the final KV storage key for a non-partitioned table or active partition, or
     *     the original partition primary key for historical lookup, which keeps its existing
     *     partition-name adaptation
     * @param insertIfNotExists whether to insert the key when it does not exist
     * @param originalPartitionName null for a regular lookup against a non-partitioned table or
     *     active Fluss partition; the original partition name for a historical lookup against a
     *     partition whose Fluss data has expired and is looked up from lake storage
     * @return a future containing the serialized value, or null if the key does not exist
     */
    public CompletableFuture<byte[]> lookup(
            TablePath tablePath,
            TableBucket tableBucket,
            byte[] keyBytes,
            boolean insertIfNotExists,
            @Nullable String originalPartitionName,
            int bucketCount) {
        LookupQuery lookup =
                new LookupQuery(
                        tablePath,
                        tableBucket,
                        keyBytes,
                        insertIfNotExists,
                        originalPartitionName,
                        bucketCount);
        lookupQueue.appendLookup(lookup);
        return lookup.future();
    }

    /** Queries the supplied final physical prefix without a candidate limit or byte adaptation. */
    public CompletableFuture<List<byte[]>> prefixLookup(
            TablePath tablePath, TableBucket tableBucket, byte[] keyBytes, int bucketCount) {
        return prefixLookup(tablePath, tableBucket, keyBytes, bucketCount, 0);
    }

    /**
     * Looks up a prefix with a per-prefix candidate limit, or 0 for an unbounded lookup.
     *
     * <p>If any prefix in the same bucket batch exceeds {@code maxCandidates}, every lookup in that
     * batch completes exceptionally with {@link LookupLimitExceededException}. The failed batch
     * returns no partial results. Lookups in other buckets are handled independently.
     */
    public CompletableFuture<List<byte[]>> prefixLookup(
            TablePath tablePath,
            TableBucket tableBucket,
            byte[] keyBytes,
            int bucketCount,
            int maxCandidates) {
        return enqueuePrefixLookup(
                new PrefixLookupQuery(
                        tablePath, tableBucket, keyBytes, bucketCount, maxCandidates));
    }

    CompletableFuture<List<byte[]>> indexPrefixLookup(
            IndexMetadata indexMetadata, int bucketId, byte[] keyBytes, int maxCandidates) {
        checkNotNull(indexMetadata);
        checkArgument(maxCandidates > 0, "maxCandidates must be positive.");
        return enqueuePrefixLookup(
                new PrefixLookupQuery(
                        indexMetadata.getMainTablePath(),
                        new TableBucket(indexMetadata.getIndexTableId(), bucketId),
                        keyBytes,
                        indexMetadata.getBucketCount(),
                        maxCandidates,
                        indexMetadata));
    }

    private CompletableFuture<List<byte[]>> enqueuePrefixLookup(PrefixLookupQuery prefixLookup) {
        lookupQueue.appendLookup(prefixLookup);
        return prefixLookup.future();
    }

    int secondaryIndexMaxCandidates() {
        return secondaryIndexMaxCandidates;
    }

    /** Serializes potentially blocking point lookup submissions off the RPC completion thread. */
    <T> CompletableFuture<T> executeContinuation(Supplier<CompletableFuture<T>> task) {
        LookupContinuation<T> continuation = new LookupContinuation<>(task);
        try {
            lookupContinuationExecutor.execute(continuation);
        } catch (RejectedExecutionException e) {
            continuation.completeExceptionally(new IllegalStateException(CLOSED_BEFORE_LOOKUP, e));
        }
        return continuation;
    }

    private void failQueuedContinuations() {
        for (Runnable queued : lookupContinuationExecutor.shutdownNow()) {
            ((LookupContinuation<?>) queued)
                    .completeExceptionally(new IllegalStateException(CLOSED_BEFORE_LOOKUP));
        }
    }

    public void close(Duration timeout) {
        LOG.info("Closing lookup client and lookup sender.");

        long startNanos = System.nanoTime();
        long timeoutMillis = Math.max(0L, timeout.toMillis());
        lookupContinuationExecutor.shutdown();
        try {
            if (!lookupContinuationExecutor.awaitTermination(
                    remainingMillis(startNanos, timeoutMillis), TimeUnit.MILLISECONDS)) {
                failQueuedContinuations();
                if (!lookupContinuationExecutor.awaitTermination(
                        shutdownGraceMillis(startNanos, timeoutMillis), TimeUnit.MILLISECONDS)) {
                    LOG.error("Failed to shut down lookup continuations.");
                }
            }
        } catch (InterruptedException e) {
            failQueuedContinuations();
            Thread.currentThread().interrupt();
        }

        if (lookupSender != null) {
            lookupSender.initiateClose();
        }

        if (lookupSenderThreadPool != null) {
            lookupSenderThreadPool.shutdown();
            try {
                if (!lookupSenderThreadPool.awaitTermination(
                        remainingMillis(startNanos, timeoutMillis), TimeUnit.MILLISECONDS)) {
                    lookupSenderThreadPool.shutdownNow();

                    if (!lookupSenderThreadPool.awaitTermination(
                            shutdownGraceMillis(startNanos, timeoutMillis),
                            TimeUnit.MILLISECONDS)) {
                        LOG.error("Failed to shutdown lookup client.");
                    }
                }
            } catch (InterruptedException e) {
                lookupSenderThreadPool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (lookupSender != null) {
            lookupSender.forceClose();
        }
        LOG.info("Lookup client closed.");
    }

    private static long remainingMillis(long startNanos, long timeoutMillis) {
        if (timeoutMillis == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return Math.max(0L, timeoutMillis - elapsedMillis);
    }

    private static long shutdownGraceMillis(long startNanos, long timeoutMillis) {
        if (timeoutMillis == 0L) {
            return 0L;
        }
        return Math.max(Math.min(timeoutMillis, 100L), remainingMillis(startNanos, timeoutMillis));
    }

    private static final class LookupContinuation<T> extends CompletableFuture<T>
            implements Runnable {
        private final Supplier<CompletableFuture<T>> task;

        LookupContinuation(Supplier<CompletableFuture<T>> task) {
            this.task = task;
        }

        @Override
        public void run() {
            try {
                task.get()
                        .whenComplete(
                                (result, error) -> {
                                    if (error == null) {
                                        complete(result);
                                    } else {
                                        completeExceptionally(stripCompletionException(error));
                                    }
                                });
            } catch (Throwable error) {
                completeExceptionally(stripCompletionException(error));
            }
        }
    }
}
