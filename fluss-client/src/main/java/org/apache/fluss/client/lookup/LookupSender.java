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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.HistoricalPartitionThrottledException;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.LookupResponse;
import org.apache.fluss.rpc.messages.PbLookupRespForBucket;
import org.apache.fluss.rpc.messages.PbPrefixLookupRespForBucket;
import org.apache.fluss.rpc.messages.PbValueList;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.stream.Collectors;

import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makeLookupRequest;
import static org.apache.fluss.client.utils.ClientRpcMessageUtils.makePrefixLookupRequest;

/**
 * This background thread pool lookup operations from {@link #lookupQueue}, and send lookup requests
 * to the tablet server.
 */
@Internal
class LookupSender implements Runnable {
    private static final Logger LOG = LoggerFactory.getLogger(LookupSender.class);

    private volatile boolean running;

    /** true when the caller wants to ignore all unsent/inflight messages and force close. */
    private volatile boolean forceClose;

    private final MetadataUpdater metadataUpdater;

    private final LookupQueue lookupQueue;

    private final Semaphore maxInFlightReuqestsSemaphore;

    private final int maxRetries;

    private final int maxRequestTimeoutMs;

    private final short acks;

    private final ExponentialBackoff retryBackoff;

    private final ExponentialBackoff historicalThrottleBackoff;

    private final Clock clock;

    /**
     * Buckets whose leader could not be found, keyed to their backoff state. Only accessed by the
     * sender thread.
     */
    private final Map<TableBucket, LeaderlessBucket> leaderlessBuckets = new HashMap<>();

    LookupSender(
            MetadataUpdater metadataUpdater,
            LookupQueue lookupQueue,
            int maxFlightRequests,
            int maxRetries,
            ExponentialBackoff retryBackoff,
            short acks,
            int maxRequestTimeoutMs) {
        this.metadataUpdater = metadataUpdater;
        this.lookupQueue = lookupQueue;
        this.maxInFlightReuqestsSemaphore = new Semaphore(maxFlightRequests);
        this.maxRetries = maxRetries;
        this.retryBackoff = retryBackoff;
        this.running = true;
        this.acks = acks;
        this.maxRequestTimeoutMs = maxRequestTimeoutMs;
        this.historicalThrottleBackoff = new ExponentialBackoff(100L, 2, 5000L, 0.2);
        // The queue checks retry times against its clock, so retry times must use the same one.
        this.clock = lookupQueue.clock();
    }

    @Override
    public void run() {
        LOG.debug("Starting Fluss lookup sender thread.");

        // main loop, runs until close is called.
        while (running) {
            try {
                runOnce(false);
            } catch (Throwable t) {
                LOG.error("Uncaught error in Fluss lookup sender thread: ", t);
            }
        }

        LOG.debug("Beginning shutdown of Fluss lookup I/O thread, sending remaining records.");

        // okay we stopped accepting requests but there may still be requests in the accumulator or
        // waiting for acknowledgment, wait until these are completed.
        // TODO Check the in flight request count in the accumulator.
        if (!forceClose && (lookupQueue.hasUnDrained() || hasLookupsWaitingForLeader())) {
            try {
                runOnce(true);
            } catch (Exception e) {
                LOG.error("Uncaught error in Fluss lookup sender thread: ", e);
            }
        }

        // TODO if force close failed, add logic to abort incomplete lookup requests.
        LOG.debug("Shutdown of Fluss lookup sender I/O thread has completed.");
    }

    /**
     * Run a single iteration of sending.
     *
     * @param drainAll whether the sender is closing. All lookups are drained, including those
     *     waiting for a bucket's leader, and the queue no longer accepts lookups, so the leader of
     *     each bucket is looked up once more regardless of its backoff, and lookups whose leader is
     *     still not found fail instead of being retried.
     */
    @VisibleForTesting
    void runOnce(boolean drainAll) throws Exception {
        if (drainAll) {
            List<AbstractLookupQuery<?>> lookups = lookupQueue.drainAll();
            for (LeaderlessBucket leaderlessBucket : leaderlessBuckets.values()) {
                lookups.addAll(leaderlessBucket.waitingLookups);
            }
            leaderlessBuckets.clear();
            sendLookups(lookups, true);
        } else {
            // Before draining, so that the released lookups can be drained in this pass.
            releaseLookupsWaitingForLeader();
            sendLookups(lookupQueue.drain(), false);
        }
    }

    @VisibleForTesting
    void sendLookups(List<AbstractLookupQuery<?>> lookups) {
        sendLookups(lookups, false);
    }

    private void sendLookups(List<AbstractLookupQuery<?>> lookups, boolean closing) {
        if (lookups.isEmpty()) {
            return;
        }
        // group by <leader, lookup type> to lookup batches. Lookups without a leader wait outside
        // the queue, and LookupQueue#drain() blocks for up to the batch timeout while no lookup is
        // ready, so there is no busy loop to guard against here.
        Map<Tuple2<Integer, LookupType>, List<AbstractLookupQuery<?>>> lookupBatches =
                groupByLeaderAndType(lookups, closing);

        // now, send the batches
        lookupBatches.forEach(
                (destAndType, batch) -> sendLookups(destAndType.f0, destAndType.f1, batch));
    }

    private Map<Tuple2<Integer, LookupType>, List<AbstractLookupQuery<?>>> groupByLeaderAndType(
            List<AbstractLookupQuery<?>> lookups, boolean closing) {
        // <leader, LookupType> -> lookup batches
        Map<Tuple2<Integer, LookupType>, List<AbstractLookupQuery<?>>> lookupBatchesByLeader =
                new HashMap<>();
        // Resolve the leader once per bucket, as leaderFor() may block on metadata requests.
        Map<TableBucket, List<AbstractLookupQuery<?>>> lookupsByBucket = new LinkedHashMap<>();
        for (AbstractLookupQuery<?> lookup : lookups) {
            if (lookup.future().isDone()) {
                continue;
            }
            lookupsByBucket
                    .computeIfAbsent(lookup.tableBucket(), k -> new ArrayList<>())
                    .add(lookup);
        }
        // <table id, partition id> -> error of a metadata refresh in this pass that found no
        // leader. The refresh covers all buckets of the table or partition, so its other buckets
        // only check the refreshed metadata instead of sending the same requests again, e.g. when
        // a restarting TabletServer leads several buckets of the same table.
        Map<Tuple2<Long, Long>, Exception> failedMetadataRefreshes = new HashMap<>();
        // Ids of the tables refreshed in this pass after one of their partitions was not found.
        Set<Long> refreshedTablesOfMissingPartitions = new HashSet<>();
        for (Map.Entry<TableBucket, List<AbstractLookupQuery<?>>> entry :
                lookupsByBucket.entrySet()) {
            TableBucket tb = entry.getKey();
            List<AbstractLookupQuery<?>> bucketLookups = entry.getValue();
            LeaderlessBucket leaderlessBucket = leaderlessBuckets.get(tb);
            if (leaderlessBucket != null
                    && clock.milliseconds() < leaderlessBucket.nextLeaderLookupTimeMs
                    && metadataUpdater.getCluster().leaderFor(tb) == null) {
                // Lookups that arrive while the bucket backs off wait for it as well, instead of
                // blocking the sender thread on another metadata request.
                leaderlessBucket.waitingLookups.addAll(bucketLookups);
                continue;
            }
            Tuple2<Long, Long> tableOrPartition = Tuple2.of(tb.getTableId(), tb.getPartitionId());
            Exception leaderLookupError = failedMetadataRefreshes.get(tableOrPartition);
            Integer leader;
            if (leaderLookupError == null) {
                try {
                    // TODO Metadata requests are being sent too frequently here. consider first
                    // collecting the tables that need to be updated and then sending them together
                    // in one request.
                    leader = metadataUpdater.leaderFor(bucketLookups.get(0).tablePath(), tb);
                } catch (Exception e) {
                    leader = null;
                    leaderLookupError = e;
                    failedMetadataRefreshes.put(tableOrPartition, e);
                }
            } else {
                leader = metadataUpdater.getCluster().leaderFor(tb);
            }
            if (leader == null) {
                Exception terminalError =
                        terminalLeaderLookupError(
                                bucketLookups.get(0).tablePath(),
                                tb,
                                leaderLookupError,
                                refreshedTablesOfMissingPartitions);
                if (terminalError != null) {
                    failedMetadataRefreshes.put(tableOrPartition, terminalError);
                    failLookups(bucketLookups, terminalError);
                    // Callbacks can reroute a dropped partition by name on this thread.
                    // Process waiting lookups in later batches to bound the work done in this pass.
                    LeaderlessBucket failedBucket = leaderlessBuckets.get(tb);
                    if (failedBucket != null && reEnqueueWaitingLookups(failedBucket)) {
                        leaderlessBuckets.remove(tb);
                    }
                } else if (closing) {
                    LOG.warn(
                            "Failed to find the leader for table bucket {} of table {} while "
                                    + "closing, failing {} lookup(s). Error: {}",
                            tb,
                            bucketLookups.get(0).tablePath(),
                            bucketLookups.size(),
                            leaderLookupError.toString());
                    failLookups(bucketLookups, leaderLookupError);
                } else {
                    backOffLeaderlessBucket(tb, bucketLookups, leaderLookupError);
                }
                continue;
            }
            if (leaderlessBucket != null) {
                // The next pass releases the bucket's waiting lookups and, if the leader is still
                // cached by then, forgets the bucket.
                leaderlessBucket.resetBackoff();
            }
            for (AbstractLookupQuery<?> lookup : bucketLookups) {
                lookupBatchesByLeader
                        .computeIfAbsent(
                                Tuple2.of(leader, lookup.lookupType()), k -> new ArrayList<>())
                        .add(lookup);
            }
        }
        return lookupBatchesByLeader;
    }

    /**
     * Moves the lookups waiting for a bucket's leader back to the queue once the bucket's backoff
     * has passed, or earlier once its leader is cached, e.g. by a metadata refresh for another
     * bucket of the same table. A bucket whose leader is cached stops backing off.
     */
    private void releaseLookupsWaitingForLeader() {
        if (leaderlessBuckets.isEmpty()) {
            return;
        }
        Cluster cluster = metadataUpdater.getCluster();
        long nowMs = clock.milliseconds();
        Set<TableBucket> pendingRetries = null;
        Iterator<Map.Entry<TableBucket, LeaderlessBucket>> iterator =
                leaderlessBuckets.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<TableBucket, LeaderlessBucket> entry = iterator.next();
            LeaderlessBucket leaderlessBucket = entry.getValue();
            boolean leaderCached = cluster.leaderFor(entry.getKey()) != null;
            if (!leaderCached && nowMs < leaderlessBucket.nextLeaderLookupTimeMs) {
                continue;
            }
            if (!leaderCached && leaderlessBucket.waitingLookups.isEmpty()) {
                if (pendingRetries == null) {
                    pendingRetries = lookupQueue.pendingRetryBuckets();
                }
                if (!pendingRetries.contains(entry.getKey())) {
                    iterator.remove();
                }
                continue;
            }
            if (leaderlessBucket.waitingLookups.stream()
                    .allMatch(lookup -> lookup.future().isDone())) {
                iterator.remove();
                continue;
            }
            if (!reEnqueueWaitingLookups(leaderlessBucket)) {
                // The queue got closed. The sender closes next and sends what's left.
                return;
            }
            if (leaderCached) {
                iterator.remove();
            }
        }
    }

    private static void failLookups(List<AbstractLookupQuery<?>> lookups, Exception exception) {
        for (AbstractLookupQuery<?> lookup : lookups) {
            lookup.future().completeExceptionally(exception);
        }
    }

    /**
     * Moves the bucket's waiting lookups back to the queue.
     *
     * @return false if the queue got closed concurrently. The remaining lookups then stay with the
     *     bucket, which must be kept, and are sent or failed when the sender closes.
     */
    private boolean reEnqueueWaitingLookups(LeaderlessBucket leaderlessBucket) {
        AbstractLookupQuery<?> lookup;
        while ((lookup = leaderlessBucket.waitingLookups.peek()) != null) {
            if (lookup.future().isDone()) {
                leaderlessBucket.waitingLookups.poll();
                continue;
            }
            if (!lookupQueue.tryReEnqueue(lookup)) {
                return false;
            }
            leaderlessBucket.waitingLookups.poll();
        }
        return true;
    }

    private boolean hasLookupsWaitingForLeader() {
        for (LeaderlessBucket leaderlessBucket : leaderlessBuckets.values()) {
            if (!leaderlessBucket.waitingLookups.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private void backOffLeaderlessBucket(
            TableBucket tableBucket, List<AbstractLookupQuery<?>> lookups, Exception exception) {
        LeaderlessBucket leaderlessBucket =
                leaderlessBuckets.computeIfAbsent(tableBucket, k -> new LeaderlessBucket());
        // Not counted toward max retries: a bucket can be leaderless for a while during a routine
        // rolling restart, and lookups should not fail because of that.
        long retryDelayMs = retryBackoff.backoff(leaderlessBucket.failedLeaderLookups++);
        leaderlessBucket.nextLeaderLookupTimeMs = clock.milliseconds() + retryDelayMs;
        leaderlessBucket.waitingLookups.addAll(lookups);
        LOG.warn(
                "Failed to find the leader for table bucket {} of table {} (failure {}), retrying "
                        + "{} lookup(s) after up to {} ms. Error: {}",
                tableBucket,
                lookups.get(0).tablePath(),
                leaderlessBucket.failedLeaderLookups,
                leaderlessBucket.waitingLookups.size(),
                retryDelayMs,
                exception.toString());
        LOG.debug("Failed to find the leader for table bucket {}.", tableBucket, exception);
    }

    /** Returns the lookups waiting for the bucket's leader. Not thread safe. */
    @VisibleForTesting
    List<AbstractLookupQuery<?>> getLookupsWaitingForLeader(TableBucket tableBucket) {
        LeaderlessBucket leaderlessBucket = leaderlessBuckets.get(tableBucket);
        return leaderlessBucket == null
                ? Collections.emptyList()
                : new ArrayList<>(leaderlessBucket.waitingLookups);
    }

    /**
     * Returns the time before which the bucket's leader is not looked up again, or null if the
     * bucket does not back off. Not thread safe.
     */
    @VisibleForTesting
    @Nullable
    Long getNextLeaderLookupTimeMs(TableBucket tableBucket) {
        LeaderlessBucket leaderlessBucket = leaderlessBuckets.get(tableBucket);
        return leaderlessBucket == null ? null : leaderlessBucket.nextLeaderLookupTimeMs;
    }

    @VisibleForTesting
    void sendLookups(
            int destination, LookupType lookupType, List<AbstractLookupQuery<?>> lookupBatches) {
        if (lookupType == LookupType.LOOKUP) {
            sendLookupRequest(destination, lookupBatches, false);
        } else if (lookupType == LookupType.LOOKUP_WITH_INSERT_IF_NOT_EXISTS) {
            sendLookupRequest(destination, lookupBatches, true);
        } else if (lookupType == LookupType.PREFIX_LOOKUP) {
            sendPrefixLookupRequest(destination, lookupBatches);
        } else {
            throw new IllegalArgumentException("Unsupported lookup type: " + lookupType);
        }
    }

    private void sendLookupRequest(
            int destination, List<AbstractLookupQuery<?>> lookups, boolean insertIfNotExists) {
        // table id -> (bucket and original partition name -> lookups)
        Map<Long, Map<LookupBatchKey, LookupBatch>> lookupByTableId = new LinkedHashMap<>();
        for (AbstractLookupQuery<?> abstractLookupQuery : lookups) {
            LookupQuery lookup = (LookupQuery) abstractLookupQuery;
            TableBucket tb = lookup.tableBucket();
            long tableId = tb.getTableId();
            LookupBatchKey batchKey = new LookupBatchKey(tb, lookup.originalPartitionName());
            lookupByTableId
                    .computeIfAbsent(tableId, k -> new LinkedHashMap<>())
                    .computeIfAbsent(batchKey, k -> new LookupBatch(batchKey, lookup.bucketCount()))
                    .addLookup(lookup);
        }

        TabletServerGateway gateway = metadataUpdater.newTabletServerClientForNode(destination);
        if (gateway == null) {
            lookupByTableId.forEach(
                    (tableId, lookupsByBatchKey) ->
                            handleLookupRequestException(
                                    new LeaderNotAvailableException(
                                            "Server "
                                                    + destination
                                                    + " is not found in metadata cache."),
                                    destination,
                                    lookupsByBatchKey.values()));
            return;
        }

        lookupByTableId.forEach(
                (tableId, lookupsByBatchKey) -> {
                    List<Map<LookupBatchKey, LookupBatch>> lookupRequestGroups =
                            packLookupRequestGroups(lookupsByBatchKey.values());
                    for (Map<LookupBatchKey, LookupBatch> lookupsByBatchKeyInRequest :
                            lookupRequestGroups) {
                        sendLookupRequestAndHandleResponse(
                                destination,
                                gateway,
                                makeLookupRequest(
                                        tableId,
                                        lookupsByBatchKeyInRequest.values(),
                                        insertIfNotExists,
                                        acks,
                                        maxRequestTimeoutMs),
                                tableId,
                                lookupsByBatchKeyInRequest);
                    }
                });
    }

    /**
     * Packs lookup batches into RPC request groups so each request has one lookup kind.
     *
     * <p>Normal and historical lookups are sent in separate RPCs. Within a historical request,
     * multiple original partitions may target the same {@link TableBucket}; responses carry the
     * original partition name so they can be dispatched using {@link LookupBatchKey}.
     */
    private List<Map<LookupBatchKey, LookupBatch>> packLookupRequestGroups(
            Collection<LookupBatch> lookupBatches) {
        Map<LookupBatchKey, LookupBatch> normalLookups = new LinkedHashMap<>();
        Map<LookupBatchKey, LookupBatch> historicalLookups = new LinkedHashMap<>();
        for (LookupBatch lookupBatch : lookupBatches) {
            if (lookupBatch.originalPartitionName() == null) {
                normalLookups.put(lookupBatch.lookupBatchKey(), lookupBatch);
            } else {
                historicalLookups.put(lookupBatch.lookupBatchKey(), lookupBatch);
            }
        }

        List<Map<LookupBatchKey, LookupBatch>> lookupRequestGroups = new ArrayList<>(2);
        if (!normalLookups.isEmpty()) {
            lookupRequestGroups.add(normalLookups);
        }
        if (!historicalLookups.isEmpty()) {
            lookupRequestGroups.add(historicalLookups);
        }
        return lookupRequestGroups;
    }

    private void sendPrefixLookupRequest(
            int destination, List<AbstractLookupQuery<?>> prefixLookups) {
        // (table id, candidate limit) -> (bucket -> lookups)
        Map<Tuple2<Long, Integer>, Map<TableBucket, PrefixLookupBatch>> lookupsByTableAndLimit =
                new HashMap<>();
        for (AbstractLookupQuery<?> abstractLookupQuery : prefixLookups) {
            PrefixLookupQuery prefixLookup = (PrefixLookupQuery) abstractLookupQuery;
            TableBucket tb = prefixLookup.tableBucket();
            long tableId = tb.getTableId();
            lookupsByTableAndLimit
                    .computeIfAbsent(
                            Tuple2.of(tableId, prefixLookup.maxCandidates()), k -> new HashMap<>())
                    .computeIfAbsent(tb, k -> new PrefixLookupBatch(tb, prefixLookup.bucketCount()))
                    .addLookup(prefixLookup);
        }

        TabletServerGateway gateway = metadataUpdater.newTabletServerClientForNode(destination);
        if (gateway == null) {
            lookupsByTableAndLimit.forEach(
                    (tableAndLimit, lookupsByBucket) ->
                            handlePrefixLookupException(
                                    new LeaderNotAvailableException(
                                            "Server "
                                                    + destination
                                                    + " is not found in metadata cache."),
                                    destination,
                                    lookupsByBucket));
            return;
        }

        lookupsByTableAndLimit.forEach(
                (tableAndLimit, prefixLookupBatch) ->
                        sendPrefixLookupRequestAndHandleResponse(
                                destination,
                                gateway,
                                makePrefixLookupRequest(
                                        tableAndLimit.f0,
                                        prefixLookupBatch.values(),
                                        tableAndLimit.f1),
                                tableAndLimit.f0,
                                prefixLookupBatch));
    }

    private void sendLookupRequestAndHandleResponse(
            int destination,
            TabletServerGateway gateway,
            LookupRequest lookupRequest,
            long tableId,
            Map<LookupBatchKey, LookupBatch> lookupsByBatchKey) {
        // TODO: Normal and historical lookups share the in-flight permits for simplicity. See
        // https://github.com/apache/fluss/issues/3766.
        try {
            maxInFlightReuqestsSemaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlussRuntimeException("interrupted:", e);
        }
        gateway.lookup(lookupRequest)
                .thenAccept(
                        lookupResponse -> {
                            try {
                                handleLookupResponse(
                                        tableId, destination, lookupResponse, lookupsByBatchKey);
                            } finally {
                                maxInFlightReuqestsSemaphore.release();
                            }
                        })
                .exceptionally(
                        e -> {
                            try {
                                handleLookupRequestException(
                                        e, destination, lookupsByBatchKey.values());
                                return null;
                            } finally {
                                maxInFlightReuqestsSemaphore.release();
                            }
                        });
    }

    private void sendPrefixLookupRequestAndHandleResponse(
            int destination,
            TabletServerGateway gateway,
            PrefixLookupRequest prefixLookupRequest,
            long tableId,
            Map<TableBucket, PrefixLookupBatch> lookupsByBucket) {
        try {
            maxInFlightReuqestsSemaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlussRuntimeException("interrupted:", e);
        }
        gateway.prefixLookup(prefixLookupRequest)
                .thenAccept(
                        prefixLookupResponse -> {
                            try {
                                handlePrefixLookupResponse(
                                        tableId,
                                        destination,
                                        prefixLookupResponse,
                                        lookupsByBucket);
                            } finally {
                                maxInFlightReuqestsSemaphore.release();
                            }
                        })
                .exceptionally(
                        e -> {
                            try {
                                handlePrefixLookupException(e, destination, lookupsByBucket);
                                return null;
                            } finally {
                                maxInFlightReuqestsSemaphore.release();
                            }
                        });
    }

    private void handleLookupResponse(
            long tableId,
            int destination,
            LookupResponse lookupResponse,
            Map<LookupBatchKey, LookupBatch> lookupsByBatchKey) {
        for (PbLookupRespForBucket pbLookupRespForBucket : lookupResponse.getBucketsRespsList()) {
            TableBucket tableBucket =
                    new TableBucket(
                            tableId,
                            pbLookupRespForBucket.hasPartitionId()
                                    ? pbLookupRespForBucket.getPartitionId()
                                    : null,
                            pbLookupRespForBucket.getBucketId());
            LookupBatchKey lookupBatchKey =
                    new LookupBatchKey(
                            tableBucket,
                            pbLookupRespForBucket.hasOriginalPartitionName()
                                    ? pbLookupRespForBucket.getOriginalPartitionName()
                                    : null);
            LookupBatch lookupBatch = lookupsByBatchKey.get(lookupBatchKey);
            if (pbLookupRespForBucket.hasErrorCode()) {
                ApiError error = ApiError.fromErrorMessage(pbLookupRespForBucket);
                handleLookupError(tableBucket, destination, error, lookupBatch.lookups(), "lookup");
            } else {
                List<byte[]> byteValues =
                        pbLookupRespForBucket.getValuesList().stream()
                                .map(
                                        pbValue -> {
                                            if (pbValue.hasValues()) {
                                                return pbValue.getValues();
                                            } else {
                                                return null;
                                            }
                                        })
                                .collect(Collectors.toList());
                lookupBatch.complete(byteValues);
            }
        }
    }

    private void handlePrefixLookupResponse(
            long tableId,
            int destination,
            PrefixLookupResponse prefixLookupResponse,
            Map<TableBucket, PrefixLookupBatch> prefixLookupsByBucket) {
        for (PbPrefixLookupRespForBucket pbRespForBucket :
                prefixLookupResponse.getBucketsRespsList()) {
            TableBucket tableBucket =
                    new TableBucket(
                            tableId,
                            pbRespForBucket.hasPartitionId()
                                    ? pbRespForBucket.getPartitionId()
                                    : null,
                            pbRespForBucket.getBucketId());

            PrefixLookupBatch prefixLookupBatch = prefixLookupsByBucket.get(tableBucket);
            if (pbRespForBucket.hasErrorCode()) {
                ApiError error = ApiError.fromErrorMessage(pbRespForBucket);
                handleLookupError(
                        tableBucket,
                        destination,
                        error,
                        prefixLookupBatch.lookups(),
                        "prefix lookup");
            } else {
                List<List<byte[]>> result = new ArrayList<>(pbRespForBucket.getValueListsCount());
                for (int i = 0; i < pbRespForBucket.getValueListsCount(); i++) {
                    PbValueList pbValueList = pbRespForBucket.getValueListAt(i);
                    List<byte[]> keyResult = new ArrayList<>(pbValueList.getValuesCount());
                    for (int j = 0; j < pbValueList.getValuesCount(); j++) {
                        keyResult.add(pbValueList.getValueAt(j));
                    }
                    result.add(keyResult);
                }
                prefixLookupBatch.complete(result);
            }
        }
    }

    private void handleLookupRequestException(
            Throwable t, int destination, Collection<LookupBatch> lookupBatches) {
        ApiError error = ApiError.fromThrowable(t);
        for (LookupBatch lookupBatch : lookupBatches) {
            handleLookupError(
                    lookupBatch.tableBucket(), destination, error, lookupBatch.lookups(), "lookup");
        }
    }

    private void handlePrefixLookupException(
            Throwable t, int destination, Map<TableBucket, PrefixLookupBatch> lookupsByBucket) {
        ApiError error = ApiError.fromThrowable(t);
        for (PrefixLookupBatch lookupBatch : lookupsByBucket.values()) {
            handleLookupError(
                    lookupBatch.tableBucket(),
                    destination,
                    error,
                    lookupBatch.lookups(),
                    "prefix lookup");
        }
    }

    /**
     * Returns a terminal metadata error, or null if the leader may still show up, e.g. during a
     * leader election. Refresh a missing partition's table once per pass to distinguish a dropped
     * partition from a dropped or re-created table.
     */
    private @Nullable Exception terminalLeaderLookupError(
            TablePath tablePath,
            TableBucket tableBucket,
            Exception leaderLookupError,
            Set<Long> refreshedTablesOfMissingPartitions) {
        if (leaderLookupError instanceof TableNotExistException) {
            // Already resolved for another bucket of this table or partition in this pass.
            return leaderLookupError;
        }
        Exception tableLookupError = leaderLookupError;
        boolean partitionMissing = leaderLookupError instanceof PartitionNotExistException;
        if (partitionMissing && refreshedTablesOfMissingPartitions.add(tableBucket.getTableId())) {
            // The server rejects the whole request for an unknown partition id, so the id of a
            // re-created table is only learned by refreshing the table on its own.
            try {
                metadataUpdater.updateTableOrPartitionMetadata(tablePath, null);
            } catch (Exception e) {
                tableLookupError = e;
            }
        }
        Optional<AuthorizationException> denied =
                ExceptionUtils.findThrowable(tableLookupError, AuthorizationException.class);
        if (denied.isPresent()) {
            return denied.get();
        }
        if (ExceptionUtils.findThrowable(tableLookupError, TableNotExistException.class)
                .isPresent()) {
            return new TableNotExistException(
                    String.format(
                            "Table '%s' (table id %d) does not exist.",
                            tablePath, tableBucket.getTableId()));
        }
        Optional<Long> tableId = metadataUpdater.getCluster().getTableId(tablePath);
        if (tableId.isPresent() && tableId.get() != tableBucket.getTableId()) {
            return new TableNotExistException(
                    String.format(
                            "Table '%s' (table id %d) has been dropped and re-created with table id %d.",
                            tablePath, tableBucket.getTableId(), tableId.get()));
        }
        return partitionMissing ? leaderLookupError : null;
    }

    private void reEnqueueLookup(AbstractLookupQuery<?> lookup) {
        lookupQueue.reEnqueue(lookup);
    }

    // TODO: Retrying lookup queries can change their submission order. See
    // https://github.com/apache/fluss/issues/3765.
    private long prepareRetry(AbstractLookupQuery<?> lookup, Exception exception) {
        // Retrying immediately does not help while the server keeps rejecting the lookup (e.g. no
        // ready leader during a restart); it only floods the server and the logs.
        ExponentialBackoff backoff =
                exception instanceof HistoricalPartitionThrottledException
                        ? historicalThrottleBackoff
                        : retryBackoff;
        long retryDelayMs = backoff.backoff(lookup.retries());
        lookup.setNextRetryTimeMs(clock.milliseconds() + retryDelayMs);
        lookup.incrementRetries();
        return retryDelayMs;
    }

    private boolean canRetry(AbstractLookupQuery<?> lookup, Exception exception) {
        return lookup.retries() < maxRetries
                && !lookup.future().isDone()
                && exception instanceof RetriableException;
    }

    /**
     * Handle lookup error with retry logic. For each lookup in the list, check if it can be
     * retried. If yes, re-enqueue it after a backoff; otherwise, complete it exceptionally.
     *
     * @param tableBucket the table bucket
     * @param error the error from server response
     * @param lookups the list of lookups to handle, all sharing the same original partition name
     * @param lookupType the type of lookup ("lookup" or "prefix lookup")
     */
    private void handleLookupError(
            TableBucket tableBucket,
            int destination,
            ApiError error,
            List<? extends AbstractLookupQuery<?>> lookups,
            String lookupType) {
        ApiException exception = error.exception();
        if (exception instanceof InvalidMetadataException
                || exception instanceof InvalidBucketRoutingException) {
            LOG.debug(
                    "Metadata or bucket routing error in {} request for bucket {}. Going to "
                            + "request metadata update.",
                    lookupType,
                    tableBucket);
            long tableId = tableBucket.getTableId();
            TableOrPartitions tableOrPartitions;
            if (tableBucket.getPartitionId() == null) {
                tableOrPartitions = new TableOrPartitions(Collections.singleton(tableId), null);
            } else {
                tableOrPartitions =
                        new TableOrPartitions(
                                null,
                                Collections.singleton(
                                        new TablePartition(tableId, tableBucket.getPartitionId())));
            }
            invalidTableOrPartitions(tableOrPartitions);
        }

        int retrying = 0;
        int failed = 0;
        long maxRetryDelayMs = 0;
        int minAttemptsLeft = Integer.MAX_VALUE;
        for (AbstractLookupQuery<?> lookup : lookups) {
            if (lookup.future().isDone()) {
                continue;
            }
            if (canRetry(lookup, exception)) {
                maxRetryDelayMs = Math.max(maxRetryDelayMs, prepareRetry(lookup, exception));
                minAttemptsLeft = Math.min(minAttemptsLeft, maxRetries - lookup.retries());
                retrying++;
                reEnqueueLookup(lookup);
            } else {
                failed++;
                lookup.future().completeExceptionally(exception);
            }
        }

        String originalPartitionName = lookups.get(0).originalPartitionName();
        String originalPartitionNameMsg =
                originalPartitionName == null
                        ? ""
                        : " for historical partition " + originalPartitionName;
        if (retrying > 0) {
            LOG.warn(
                    "Get error {} response from node {} on table bucket {}{}, retrying {} "
                            + "lookup(s) after up to {} ms (at least {} attempts left). Error: {}",
                    lookupType,
                    destination,
                    tableBucket,
                    originalPartitionNameMsg,
                    retrying,
                    maxRetryDelayMs,
                    minAttemptsLeft,
                    error.formatErrMsg());
        }
        if (failed > 0) {
            LOG.warn(
                    "Get error {} response from node {} on table bucket {}{}, failing {} "
                            + "lookup(s). Error: {}",
                    lookupType,
                    destination,
                    tableBucket,
                    originalPartitionNameMsg,
                    failed,
                    error.formatErrMsg());
        }
    }

    void forceClose() {
        forceClose = true;
        initiateClose();
    }

    void initiateClose() {
        // Ensure accumulator is closed first to guarantee that no more appends are accepted after
        // breaking from the sender loop. Otherwise, we may miss some callbacks when shutting down.
        lookupQueue.close();
        running = false;
    }

    /** A helper class to hold table ids or table partitions. */
    private static class TableOrPartitions {
        private final @Nullable Set<Long> tableIds;
        private final @Nullable Set<TablePartition> tablePartitions;

        TableOrPartitions(
                @Nullable Set<Long> tableIds, @Nullable Set<TablePartition> tablePartitions) {
            this.tableIds = tableIds;
            this.tablePartitions = tablePartitions;
        }
    }

    /**
     * Backoff state of a bucket whose leader could not be found. Its waiting lookups are held here
     * instead of the queue, so {@link LookupQueue#drain()} doesn't scan them on every pass. When
     * the backoff has passed, they are moved back to the queue, but the state is kept until the
     * leader is found or the partition turns out to be dropped. A waiting lookup that misses the
     * next batch then still sees the bucket's backoff, instead of starting it again from the
     * initial delay.
     */
    private static class LeaderlessBucket {
        /** Failed leader lookups since the bucket last had a known leader. */
        private int failedLeaderLookups;

        /** The bucket's leader is not looked up again before this time, unless it gets cached. */
        private long nextLeaderLookupTimeMs;

        /** The lookups waiting for the bucket's leader. */
        private final Deque<AbstractLookupQuery<?>> waitingLookups = new ArrayDeque<>();

        /**
         * Restarts the backoff after the leader is found. The next pass then releases the waiting
         * lookups, as the backoff has passed.
         */
        private void resetBackoff() {
            failedLeaderLookups = 0;
            nextLeaderLookupTimeMs = 0;
        }
    }

    private void invalidTableOrPartitions(TableOrPartitions tableOrPartitions) {
        Set<PhysicalTablePath> physicalTablePaths =
                metadataUpdater.getPhysicalTablePathByIds(
                        tableOrPartitions.tableIds, tableOrPartitions.tablePartitions);
        metadataUpdater.invalidPhysicalTableBucketMeta(physicalTablePaths);
    }
}
