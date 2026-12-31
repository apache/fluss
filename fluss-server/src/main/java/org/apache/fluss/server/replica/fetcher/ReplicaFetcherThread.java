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

package org.apache.fluss.server.replica.fetcher;

import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.DuplicateSequenceException;
import org.apache.fluss.exception.InvalidOffsetException;
import org.apache.fluss.exception.InvalidRecordException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.RemoteStorageException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.log.remote.RemoteLogStorage.IndexType;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.fetcher.LeaderEndpoint.FetchData;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.util.ReferenceCountUtil;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.concurrent.ShutdownableThread;
import org.apache.fluss.utils.log.FairBucketStatusMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/* This file is based on source code of Apache Kafka Project (https://kafka.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

/** Replica fetcher thread to fetch data from leader. */
final class ReplicaFetcherThread extends ShutdownableThread {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaFetcherThread.class);

    // Divergence is usually a few batches below the log end; the window doubles from here.
    private static final long INITIAL_DIVERGENCE_SEARCH_OFFSETS = 1024L;

    // The search blocks every bucket of this fetcher, so it gives up after this many fetches.
    private static final int MAX_DIVERGENCE_SEARCH_FETCHES = 64;

    private final ReplicaManager replicaManager;
    private final LeaderEndpoint leader;
    private final int fetchBackOffMs;

    // manually add timout logic in here, todo remove this timeout logic if
    // we support global request timeout in #279
    private final int timeoutSeconds;

    // TODO this range-robin fair map will take effect after we introduce fetch response limit size
    // in FetchLogRequest. trace id: FLUSS-56111098
    /**
     * A fair status map to store bucket fetch status. {@link TableBucket} -> {@link
     * BucketFetchStatus}.
     *
     * <p>Using this map instead of concurrent hash map to make sure each table bucket have the same
     * chance to be selected.
     */
    @GuardedBy("bucketStatusMapLock")
    private final FairBucketStatusMap<BucketFetchStatus> fairBucketStatusMap =
            new FairBucketStatusMap<>();

    // Each recovery step runs at most once per leader; cleared when the bucket leaves this fetcher.
    @GuardedBy("bucketStatusMapLock")
    private final Set<TableBucket> snapshotTruncatedBuckets = new HashSet<>();

    @GuardedBy("bucketStatusMapLock")
    private final Set<TableBucket> divergenceSearchedBuckets = new HashSet<>();

    private final Lock bucketStatusMapLock = new ReentrantLock();
    private final Condition bucketStatusMapCondition = bucketStatusMapLock.newCondition();

    private final TabletServerMetricGroup serverMetricGroup;

    public ReplicaFetcherThread(
            String name, ReplicaManager replicaManager, LeaderEndpoint leader, int fetchBackOffMs) {
        this(name, replicaManager, leader, fetchBackOffMs, 30);
    }

    ReplicaFetcherThread(
            String name,
            ReplicaManager replicaManager,
            LeaderEndpoint leader,
            int fetchBackOffMs,
            int timeoutSeconds) {
        super(name, false);
        this.replicaManager = replicaManager;
        this.leader = leader;
        this.fetchBackOffMs = fetchBackOffMs;
        this.timeoutSeconds = timeoutSeconds;
        this.serverMetricGroup = replicaManager.getServerMetricGroup();
    }

    public LeaderEndpoint getLeader() {
        return leader;
    }

    public int getBucketCount() {
        return fairBucketStatusMap.size();
    }

    @Override
    public void doWork() {
        maybeFetch();
        // TODO, if we support fetch from follower, we need to complete delayed fetch log operation
        // here.
    }

    private void maybeFetch() {
        Optional<FetchLogContext> fetchLogContextOpt =
                inLock(
                        bucketStatusMapLock,
                        () -> {
                            Optional<FetchLogContext> fetchLogContext = Optional.empty();
                            try {
                                fetchLogContext =
                                        leader.buildFetchLogContext(
                                                fairBucketStatusMap.bucketStatusMap());
                                if (!fetchLogContext.isPresent()) {
                                    LOG.trace(
                                            "There are no active buckets. Back off for {} ms before "
                                                    + "sending a fetch fetchLogRequest",
                                            fetchBackOffMs);
                                    bucketStatusMapCondition.await(
                                            fetchBackOffMs, TimeUnit.MILLISECONDS);
                                }
                            } catch (InterruptedException e) {
                                LOG.error("Interrupted while awaiting fetch back off ms.", e);
                            }
                            return fetchLogContext;
                        });

        fetchLogContextOpt.ifPresent(this::processFetchLogRequest);
    }

    void removeBuckets(Set<TableBucket> tableBuckets) throws InterruptedException {
        bucketStatusMapLock.lockInterruptibly();
        try {
            tableBuckets.forEach(fairBucketStatusMap::remove);
            snapshotTruncatedBuckets.removeAll(tableBuckets);
            divergenceSearchedBuckets.removeAll(tableBuckets);
        } finally {
            bucketStatusMapLock.unlock();
        }
    }

    void addBuckets(Map<TableBucket, InitialFetchStatus> initialFetchStatusMap)
            throws InterruptedException {
        bucketStatusMapLock.lockInterruptibly();
        try {
            initialFetchStatusMap.forEach(
                    (tableBucket, initialFetchStatus) -> {
                        BucketFetchStatus currentStatus =
                                fairBucketStatusMap.statusValue(tableBucket);
                        BucketFetchStatus updatedStatus =
                                bucketFetchStatus(tableBucket, initialFetchStatus, currentStatus);

                        fairBucketStatusMap.updateAndMoveToEnd(tableBucket, updatedStatus);
                    });

            bucketStatusMapCondition.signalAll();
        } finally {
            bucketStatusMapLock.unlock();
        }
    }

    private void removeBucket(TableBucket tableBucket) {
        try {
            inLock(bucketStatusMapLock, () -> removeBuckets(Collections.singleton(tableBucket)));
        } catch (InterruptedException e) {
            LOG.error("Interrupted while marking bucket as failed.", e);
        }
    }

    private void delayBuckets(Set<TableBucket> buckets, long delay) throws InterruptedException {
        bucketStatusMapLock.lockInterruptibly();
        try {
            for (TableBucket tableBucket : buckets) {
                BucketFetchStatus currentFetchStatus = fairBucketStatusMap.statusValue(tableBucket);
                if (currentFetchStatus != null && !currentFetchStatus.isDelayed()) {
                    // Updating the bucket fetch status and moving to end with a new DelayedItem.
                    BucketFetchStatus updatedFetchStatus =
                            new BucketFetchStatus(
                                    currentFetchStatus.tableId(),
                                    currentFetchStatus.tablePath(),
                                    currentFetchStatus.fetchOffset(),
                                    new DelayedItem(delay));
                    fairBucketStatusMap.updateAndMoveToEnd(tableBucket, updatedFetchStatus);
                }
            }
            bucketStatusMapCondition.signalAll();
        } finally {
            bucketStatusMapLock.unlock();
        }
    }

    // TODO add fetch session to reduce the fetch request byte size.
    private void processFetchLogRequest(FetchLogContext fetchLogContext) {
        Set<TableBucket> bucketsWithError = new HashSet<>();
        FetchData responseData = null;
        FetchLogRequest fetchLogRequest = fetchLogContext.getFetchLogRequest();
        CompletableFuture<FetchData> fetchFuture = null;
        try {
            LOG.trace(
                    "Sending fetch log request {} to leader {}",
                    fetchLogRequest,
                    leader.leaderServerId());
            // TODO this need not blocking to wait fetch log complete, change to async, see
            // FLUSS-56115172.
            fetchFuture = leader.fetchLog(fetchLogContext);
            responseData = fetchFuture.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (Throwable t) {
            if (isRunning()) {
                LOG.warn(
                        "Error in response from leader server {} for fetch log request from table ids: {}",
                        leader.leaderServerId(),
                        fetchLogRequest.getTablesReqsList().stream()
                                .map(x -> x.getTableId())
                                .collect(Collectors.toSet()),
                        t);
                inLock(
                        bucketStatusMapLock,
                        () -> bucketsWithError.addAll(fairBucketStatusMap.bucketSet()));
            }
            // If the fetch timed out but the future may still complete later,
            // register a callback to release the ByteBuf when the late response arrives.
            // Without this, the pooled ByteBuf held by FetchLogResponse would never be
            // released, causing a Netty direct memory leak.
            if (fetchFuture != null) {
                fetchFuture.thenAccept(ReplicaFetcherThread::releaseFetchDataBuffer);
            }
        }

        if (responseData != null) {
            bucketStatusMapLock.lock();
            try {
                handleFetchLogResponse(responseData.getFetchLogResultMap(), bucketsWithError);
            } finally {
                // release buffer handle by fetchLogResponse.
                releaseFetchDataBuffer(responseData);
                bucketStatusMapLock.unlock();
            }
        }

        if (!bucketsWithError.isEmpty()) {
            handleBucketWithError(bucketsWithError);
        }
    }

    /** Releases the ByteBuf held by a FetchLogResponse in the given FetchData. */
    private static void releaseFetchDataBuffer(FetchData data) {
        if (data != null) {
            ByteBuf parsedByteBuf = data.getFetchLogResponse().getParsedByteBuf();
            if (parsedByteBuf != null) {
                ReferenceCountUtil.safeRelease(parsedByteBuf);
            }
        }
    }

    private void handleFetchLogResponse(
            Map<TableBucket, FetchLogResultForBucket> responseData,
            Set<TableBucket> replicasWithError) {
        responseData.forEach(
                (tableBucket, replicaData) -> {
                    BucketFetchStatus currentFetchStatus =
                            fairBucketStatusMap.statusValue(tableBucket);
                    if (currentFetchStatus == null || !currentFetchStatus.isReadyForFetch()) {
                        return;
                    }

                    // TODO different error using different fix way.
                    switch (replicaData.getError().error()) {
                        case NONE:
                            handleFetchLogResponseOfSuccessBucket(
                                    tableBucket, currentFetchStatus, replicaData);
                            break;
                        case LOG_OFFSET_OUT_OF_RANGE_EXCEPTION:
                            if (!handleOutOfRangeError(tableBucket, currentFetchStatus)) {
                                replicasWithError.add(tableBucket);
                            }
                            break;
                        case NOT_LEADER_OR_FOLLOWER:
                            LOG.debug(
                                    "Remote server is not the leader for replica {}, which indicate "
                                            + "that the replica is being moved.",
                                    tableBucket);
                            replicasWithError.add(tableBucket);
                            break;
                        default:
                            LOG.error(
                                    "Error in response for fetching replica {}, error message is {}",
                                    tableBucket,
                                    replicaData.getErrorMessage());
                            replicasWithError.add(tableBucket);
                    }
                });
    }

    private void handleFetchLogResponseOfSuccessBucket(
            TableBucket tableBucket,
            BucketFetchStatus currentFetchStatus,
            FetchLogResultForBucket replicaData) {
        try {
            long nextFetchOffset = -1L;
            if (replicaData.fetchFromRemote()) {
                nextFetchOffset = processFetchResultFromRemoteStorage(tableBucket, replicaData);
            } else {
                LogAppendInfo logAppendInfo =
                        processFetchResultFromLocalStorage(
                                tableBucket, currentFetchStatus.fetchOffset(), replicaData);
                if (logAppendInfo.validBytes() > 0) {
                    nextFetchOffset = logAppendInfo.lastOffset() + 1;
                }
            }

            // The leader can advance retention even when the fetch returns no records.
            Replica replica = replicaManager.getReplicaOrException(tableBucket);
            replica.updateFollowerWatermarks(
                    replicaData.getMinRetainOffset(), replicaData.getAllIndexAckedOffset());

            if (nextFetchOffset != -1L && fairBucketStatusMap.contains(tableBucket)) {
                BucketFetchStatus newFetchStatus =
                        new BucketFetchStatus(
                                currentFetchStatus.tableId(),
                                currentFetchStatus.tablePath(),
                                nextFetchOffset,
                                null);
                fairBucketStatusMap.updateAndMoveToEnd(tableBucket, newFetchStatus);
            }
        } catch (Exception e) {
            if (e instanceof CorruptMessageException
                    || e instanceof CorruptRecordException
                    || e instanceof InvalidRecordException) {
                LOG.error(
                        "Invalid record while fetching bucket {} from offset {}. Retrying at the same offset.",
                        tableBucket,
                        currentFetchStatus.fetchOffset(),
                        e);
            } else if (e instanceof StorageException) {
                LOG.error(
                        "Error while processing data for bucket {} at offset {}",
                        tableBucket,
                        currentFetchStatus.fetchOffset(),
                        e);
                removeBucket(tableBucket);
            } else if (e instanceof DuplicateSequenceException
                    || e instanceof OutOfOrderSequenceException
                    || e instanceof InvalidOffsetException) {
                // TODO this part of logic need to be removed after we introduce leader epoch cache.
                // Trace by https://github.com/apache/fluss/issues/673
                LOG.error(
                        "Found recoverable error while processing data for bucket {} at offset {}, try to "
                                + "truncate the diverged log",
                        tableBucket,
                        currentFetchStatus.fetchOffset(),
                        e);
                try {
                    recoverFromSequenceError(tableBucket, currentFetchStatus.tablePath());
                } catch (Exception ex) {
                    LOG.error(
                            "Error while truncating bucket {} at offset {}",
                            tableBucket,
                            currentFetchStatus.fetchOffset(),
                            ex);
                    removeBucket(tableBucket);
                }
            } else {
                LOG.error(
                        "Unexpected error occurred while processing data for bucket {} at offset {}",
                        tableBucket,
                        currentFetchStatus.fetchOffset(),
                        e);
                removeBucket(tableBucket);
            }
        }
    }

    private void recoverFromSequenceError(TableBucket tableBucket, TablePath tablePath)
            throws Exception {
        long leaderLocalEndOffsetWhileBecomeLeader =
                leader.fetchLeaderEndOffsetSnapshot(tableBucket)
                        .get(timeoutSeconds, TimeUnit.SECONDS);
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        long localLogEndOffset = replica.getLocalLogEndOffset();
        long nextFetchOffset = localLogEndOffset;
        DelayedItem delay = null;
        if (leaderLocalEndOffsetWhileBecomeLeader != 0L
                && leaderLocalEndOffsetWhileBecomeLeader < localLogEndOffset
                && snapshotTruncatedBuckets.add(tableBucket)) {
            // truncate to leaderEndOffsetSnapshot to reset follower's WriterState and fetch offset.
            truncate(tableBucket, leaderLocalEndOffsetWhileBecomeLeader);
            nextFetchOffset = leaderLocalEndOffsetWhileBecomeLeader;
        } else if (!divergenceSearchedBuckets.add(tableBucket)) {
            LOG.error(
                    "Bucket {} still fails at offset {} after a divergence search against leader "
                            + "{}, retrying after {} ms",
                    tableBucket,
                    localLogEndOffset,
                    leader.leaderServerId(),
                    fetchBackOffMs);
            delay = new DelayedItem(fetchBackOffMs);
        } else {
            // Truncate only from where the logs differ: the follower may still be in the ISR and be
            // elected with whatever it keeps.
            OptionalLong divergenceOffset =
                    new DivergenceSearch(replica, tablePath).find(localLogEndOffset);
            if (divergenceOffset.isPresent()) {
                LOG.warn(
                        "Log of bucket {} diverges from leader {} at offset {}, truncating to it",
                        tableBucket,
                        leader.leaderServerId(),
                        divergenceOffset.getAsLong());
                truncate(tableBucket, divergenceOffset.getAsLong());
                nextFetchOffset = divergenceOffset.getAsLong();
            } else {
                LOG.error(
                        "Bucket {} fails at offset {} and no divergence from leader {} was found, "
                                + "retrying after {} ms",
                        tableBucket,
                        localLogEndOffset,
                        leader.leaderServerId(),
                        fetchBackOffMs);
                delay = new DelayedItem(fetchBackOffMs);
            }
        }

        BucketFetchStatus bucketFetchStatus =
                new BucketFetchStatus(tableBucket.getTableId(), tablePath, nextFetchOffset, delay);
        fairBucketStatusMap.updateAndMoveToEnd(tableBucket, bucketFetchStatus);
    }

    /** Fetches the leader's batches from the given offset, or returns null if none can be sent. */
    @Nullable
    private FetchData fetchFromLeader(TableBucket tableBucket, TablePath tablePath, long offset)
            throws Exception {
        Optional<FetchLogContext> fetchLogContext =
                leader.buildFetchLogContext(
                        Collections.singletonMap(
                                tableBucket,
                                new BucketFetchStatus(
                                        tableBucket.getTableId(), tablePath, offset, null)));
        if (!fetchLogContext.isPresent()) {
            return null;
        }
        CompletableFuture<FetchData> fetchFuture = leader.fetchLog(fetchLogContext.get());
        try {
            return fetchFuture.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (Exception e) {
            fetchFuture.thenAccept(ReplicaFetcherThread::releaseFetchDataBuffer);
            throw e;
        }
    }

    private boolean handleOutOfRangeError(TableBucket tableBucket, BucketFetchStatus fetchStatus) {
        try {
            BucketFetchStatus newFetchStatus = fetchOffsetAndTruncate(tableBucket);
            fairBucketStatusMap.updateAndMoveToEnd(tableBucket, newFetchStatus);
            LOG.info(
                    "Current offset {} for table bucket {} is out of range, which typically implies "
                            + "a leader change, Reset fetch offset to {}",
                    fetchStatus.fetchOffset(),
                    tableBucket,
                    newFetchStatus.fetchOffset());
        } catch (Exception e) {
            LOG.error("Error getting fetch offset for {} due to error", tableBucket, e);
            return false;
        }
        return true;
    }

    /** Handle a replica whose offset is out of range and return a new fetch offset. */
    private BucketFetchStatus fetchOffsetAndTruncate(TableBucket tableBucket) throws Exception {
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        long replicaEndOffset = replica.getLocalLogEndOffset();

        /*
         * Unclean leader election: A follower goes down, in the meanwhile the leader keeps
         * appending messages. The follower comes back up, and before it has completely caught up
         * with the leader's logs, all replicas in the ISR go down. The follower is now uncleanly
         * elected as the new leader, and it starts appending messages from the client. The old
         * leader comes back up, becomes a follower, and it may discover that the current leader's
         * end offset is behind its own end offset.
         *
         * <p>In such a case, truncate the current follower's log to the current leader's end offset
         * and continue fetching.
         *
         * <p>There is a potential for a mismatch between the logs of the two replicas here. We
         * don't fix this mismatch as of now.
         */
        long leaderEndOffset =
                leader.fetchLocalLogEndOffset(tableBucket).get(timeoutSeconds, TimeUnit.SECONDS);
        if (leaderEndOffset < replicaEndOffset) {
            LOG.warn(
                    "Reset fetch offset for bucket {} from {} to current leader's latest offset {}",
                    tableBucket,
                    replicaEndOffset,
                    leaderEndOffset);
            truncate(tableBucket, leaderEndOffset);
            return new BucketFetchStatus(
                    tableBucket.getTableId(), replica.getTablePath(), leaderEndOffset, null);
        } else {
            /*
             * If the leader's log end offset is greater than the follower's log end offset,
             * there are two possibilities:
             * 1. The follower could have been down for a long time and when
             *    it starts up, its end offset could be smaller than the leader's start offset because the
             *    leader has deleted old logs (log.logEndOffset < leaderStartOffset).
             * 2. When unclean leader election occurs, it is possible that the old leader's high watermark
             *    is greater than the new leader's log end offset. So when the old leader truncates its offset
             *    to its high watermark and starts to fetch from the new leader, an OffsetOutOfRangeException
             *    will be thrown. After that some more messages are write to the new leader. While the old leader
             *    is trying to handle the OffsetOutOfRangeException and query the log end offset of the new leader,
             *    the new leader's log end offset becomes higher than the follower's log end offset.
             *
             * If the follower's current log end offset is smaller than the leader's log
             * start offset, the follower should truncate all its logs, roll out a new segment and start to fetch
             * from the current leader's log start offset since the data are all stale.
             *
             * In the second case, the follower should just keep the current log segments and retry the fetch.
             * In the second case, there will be some inconsistency of data between old and new leader. We are
             * not solving it here. If users want to have strong consistency guarantees, appropriate configurations
             * needs to be set for both tablet servers and producers.
             *
             * */
            long leaderStartOffset =
                    leader.fetchLocalLogStartOffset(tableBucket)
                            .get(timeoutSeconds, TimeUnit.SECONDS);
            LOG.warn(
                    "Reset fetch offset for bucket {} from {} to current leader's start offset {}",
                    tableBucket,
                    replicaEndOffset,
                    leaderEndOffset);
            // Only truncate log when current leader's log start offset is greater than follower's
            // log end offset.
            if (leaderStartOffset > replicaEndOffset) {
                truncateFullyAndStartAt(tableBucket, leaderStartOffset);
            }

            long offsetToFetch = Math.max(leaderStartOffset, replicaEndOffset);
            return new BucketFetchStatus(
                    tableBucket.getTableId(), replica.getTablePath(), offsetToFetch, null);
        }
    }

    private void handleBucketWithError(Set<TableBucket> buckets) {
        if (!buckets.isEmpty()) {
            LOG.debug("Handling errors in processFetchLogRequest for buckets {}", buckets);
            try {
                delayBuckets(buckets, fetchBackOffMs);
            } catch (InterruptedException e) {
                LOG.error("Interrupted while handle replica with error.", e);
            }
        }
    }

    /**
     * Returns initial bucket fetch status based on current status and the provided {@link
     * InitialFetchStatus}.
     */
    private BucketFetchStatus bucketFetchStatus(
            TableBucket tableBucket,
            InitialFetchStatus initialFetchStatus,
            @Nullable BucketFetchStatus currentFetchStatus) {
        if (currentFetchStatus != null) {
            return currentFetchStatus;
        } else {
            return new BucketFetchStatus(
                    tableBucket.getTableId(),
                    initialFetchStatus.tablePath(),
                    initialFetchStatus.initOffset(),
                    null);
        }
    }

    Optional<BucketFetchStatus> fetchStatus(TableBucket tableBucket) {
        return inLock(
                bucketStatusMapLock,
                () -> Optional.ofNullable(fairBucketStatusMap.statusValue(tableBucket)));
    }

    private LogAppendInfo processFetchResultFromLocalStorage(
            TableBucket tableBucket, long fetchOffset, FetchLogResultForBucket replicaData)
            throws Exception {
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        LogTablet logTablet = replica.getLogTablet();

        MemoryLogRecords records = (MemoryLogRecords) replicaData.recordsOrEmpty();
        if (fetchOffset != logTablet.localLogEndOffset()) {
            throw new IllegalStateException(
                    String.format(
                            "Offset mismatch for replica %s: fetched offset %s, log end offset %s",
                            tableBucket, fetchOffset, logTablet.localLogEndOffset()));
        }

        LOG.trace(
                "Follower has replica log end offset {} for replica {}. received {} bytes of message and leader high watermark {}",
                logTablet.localLogEndOffset(),
                tableBucket,
                records.sizeInBytes(),
                replicaData.getHighWatermark());

        // Append the messages to the follower log tablet.
        LogAppendInfo logAppendInfo = replica.appendRecordsToFollower(records);
        LOG.trace(
                "Follower has replica log end offset {} after appending {} bytes of messages for replica {}",
                logTablet.localLogEndOffset(),
                records.sizeInBytes(),
                tableBucket);

        // For the follower replica, we do not need to keep its segment base offset and physical
        // position. These values will be computed upon becoming leader or handling a preferred read
        // replica fetch.
        // TODO, to avoid lose data in case of leader change, we now change to update highWatermark
        // first for follower instead of first for leader. The reason why can see
        // https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation
        // for more details. However, this is just a temporary solution, if we want to have a strong
        // consistency guarantee, we should do as KIP-101 do, trace by:
        // https://github.com/apache/fluss/issues/673
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        LOG.trace(
                "Follower received high watermark {} from the leader for replica {}",
                replicaData.getHighWatermark(),
                tableBucket);

        serverMetricGroup.replicationBytesIn().inc(records.sizeInBytes());

        return logAppendInfo;
    }

    private long processFetchResultFromRemoteStorage(
            TableBucket tb, FetchLogResultForBucket replicaData) {
        RemoteLogFetchInfo rlFetchInfo = replicaData.remoteLogFetchInfo();
        checkNotNull(rlFetchInfo, "RemoteLogFetchInfo is null");
        Replica replica = replicaManager.getReplicaOrException(tb);
        RemoteLogManager rlm = replicaManager.getRemoteLogManager();

        // TODO after introduce leader epoch cache, we need to rebuild the local leader epoch
        // cache. Trace by https://github.com/apache/fluss/issues/673

        // update next fetch offset and writer id snapshot in local.
        RemoteLogSegment remoteLogSegmentWithMaxStartOffset =
                rlFetchInfo
                        .remoteLogSegmentList()
                        .get(rlFetchInfo.remoteLogSegmentList().size() - 1);
        // build writer snapshots until remoteLogSegment.endOffset() and start segment from
        // until remoteLogSegment.endOffset().
        long nextFetchOffset = remoteLogSegmentWithMaxStartOffset.remoteLogEndOffset();

        try {
            // Truncate the existing local log before restoring the writer id snapshots.
            replica.truncateFullyAndStartAt(nextFetchOffset);

            // TODO maybe need increase log start offset.

            LogTablet log = replica.getLogTablet();
            // 1. Perform a truncate before calling buildWriterIdSnapshotFile() to ensure that all
            // historical data is completely cleaned up.
            log.writerStateManager().truncateFullyAndStartAt(0L);

            // 2. download writer id snapshots from remote storage.
            File snapshotFile = FlussPaths.writerSnapshotFile(log.getLogDir(), nextFetchOffset);
            buildWriterIdSnapshotFile(
                    snapshotFile,
                    new FsPath(rlFetchInfo.remoteLogTabletDir()),
                    remoteLogSegmentWithMaxStartOffset,
                    rlm);

            // 3. Perform a reloadSnapshots after buildWriterIdSnapshotFile() to load the latest
            // downloaded writerId snapshot file into the writerStateManager.
            // Note: This must occur  after the file is downloaded, so we cannot call
            // truncateFullyAndReloadSnapshots() here to avoid  deleting the newly downloaded
            // writerId snapshot file.
            log.writerStateManager().reloadSnapshots();
            log.loadWriterSnapshot(nextFetchOffset);
            LOG.info(
                    "Build the writer snapshots from remote storage for {} with active "
                            + "writer size: {} and remoteLogEndOffset: {}",
                    tb,
                    log.writerStateManager().activeWriters().size(),
                    nextFetchOffset);
        } catch (Exception e) {
            LOG.error(
                    "Failed to truncate and restore writer snapshot for {} while log hash been moved to remote",
                    tb,
                    e);
        }
        return nextFetchOffset;
    }

    private void buildWriterIdSnapshotFile(
            File snapshotFile,
            FsPath remoteLogTabletDir,
            RemoteLogSegment remoteLogSegment,
            RemoteLogManager rlm)
            throws RemoteStorageException, IOException {
        File tmpSnapshotFile = new File(snapshotFile.getAbsolutePath() + ".tmp");
        // Copy it to snapshot file in atomic manner.
        try (InputStream input =
                rlm.getRemoteLogStorage()
                        .fetchIndex(
                                remoteLogTabletDir,
                                remoteLogSegment,
                                IndexType.WRITER_ID_SNAPSHOT)) {
            Files.copy(input, tmpSnapshotFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
        FileUtils.atomicMoveWithFallback(tmpSnapshotFile.toPath(), snapshotFile.toPath(), false);
    }

    private void truncate(TableBucket tableBucket, long offset) {
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        LogTablet log = replica.getLogTablet();

        if (offset < log.getHighWatermark()) {
            LOG.warn(
                    "Truncating {} to offset {} below high watermark {}",
                    tableBucket,
                    offset,
                    log.getHighWatermark());
        }

        replica.truncateTo(offset);
    }

    private void truncateFullyAndStartAt(TableBucket tableBucket, long offset) {
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        replica.truncateFullyAndStartAt(offset);
    }

    @Override
    public boolean initiateShutdown() {
        return super.initiateShutdown();
    }

    @Override
    public void awaitShutdown() throws InterruptedException {
        super.awaitShutdown();
        // We don't expect any exceptions here, but catch and log any errors to avoid failing the
        // caller, especially during shutdown. It is safe to catch the exception here without
        // causing correctness issue because we are going to shut down the thread and will not
        // re-use the leaderEndpoint anyway.
        try {
            leader.close();
        } catch (Throwable t) {
            LOG.error("Failed to close after shutting down replica fetcher thread.", t);
        }
    }

    @Override
    public void shutdown() throws InterruptedException {
        initiateShutdown();
        inLock(bucketStatusMapLock, bucketStatusMapCondition::signalAll);
        awaitShutdown();
    }

    /**
     * Finds where the follower's log diverges from the leader's. Batches match when their offsets
     * and checksums are equal; the checksum covers the writer id, batch sequence and records.
     */
    private final class DivergenceSearch {
        private final Replica replica;
        private final TablePath tablePath;
        private int fetchesLeft = MAX_DIVERGENCE_SEARCH_FETCHES;

        private DivergenceSearch(Replica replica, TablePath tablePath) {
            this.replica = replica;
            this.tablePath = tablePath;
        }

        /**
         * Returns the base offset of the follower's first batch that differs from the leader's,
         * searching back from the log end in growing windows.
         */
        private OptionalLong find(long logEndOffset) throws Exception {
            long localLogStartOffset = replica.getLocalLogStartOffset();
            long firstComparableOffset =
                    Math.max(
                            localLogStartOffset,
                            leader.fetchLocalLogStartOffset(replica.getTableBucket())
                                    .get(timeoutSeconds, TimeUnit.SECONDS));
            if (firstComparableOffset >= logEndOffset) {
                return OptionalLong.empty();
            }

            long window = INITIAL_DIVERGENCE_SEARCH_OFFSETS;
            long startOffset;
            OptionalLong mismatchOffset;
            // The window doubles each pass, so startOffset reaches firstComparableOffset.
            do {
                startOffset = Math.max(firstComparableOffset, logEndOffset - window);
                mismatchOffset = firstMismatch(startOffset, logEndOffset);
                if (!mismatchOffset.isPresent() || mismatchOffset.getAsLong() > startOffset) {
                    // No mismatch, or the batch holding startOffset matched, so the logs agree up
                    // to the mismatch.
                    return mismatchOffset;
                }
                window *= 2;
            } while (startOffset > firstComparableOffset);

            // Even the first comparable batch differs. Truncate there only if the follower has no
            // batches below the leader's local log start.
            return firstComparableOffset == localLogStartOffset
                    ? mismatchOffset
                    : OptionalLong.empty();
        }

        /**
         * Returns the base offset of the first follower batch from {@code startOffset} up to {@code
         * endOffset} that differs from the leader's. Returns empty if all match, or if the leader's
         * batches can't be compared within the fetch limit.
         */
        private OptionalLong firstMismatch(long startOffset, long endOffset) throws Exception {
            TableBucket tableBucket = replica.getTableBucket();
            long offset = startOffset;
            while (offset < endOffset && fetchesLeft-- > 0) {
                FetchData fetchData = fetchFromLeader(tableBucket, tablePath, offset);
                if (fetchData == null) {
                    return OptionalLong.empty();
                }
                try {
                    FetchLogResultForBucket result =
                            fetchData.getFetchLogResultMap().get(tableBucket);
                    if (result == null || result.failed() || result.fetchFromRemote()) {
                        return OptionalLong.empty();
                    }
                    LogRecords leaderRecords = result.recordsOrEmpty();
                    // Matching batches have equal sizes, so this many bytes covers the same range.
                    Iterator<LogRecordBatch> followerBatches =
                            replica.getLogTablet()
                                    .read(
                                            offset,
                                            leaderRecords.sizeInBytes(),
                                            FetchIsolation.LOG_END,
                                            true)
                                    .getRecords()
                                    .batches()
                                    .iterator();
                    long nextOffset = offset;
                    for (LogRecordBatch leaderBatch : leaderRecords.batches()) {
                        if (nextOffset >= endOffset || !followerBatches.hasNext()) {
                            break;
                        }
                        LogRecordBatch followerBatch = followerBatches.next();
                        if (followerBatch.baseLogOffset() != leaderBatch.baseLogOffset()
                                || followerBatch.lastLogOffset() != leaderBatch.lastLogOffset()
                                || followerBatch.checksum() != leaderBatch.checksum()) {
                            return OptionalLong.of(followerBatch.baseLogOffset());
                        }
                        nextOffset = followerBatch.nextLogOffset();
                    }
                    if (nextOffset == offset) {
                        // The leader returned nothing to compare; fetching again would loop.
                        return OptionalLong.empty();
                    }
                    offset = nextOffset;
                } finally {
                    releaseFetchDataBuffer(fetchData);
                }
            }
            return OptionalLong.empty();
        }
    }
}
