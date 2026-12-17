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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecordReadContext.SchemaResolution;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.ShutdownableThread;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Lock order: lifecycleLock precedes the coordinator, bufferLock and window locks. bufferLock may
 * nest a window lock. Retry state and budget locks are leaves. Call budget.release and
 * scheduleBucket outside bufferLock. Run capacityListener outside the budget lock and
 * onWindowComplete outside the window lock so callbacks cannot invert the lock order.
 */
@Internal
@ThreadSafe
public final class IndexReplicationManager implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(IndexReplicationManager.class);
    private static final long IDLE_MS = 50L;
    private final Clock clock;
    private final TabletServerMetricGroup metrics;
    private final RemoteLogManager remoteLogManager;
    private final Executor ioExecutor;
    private final IndexSendBuffer sendBuffer;
    private final IndexSourceReader.RemoteSessions remoteSessions;
    private final IndexReplicationCoordinator coordinator;
    private final ReplicatorWorker[] workers;
    // Reserve the bucket synchronously and route sender failures back to its current owner.
    private final Map<TableBucket, IndexReplicator> activeReplicators = new ConcurrentHashMap<>();
    private final IndexSender sender;
    private final int sourceReadTargetBytes;
    private final long maxTransportRequestBytes;
    private final ExponentialBackoff backoff;
    private volatile boolean closed;

    /** Starts the index replication readers and senders. */
    public IndexReplicationManager(
            Configuration conf,
            TabletServerMetadataCache cache,
            RpcClient rpcClient,
            RemoteLogManager remoteLogManager,
            Executor ioExecutor,
            TabletServerMetricGroup metrics,
            Clock clock,
            FatalErrorHandler fatalErrorHandler) {
        this.clock = clock;
        this.metrics = metrics;
        this.remoteLogManager = remoteLogManager;
        this.ioExecutor = ioExecutor;
        int readers = conf.get(ConfigOptions.INDEX_REPLICATION_READER_THREADS);
        int senders = conf.get(ConfigOptions.INDEX_REPLICATION_SENDER_THREADS);
        long sourceBytes = conf.get(ConfigOptions.INDEX_REPLICATION_SOURCE_MAX_BYTES).getBytes();
        long targetRequestBytes =
                conf.get(ConfigOptions.INDEX_REPLICATION_REQUEST_TARGET_BYTES).getBytes();
        long bufferBytes = conf.get(ConfigOptions.INDEX_REPLICATION_BUFFER_MAX_BYTES).getBytes();
        long retryMs = conf.get(ConfigOptions.INDEX_REPLICATION_RETRY_BACKOFF_MAX).toMillis();
        checkArgument(readers > 0, "index.replication.reader.threads must be positive");
        checkArgument(senders > 0, "index.replication.sender.threads must be positive");
        checkArgument(
                sourceBytes > 0 && sourceBytes <= Integer.MAX_VALUE,
                "index.replication.source.max-bytes must be in [1, 2147483647]");
        checkArgument(
                targetRequestBytes > 0, "index.replication.request.target-bytes must be positive");
        checkArgument(
                bufferBytes >= IndexBufferBudget.PAGE_SIZE,
                "index.replication.buffer.max-bytes must be at least %s bytes",
                IndexBufferBudget.PAGE_SIZE);
        checkArgument(
                retryMs >= 100 && retryMs <= Integer.MAX_VALUE,
                "index.replication.retry-backoff-max must be in [100, 2147483647] ms");
        sourceReadTargetBytes = (int) sourceBytes;
        maxTransportRequestBytes = conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes();
        backoff = new ExponentialBackoff(100, 2, retryMs, 0.2);
        sendBuffer = new IndexSendBuffer(bufferBytes);
        remoteSessions = new IndexSourceReader.RemoteSessions(readers);
        coordinator = new IndexReplicationCoordinator(readers);
        workers = new ReplicatorWorker[readers];
        for (int index = 0; index < readers; index++) {
            workers[index] = new ReplicatorWorker(index);
        }
        sendBuffer
                .budget()
                .setCapacityListener(
                        () -> {
                            for (ReplicatorWorker worker : workers) {
                                worker.scheduler.onCapacityAvailable();
                            }
                        });
        String listener = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        sender =
                new IndexSender(
                        sendBuffer,
                        IndexSender.leaderResolver(cache),
                        IndexSender.gatewayProvider(cache, listener, rpcClient),
                        bucket -> {
                            onRetry();
                            IndexReplicator replicator = activeReplicators.get(bucket);
                            if (replicator != null) {
                                replicator.wakeup();
                            }
                        },
                        fatalErrorHandler,
                        senders,
                        targetRequestBytes,
                        maxTransportRequestBytes,
                        IndexReplicator.REQUEST_TIMEOUT_MS);
        try {
            sender.start();
            for (ReplicatorWorker worker : workers) {
                worker.start();
            }
        } catch (RuntimeException | Error failure) {
            close();
            throw failure;
        }
    }

    /** Starts replay for a source leader from its recovered all-index acknowledgement boundary. */
    @Nullable
    public IndexReplicator startReplication(
            TableInfo table,
            LogTablet log,
            SchemaGetter schemas,
            long startOffset,
            Map<String, IndexTableInfo> indexTables,
            IndexReplicator.IndexProgressListener listener,
            TableMetricGroup tableMetrics) {
        if (closed) {
            return null;
        }
        Map<String, IndexReplicationMetricGroup.Source> metricSources = new ConcurrentHashMap<>();
        AtomicReference<IndexReplicator> replicatorRef = new AtomicReference<>();
        LogRecordReadContext context = null;
        try {
            List<IndexReplicationEncoder> encoders =
                    IndexReplicationEncoder.createAll(table, log.getTableBucket(), indexTables);
            context =
                    LogRecordReadContext.createReadContext(
                            table, false, SchemaResolution.DYNAMIC, null, schemas, null);
            for (Schema.Index index : table.getSchema().getIndexes()) {
                metricSources.put(
                        index.getIndexName(),
                        tableMetrics.addIndexReplicationSource(
                                index, clock, log::getHighWatermark, startOffset));
            }
            IndexWorkerScheduler owner = worker(log.getTableBucket()).scheduler;
            IndexReplicator replicator =
                    new IndexReplicator(
                            new IndexSourceReader(
                                    log, remoteLogManager, ioExecutor, remoteSessions),
                            encoders,
                            metricSources,
                            sendBuffer,
                            context,
                            startOffset,
                            sourceReadTargetBytes,
                            listener,
                            coordinator,
                            () -> owner.markReady(replicatorRef.get()),
                            backoff,
                            clock,
                            this::onRetry,
                            maxTransportRequestBytes,
                            source -> {
                                if (metricSources.values().remove(source)) {
                                    tableMetrics.removeIndexReplicationSource(source);
                                }
                            },
                            () -> {
                                try {
                                    unregister(replicatorRef.get());
                                } finally {
                                    metricSources.forEach(
                                            (name, source) -> {
                                                if (metricSources.remove(name, source)) {
                                                    tableMetrics.removeIndexReplicationSource(
                                                            source);
                                                }
                                            });
                                }
                            });
            replicatorRef.set(replicator);
            register(replicator);
            return replicator;
        } catch (RuntimeException | Error failure) {
            try {
                if (replicatorRef.get() != null) {
                    replicatorRef.get().close();
                } else if (context != null) {
                    try {
                        context.close();
                    } finally {
                        metricSources.values().forEach(tableMetrics::removeIndexReplicationSource);
                    }
                }
            } catch (RuntimeException | Error cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private ReplicatorWorker worker(TableBucket bucket) {
        return workers[Math.floorMod(bucket.hashCode(), workers.length)];
    }

    private void register(IndexReplicator replicator) {
        TableBucket bucket = replicator.sourceBucket();
        checkState(
                activeReplicators.putIfAbsent(bucket, replicator) == null,
                "Replicator already registered: %s",
                bucket);
        worker(bucket).scheduler.register(replicator);
    }

    private void unregister(IndexReplicator replicator) {
        TableBucket bucket = replicator.sourceBucket();
        worker(bucket).scheduler.unregister(replicator);
        activeReplicators.remove(bucket, replicator);
    }

    private void onRetry() {
        metrics.indexReplicationRetries().inc();
    }

    /** Returns the fraction of charged encoded payload pages. */
    public double bufferUsageRatio() {
        return (double) sendBuffer.budget().reservedBytes() / sendBuffer.budget().capacityBytes();
    }

    /** Returns whether index replication has been shut down. */
    public boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        long deadlineNanos =
                System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(IndexSender.DEFAULT_SHUTDOWN_TIMEOUT_MS);
        // Signal readers first to stop new polls while the sender drains. Time spent closing
        // the sender counts against the reader deadline, so shutdown gets no second wait window.
        for (ReplicatorWorker worker : workers) {
            worker.initiateShutdown();
            worker.wakeup();
        }
        sender.close();
        List<String> stillRunning = ShutdownableThread.awaitShutdown(workers, deadlineNanos);
        if (!stillRunning.isEmpty()) {
            LOG.warn(
                    "Index replication readers still running after {} ms: {}",
                    IndexSender.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                    stillRunning);
        }
    }

    private final class ReplicatorWorker extends ShutdownableThread {
        private final IndexWorkerScheduler scheduler;

        private ReplicatorWorker(int workerId) {
            super("index-replicator-" + workerId, false);
            scheduler =
                    new IndexWorkerScheduler(
                            coordinator,
                            clock,
                            TimeUnit.MILLISECONDS.toNanos(IDLE_MS),
                            this::wakeup);
        }

        private void wakeup() {
            LockSupport.unpark(this);
        }

        /** Parks only after exhausting runnable replicators, retaining an early wakeup permit. */
        @Override
        public void doWork() {
            if (!scheduler.poll() && !scheduler.hasPendingEvents()) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(IDLE_MS));
            }
        }
    }
}
