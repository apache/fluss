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
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.utils.FatalErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.concurrent.Scheduler;
import org.apache.fluss.utils.concurrent.ShutdownableThread;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.concurrent.ThreadSafe;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Owns node-wide routing, worker pools, payload admission and deferred initialization. */
@Internal
@ThreadSafe
public final class IndexReplicationManager implements AutoCloseable {
    private static final long IDLE_MS = 50L;
    private final Clock clock;
    private final ZooKeeperClient zkClient;
    private final TabletServerMetricGroup metrics;
    private final RemoteLogManager remoteLogManager;
    private final Executor ioExecutor;
    private final IndexSendBuffer sendBuffer;
    private final IndexSourceReader.RemoteSessions remoteSessions;
    private final IndexReplicationScheduler scheduler;
    private final ReplicatorWorker[] workers;
    private final IndexSender sender;
    private final int sourceReadTargetBytes;
    private final long maxTransportRequestBytes;
    private final ExponentialBackoff backoff;
    private final Scheduler timer;
    private final Consumer<Runnable> dispatcher;
    private final Predicate<MetadataLookup> retryDeferredSources;
    private long metadataRetryAttempts;
    private volatile boolean closed;
    private boolean retryScheduled;

    /** Starts replication using the replica state-change dispatcher for metadata retries. */
    public IndexReplicationManager(
            Configuration conf,
            TabletServerMetadataCache cache,
            ZooKeeperClient zkClient,
            RpcClient rpcClient,
            RemoteLogManager remoteLogManager,
            Executor ioExecutor,
            TabletServerMetricGroup metrics,
            Scheduler timer,
            Clock clock,
            FatalErrorHandler fatalErrorHandler,
            Consumer<Runnable> dispatcher,
            Predicate<MetadataLookup> retryDeferredSources) {
        this.clock = clock;
        this.zkClient = zkClient;
        this.metrics = metrics;
        this.remoteLogManager = remoteLogManager;
        this.ioExecutor = ioExecutor;
        this.timer = timer;
        this.dispatcher = dispatcher;
        this.retryDeferredSources = retryDeferredSources;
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
                bufferBytes >= IndexSendBuffer.PAGE_SIZE,
                "index.replication.buffer.max-bytes must be at least %s bytes",
                IndexSendBuffer.PAGE_SIZE);
        checkArgument(
                retryMs >= 100 && retryMs <= Integer.MAX_VALUE,
                "index.replication.retry-backoff-max must be in [100, 2147483647] ms");
        sourceReadTargetBytes = (int) sourceBytes;
        maxTransportRequestBytes = conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes();
        backoff = new ExponentialBackoff(100, 2, retryMs, 0.2);
        sendBuffer = new IndexSendBuffer(bufferBytes);
        remoteSessions = new IndexSourceReader.RemoteSessions(readers);
        scheduler = new IndexReplicationScheduler(readers);
        workers = new ReplicatorWorker[readers];
        for (int index = 0; index < readers; index++) {
            workers[index] = new ReplicatorWorker(index);
        }
        sendBuffer.setCapacityListener(
                () -> {
                    for (ReplicatorWorker worker : workers) {
                        worker.wakeup();
                    }
                });
        String listener = conf.get(ConfigOptions.INTERNAL_LISTENER_NAME);
        sender =
                new IndexSender(
                        sendBuffer,
                        IndexSender.leaderResolver(cache),
                        IndexSender.gatewayProvider(cache, listener, rpcClient),
                        this::onRetry,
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

    /** Schedules one retry chain for all deferred sources under the state-change lock. */
    void scheduleInitializationRetry() {
        if (closed || retryScheduled) {
            return;
        }
        retryScheduled = true;
        timer.scheduleOnce(
                "index-metadata-retry",
                () -> dispatcher.accept(this::retryRound),
                backoff.backoff(metadataRetryAttempts++));
    }

    private void retryRound() {
        retryScheduled = false;
        if (!closed && retryDeferredSources.test(new MetadataLookup())) {
            scheduleInitializationRetry();
        } else {
            metadataRetryAttempts = 0;
        }
    }

    /**
     * Shares one metadata lookup per table schema within a leader activation batch or retry round.
     */
    public static final class MetadataLookup {
        private final Map<Tuple2<Long, Integer>, Optional<Map<String, IndexTableInfo>>> resolved =
                new HashMap<>();

        Optional<Map<String, IndexTableInfo>> resolve(
                IndexReplicationSupervisor source, TableInfo table) {
            return resolved.computeIfAbsent(
                    Tuple2.of(table.getTableId(), table.getSchemaId()),
                    ignored -> source.resolveIndexTables(table));
        }
    }

    /** Creates a replica-scoped leader lifecycle owner. */
    public IndexReplicationSupervisor createSupervisor(
            LogTablet log,
            SchemaGetter schemas,
            IndexReplicationSupervisor.IndexProgressListener listener,
            TableMetricGroup tableMetrics) {
        return new IndexReplicationSupervisor(
                this,
                log,
                schemas,
                listener,
                tableMetrics,
                table -> zkClient.getIndexRegistrations(table.getTablePath(), table.getSchema()),
                clock);
    }

    IndexReplicator createReplicator(
            LogTablet log,
            List<IndexReplicationEncoder> encoders,
            Map<String, IndexReplicationMetricGroup.Source> sources,
            LogRecordReadContext context,
            long start,
            IndexReplicationSupervisor.IndexProgressListener listener) {
        return new IndexReplicator(
                new IndexSourceReader(log, remoteLogManager, ioExecutor, remoteSessions),
                encoders,
                sources,
                sendBuffer,
                context,
                start,
                sourceReadTargetBytes,
                listener,
                scheduler,
                worker(log.getTableBucket())::wakeup,
                backoff,
                clock,
                this::onRetry,
                maxTransportRequestBytes);
    }

    private ReplicatorWorker worker(TableBucket bucket) {
        return workers[Math.floorMod(bucket.hashCode(), workers.length)];
    }

    void register(IndexReplicator source) {
        scheduler.register(worker(source.sourceBucket()).workerId, source);
    }

    void unregister(IndexReplicator source) {
        scheduler.unregister(worker(source.sourceBucket()).workerId, source);
    }

    /** Counts each deferred source, read, index build or requeued target batch. */
    void onRetry() {
        metrics.indexReplicationRetries().inc();
    }

    /** Returns the fraction of charged encoded payload pages. */
    public double bufferUsageRatio() {
        return (double) sendBuffer.reservedBytes() / sendBuffer.capacityBytes();
    }

    /** Returns whether index replication has been shut down. */
    public boolean isClosed() {
        return closed;
    }

    /** Stops dispatch before the shared RPC client is closed. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        sender.close();
        for (ReplicatorWorker worker : workers) {
            worker.initiateShutdown();
            worker.wakeup();
        }
        awaitShutdown(workers);
    }

    static void awaitShutdown(ShutdownableThread[] workers) {
        boolean interrupted = false;
        for (ShutdownableThread worker : workers) {
            while (true) {
                try {
                    worker.awaitShutdown();
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private final class ReplicatorWorker extends ShutdownableThread {
        private final int workerId;

        private ReplicatorWorker(int workerId) {
            super("index-replicator-" + workerId, false);
            this.workerId = workerId;
        }

        private void wakeup() {
            LockSupport.unpark(this);
        }

        /** Parks only after exhausting runnable sources, retaining an early wakeup permit. */
        @Override
        public void doWork() {
            if (!scheduler.poll(workerId)) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(IDLE_MS));
            }
        }
    }
}
