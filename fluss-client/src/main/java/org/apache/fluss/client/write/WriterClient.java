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

package org.apache.fluss.client.write;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metrics.WriterMetricGroup;
import org.apache.fluss.client.write.RecordAccumulator.RecordAppendResult;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.utils.AutoPartitionStrategy;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.utils.ExceptionUtils.findThrowable;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.PartitionUtils.generateAutoPartitionTime;

/**
 * A client that write records to server.
 *
 * <p>The writer consists of a pool of buffer space that holds records that haven't yet been
 * transmitted to the tablet server as well as a background I/O thread that is responsible for
 * turning these records into requests and transmitting them to the cluster. Failure to close the
 * {@link WriterClient} after use will leak these resources.
 *
 * <p>The send method buffers records for batching and reports acknowledgements asynchronously. It
 * may block while resolving metadata or waiting for buffer space.
 */
@ThreadSafe
@Internal
public class WriterClient {
    private static final Logger LOG = LoggerFactory.getLogger(WriterClient.class);

    public static final String SENDER_THREAD_PREFIX = "fluss-write-sender";
    /**
     * {@link ConfigOptions#CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET} should be less than or
     * equal to this value when idempotence producer enabled to ensure message ordering.
     */
    private static final int MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE = 5;

    /**
     * The bounded time to wait for the sender thread to exit after it has been force closed. Once
     * force closed, the sender abandons all pending requests and exits promptly, so this is only a
     * safety net to avoid blocking close forever.
     */
    private static final long FORCE_CLOSE_TERMINATION_TIMEOUT_MS = 5000;

    private final Configuration conf;
    private final int maxRequestSize;
    private final RecordAccumulator accumulator;
    private final Sender sender;
    private final ExecutorService ioThreadPool;
    private final MetadataUpdater metadataUpdater;
    private final IdempotenceManager idempotenceManager;
    private final WriterMetricGroup writerMetricGroup;
    private final DynamicPartitionCreator dynamicPartitionCreator;

    public WriterClient(
            Configuration conf,
            MetadataUpdater metadataUpdater,
            ClientMetricGroup clientMetricGroup,
            Admin admin) {
        this(conf, metadataUpdater, new WriterMetricGroup(clientMetricGroup), admin);
    }

    public WriterClient(
            Configuration conf,
            MetadataUpdater metadataUpdater,
            WriterMetricGroup writerMetricGroup,
            Admin admin) {
        int maxRequestSizeLocal = -1;
        IdempotenceManager idempotenceManagerLocal = null;
        try {
            this.conf = conf;
            this.metadataUpdater = metadataUpdater;
            maxRequestSizeLocal =
                    (int) conf.get(ConfigOptions.CLIENT_WRITER_REQUEST_MAX_SIZE).getBytes();
            this.maxRequestSize = maxRequestSizeLocal;
            this.writerMetricGroup = writerMetricGroup;
            idempotenceManagerLocal = buildIdempotenceManager();
            this.idempotenceManager = idempotenceManagerLocal;

            short acks = configureAcks(idempotenceManager.idempotenceEnabled());
            int retries = configureRetries(idempotenceManager.idempotenceEnabled());
            this.accumulator =
                    new RecordAccumulator(
                            conf, idempotenceManager, writerMetricGroup, SystemClock.getInstance());
            this.sender = newSender(acks, retries);
            this.ioThreadPool = createThreadPool();
            ioThreadPool.submit(sender);

            this.dynamicPartitionCreator =
                    new DynamicPartitionCreator(
                            metadataUpdater,
                            admin,
                            conf.get(ConfigOptions.CLIENT_WRITER_DYNAMIC_CREATE_PARTITION_ENABLED),
                            sender::recordFatalError);
        } catch (Throwable t) {
            LOG.error("Failed to construct writer.", t);
            close(Duration.ofMillis(0));
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to construct writer. Max request size: %d bytes, Idempotence enabled: %b",
                            maxRequestSizeLocal,
                            idempotenceManagerLocal != null
                                    && idempotenceManagerLocal.idempotenceEnabled()),
                    t);
        }
    }

    /**
     * Asynchronously send a record to a table and invoke the provided callback when to send has
     * been acknowledged.
     */
    public void send(WriteRecord record, WriteCallback callback) {
        doSend(record, callback);
    }

    /**
     * Returns whether the idempotent writer is enabled. Non-idempotent operations like retract must
     * be rejected when this returns false, as retries may produce duplicates.
     */
    public boolean isIdempotenceEnabled() {
        return idempotenceManager.idempotenceEnabled();
    }

    /**
     * Invoking this method makes all buffered records immediately available to send (even if <code>
     * linger.ms</code> is greater than 0) and blocks on the completion of the requests associated
     * with these records. The post-condition of <code>flush()</code> is that any previously sent
     * record will have completed (e.g. <code>Future.isDone() == true</code>). A request is
     * considered completed when it is successfully acknowledged according to the <code>acks</code>
     * configuration you have specified or else it results in an error.
     *
     * <p>Other threads can continue sending records while one thread is blocked waiting for a flush
     * call to complete, however no guarantee is made about the completion of records sent after the
     * flush call begins.
     */
    public void flush() {
        LOG.trace("Flushing accumulated records in writer.");
        long start = System.currentTimeMillis();
        accumulator.beginFlush();
        sender.wakeup();
        try {
            accumulator.awaitFlushCompletion();
        } catch (InterruptedException e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Flush interrupted after %d ms. Writer may be in inconsistent state",
                            System.currentTimeMillis() - start),
                    e);
        }
        LOG.trace(
                "Flushed accumulated records in writer in {} ms.",
                System.currentTimeMillis() - start);
    }

    private void doSend(WriteRecord record, WriteCallback callback) {
        try {
            throwIfWriterClosed();

            TableInfo tableInfo = record.getTableInfo();
            PhysicalTablePath physicalTablePath = record.getPhysicalTablePath();
            PhysicalTablePath targetPath = physicalTablePath;
            boolean awaitingPartitionCreation = false;
            // Resolve retired partitions before appending so their records target the historical
            // partition.
            if (tableInfo.isPartitioned()) {
                boolean historicalPartitionEnabled =
                        accumulator.checkAndCacheHistoricalPartitionEnabled(tableInfo);
                if (historicalPartitionEnabled
                        && mayBeExpiredHistoricalPartition(
                                physicalTablePath, tableInfo, Instant.now())) {
                    targetPath = resolveHistoricalWriteTarget(physicalTablePath, tableInfo);
                } else {
                    awaitingPartitionCreation =
                            dynamicPartitionCreator.checkAndCreatePartitionAsync(
                                    physicalTablePath, tableInfo);
                }
            }

            RecordAppendResult result =
                    tableInfo.isPartitioned() && record.getBucketId() != null
                            ? appendToExplicitPartitionBucket(
                                    record, callback, targetPath, awaitingPartitionCreation)
                            : accumulator.append(record, callback, metadataUpdater.getCluster());

            if (result.batchIsFull || result.newBatchCreated) {
                LOG.trace(
                        "Waking up the sender since table {} is either full or getting a new batch",
                        record.getPhysicalTablePath());
                sender.wakeup();
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // A partition-creation failure may close the accumulator before this record is
            // registered. Preserve that failure instead of reporting only "Writer closed".
            Throwable fatalError = sender.getFatalError();
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to send record to table %s. Writer state: %s",
                            record.getPhysicalTablePath(),
                            sender != null && sender.isRunning() ? "running" : "closed"),
                    fatalError == null ? e : fatalError);
        }
    }

    private RecordAppendResult appendToExplicitPartitionBucket(
            WriteRecord record,
            WriteCallback callback,
            PhysicalTablePath targetPath,
            boolean awaitingPartitionCreation)
            throws Exception {
        Cluster cluster = metadataUpdater.getCluster();
        Integer bucketCount = getPartitionBucketCount(targetPath, cluster);
        Callable<Cluster> refresh =
                () ->
                        waitForBucketMetadata(
                                bucketCount,
                                targetPath,
                                metadataUpdater,
                                awaitingPartitionCreation,
                                conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT),
                                this::throwIfWriterClosed);
        if (bucketCount != null && record.getBucketId() < bucketCount) {
            // Re-creation can change key routing even when the requested bucket is in range.
            return accumulator.append(record, callback, cluster, refresh);
        }
        return accumulator.append(record, callback, refresh.call());
    }

    /**
     * Refreshes a missing partition layout or one that rejected the requested bucket. Concurrent
     * writers can reuse a new count obtained while waiting for the metadata lock.
     *
     * <p>The timeout prevents starting further requests after the budget expires. Waiting for the
     * shared metadata lock and an in-progress RPC can exceed it; the RPC has its own timeout.
     */
    static Cluster waitForBucketMetadata(
            @Nullable Integer rejectedBucketCount,
            PhysicalTablePath targetPath,
            MetadataUpdater metadataUpdater,
            boolean awaitingPartitionCreation,
            Duration timeout,
            Runnable checkWriterState)
            throws InterruptedException, TimeoutException {
        long startNanos = System.nanoTime();
        long timeoutMs = timeout.toMillis();
        while (true) {
            checkWriterState.run();
            try {
                synchronized (metadataUpdater) {
                    // A preceding caller may have resolved this layout while we waited for the
                    // same lock used by MetadataUpdater's blocking refresh.
                    checkWriterState.run();
                    Cluster cluster = metadataUpdater.getCluster();
                    Integer bucketCount = getPartitionBucketCount(targetPath, cluster);
                    if (bucketCount != null && !bucketCount.equals(rejectedBucketCount)) {
                        return cluster;
                    }
                    remainingMetadataWaitMs(targetPath, timeoutMs, startNanos);
                    cluster =
                            metadataUpdater.refreshPhysicalTableMetadata(
                                    Collections.singleton(targetPath));
                    if (cluster != null && getPartitionBucketCount(targetPath, cluster) != null) {
                        return cluster;
                    }
                }
            } catch (PartitionNotExistException e) {
                if (!awaitingPartitionCreation) {
                    throw e;
                }
            } catch (FlussRuntimeException e) {
                if (findThrowable(e, InterruptedException.class).isPresent()) {
                    Thread.currentThread().interrupt();
                }
                throw e;
            }
            checkWriterState.run();
            long remainingMs = remainingMetadataWaitMs(targetPath, timeoutMs, startNanos);
            Thread.sleep(Math.min(100, remainingMs));
        }
    }

    private static long remainingMetadataWaitMs(
            PhysicalTablePath targetPath, long timeoutMs, long startNanos) throws TimeoutException {
        long remainingMs =
                timeoutMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        if (remainingMs <= 0) {
            throw new TimeoutException(
                    "Could not resolve bucket metadata for "
                            + targetPath
                            + " within "
                            + timeoutMs
                            + " ms.");
        }
        return remainingMs;
    }

    @Nullable
    private static Integer getPartitionBucketCount(PhysicalTablePath targetPath, Cluster cluster) {
        Long partitionId = cluster.getPartitionId(targetPath).orElse(null);
        return partitionId == null
                ? null
                : cluster.getBucketCount(TableOrPartition.ofPartition(partitionId)).orElse(null);
    }

    /**
     * Returns whether a partition of a historical-partition-enabled table is old enough that it may
     * have expired under its retention policy.
     *
     * <p>This client-side precheck uses the time zone resolved from the table configuration. A
     * {@code true} result does not confirm that the partition is missing; the caller must refresh
     * metadata before routing the write to a historical partition. If the table does not explicitly
     * configure a time zone and the Client and Coordinator use different defaults, they may
     * classify partitions near the retention boundary differently. Late classification may fail a
     * write to an already removed original partition, while early classification only causes an
     * extra metadata refresh.
     */
    static boolean mayBeExpiredHistoricalPartition(
            PhysicalTablePath physicalTablePath, TableInfo tableInfo, Instant now) {
        // TODO: Move this per-record configuration and time calculation off the hot path by using
        // periodically refreshed, server-authoritative partition status; see
        // https://github.com/apache/fluss/issues/4161.
        String partitionName = physicalTablePath.getPartitionName();
        if (partitionName == null) {
            return false;
        }

        AutoPartitionStrategy strategy = tableInfo.getTableConfig().getAutoPartitionStrategy();
        if (strategy.numToRetain() < 0) {
            return false;
        }

        ZonedDateTime currentDateTime =
                ZonedDateTime.ofInstant(now, strategy.timeZone().toZoneId());
        String earliestRetainedPartition =
                generateAutoPartitionTime(
                        currentDateTime, -strategy.numToRetain(), strategy.timeUnit(), strategy);
        return partitionName.compareTo(earliestRetainedPartition) < 0;
    }

    /** Resolves the physical write target for the original partition. */
    private PhysicalTablePath resolveHistoricalWriteTarget(
            PhysicalTablePath originalPath, TableInfo tableInfo) {
        // Keep refreshing while the target is still the original partition so its retirement can
        // be detected before more records are appended to the stale route. Ideally, the Client
        // should learn the server-authoritative partition status without synchronously refreshing
        // metadata on the per-record path; see https://github.com/apache/fluss/issues/4161.
        if (accumulator.hasHistoricalWriteTarget(originalPath)) {
            return PhysicalTablePath.of(originalPath.getTablePath(), HISTORICAL_PARTITION_VALUE);
        }

        PhysicalTablePath targetPath = originalPath;
        // The time check only limits metadata traffic. Invalidate a potentially stale cached route
        // and authoritatively choose the target before the record enters the queue.
        metadataUpdater.invalidPhysicalTableBucketAndPartitionMeta(
                Collections.singleton(originalPath));
        try {
            if (!metadataUpdater.checkAndUpdatePartitionMetadata(originalPath)) {
                throw new FlussRuntimeException(
                        "Failed to resolve write target for " + originalPath + '.');
            }
        } catch (PartitionNotExistException ignored) {
            targetPath =
                    PhysicalTablePath.of(originalPath.getTablePath(), HISTORICAL_PARTITION_VALUE);
            // TODO: Activate this target only after the lake-aware partition retirement protocol
            // guarantees that all accepted original writes are readable from the lake; see
            // https://github.com/apache/fluss/pull/3820.
            if (!metadataUpdater.checkAndUpdatePartitionMetadata(targetPath)) {
                throw new PartitionNotExistException(
                        "Historical partition " + targetPath + " does not exist.");
            }
        }

        long partitionId = metadataUpdater.getCluster().getPartitionIdOrElseThrow(targetPath);
        accumulator.routeWritesTo(tableInfo, originalPath, targetPath, partitionId);
        return targetPath;
    }

    // Verify that writer instance has not been closed. This method throws IllegalStateException if
    // writer has already been closed.
    private void throwIfWriterClosed() {
        if (sender == null || !sender.isRunning()) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot perform write operation after writer has been closed. Sender running: %b, Thread pool shutdown: %b",
                            sender != null && sender.isRunning(),
                            ioThreadPool == null || ioThreadPool.isShutdown()));
        }
    }

    private IdempotenceManager buildIdempotenceManager() {
        boolean idempotenceEnabled =
                conf.getBoolean(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE);
        int maxInflightRequestPerBucket =
                conf.getInt(ConfigOptions.CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET);
        if (idempotenceEnabled
                && maxInflightRequestPerBucket
                        > MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid configuration for idempotent writer. The value of %s (%d) should be less than or equal to %d when idempotence is enabled to ensure message ordering",
                            ConfigOptions.CLIENT_WRITER_MAX_INFLIGHT_REQUESTS_PER_BUCKET.key(),
                            maxInflightRequestPerBucket,
                            MAX_IN_FLIGHT_REQUESTS_PER_BUCKET_FOR_IDEMPOTENCE));
        }

        TabletServerGateway tabletServerGateway = metadataUpdater.newRandomTabletServerClient();
        return idempotenceEnabled
                ? new IdempotenceManager(
                        true, maxInflightRequestPerBucket, tabletServerGateway, metadataUpdater)
                : new IdempotenceManager(
                        false, maxInflightRequestPerBucket, tabletServerGateway, metadataUpdater);
    }

    private short configureAcks(boolean idempotenceEnabled) {
        String acks = conf.get(ConfigOptions.CLIENT_WRITER_ACKS);
        short ack;
        if (acks.equals("all")) {
            ack = Short.parseShort("-1");
        } else {
            ack = Short.parseShort(acks);
        }

        if (idempotenceEnabled && ack != -1) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid acks configuration for idempotent writer. Must set %s to 'all' (current value: '%s') in order to use the idempotent writer. Otherwise we cannot guarantee idempotence",
                            ConfigOptions.CLIENT_WRITER_ACKS.key(), acks));
        }

        return ack;
    }

    private int configureRetries(boolean idempotenceEnabled) {
        int retries = conf.getInt(ConfigOptions.CLIENT_WRITER_RETRIES);
        if (idempotenceEnabled && retries == 0) {
            throw new IllegalConfigurationException(
                    String.format(
                            "Invalid retries configuration for idempotent writer. Must set %s to non-zero (current value: %d) when using the idempotent writer. Otherwise we cannot guarantee idempotence",
                            ConfigOptions.CLIENT_WRITER_RETRIES.key(), retries));
        }
        return retries;
    }

    private Sender newSender(short acks, int retries) {
        return new Sender(
                accumulator,
                (int) conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT).toMillis(),
                maxRequestSize,
                acks,
                retries,
                metadataUpdater,
                idempotenceManager,
                writerMetricGroup);
    }

    public void close(Duration timeout) {
        long timeoutMs = timeout.toMillis();
        LOG.info("Closing writer with timeout {} ms.", timeoutMs);

        writerMetricGroup.close();

        if (WriteBatch.isInCallback()) {
            // Pending writes may need this callback's thread to complete, e.g. it also handles
            // their responses or is the sender thread itself, so waiting could block forever.
            LOG.warn(
                    "Force closing the writer without waiting since it is closed from a write callback.");
            if (sender != null) {
                sender.forceClose();
            }
            if (ioThreadPool != null) {
                ioThreadPool.shutdown();
            }
            return;
        }

        if (sender != null) {
            sender.initiateClose();
        }

        if (ioThreadPool != null) {
            ioThreadPool.shutdown();

            if (timeoutMs > 0) {
                try {
                    if (!ioThreadPool.awaitTermination(timeoutMs, TimeUnit.MILLISECONDS)) {
                        LOG.warn("Writer graceful close timed out after {} ms.", timeoutMs);
                    }
                } catch (InterruptedException e) {
                    LOG.error("Interrupted while waiting for writer sender thread.", e);
                    Thread.currentThread().interrupt();
                }
            }
        }

        if (sender != null && ioThreadPool != null && !ioThreadPool.isTerminated()) {
            LOG.info(
                    "Proceeding to force close the writer since pending requests could not be completed "
                            + "within timeout {} ms.",
                    timeoutMs);
            sender.forceClose();
            ioThreadPool.shutdownNow();
            try {
                if (!ioThreadPool.awaitTermination(
                        FORCE_CLOSE_TERMINATION_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    LOG.error("Failed to shutdown writer.");
                }
            } catch (InterruptedException e) {
                LOG.error("Interrupted while force closing writer sender thread.", e);
                Thread.currentThread().interrupt();
            }
        }

        LOG.info("Writer closed.");
    }

    private ExecutorService createThreadPool() {
        return Executors.newFixedThreadPool(1, new ExecutorThreadFactory(SENDER_THREAD_PREFIX));
    }
}
