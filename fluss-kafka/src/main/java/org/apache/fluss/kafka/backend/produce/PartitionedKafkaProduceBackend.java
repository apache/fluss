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

package org.apache.fluss.kafka.backend.produce;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder.EncodedTarget;
import org.apache.fluss.kafka.transcode.KafkaRecordEncodingException;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.tablet.InternalLogWriteClient;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.kafka.backend.produce.GatewayKafkaProduceBackend.failedPartition;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Owns asynchronous preparation and fanout for partitioned Kafka inputs. */
final class PartitionedKafkaProduceBackend implements AutoCloseable {

    private final TabletService service;
    private final KafkaPartitionedLogEncoder encoder;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor deadlines;
    private final int maxPendingInputs;
    private final long maxPendingBytes;
    private final long maxInputBytes;
    private final long maxOutputBytes;
    private final long maxDecodedBytes;
    private final long maxRequestBytes;
    private final int maxTargets;
    private final Object lock = new Object();
    // A task remains admitted until all raw RPC readers have released its output.
    private final Set<WriteTask> admitted = new HashSet<>();
    private long reservedBytes;
    private boolean closed;

    PartitionedKafkaProduceBackend(TabletService service, Configuration conf) {
        this.service = service;
        int threads = conf.get(PartitionedWriteOptions.PREPARATION_THREADS);
        maxPendingInputs = conf.get(PartitionedWriteOptions.MAX_PENDING_INPUTS);
        maxPendingBytes = conf.get(PartitionedWriteOptions.MAX_PENDING_BYTES).getBytes();
        maxInputBytes = conf.get(PartitionedWriteOptions.MAX_INPUT_BYTES).getBytes();
        maxOutputBytes = conf.get(PartitionedWriteOptions.MAX_OUTPUT_BYTES).getBytes();
        maxDecodedBytes = conf.get(PartitionedWriteOptions.MAX_DECODED_BYTES).getBytes();
        maxRequestBytes = conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes();
        maxTargets = conf.get(PartitionedWriteOptions.MAX_TARGETS);
        checkArgument(
                threads > 0
                        && maxPendingInputs > 0
                        && maxInputBytes > 0
                        && maxOutputBytes > 0
                        && maxDecodedBytes > 0
                        && maxDecodedBytes < maxPendingBytes
                        && maxOutputBytes < maxPendingBytes - maxDecodedBytes
                        && maxTargets > 0,
                "Kafka partitioned write limits must be positive and fit the pending budget.");
        encoder =
                new KafkaPartitionedLogEncoder(
                        service.getReplicaManager().getArrowBufferAllocator(),
                        service.getReplicaManager().getMemorySegmentPool());
        workers =
                new ThreadPoolExecutor(
                        threads,
                        threads,
                        0L,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(maxPendingInputs),
                        new ExecutorThreadFactory("kafka-partitioned-prepare"));
        deadlines =
                new ScheduledThreadPoolExecutor(
                        1, new ExecutorThreadFactory("kafka-partitioned-deadline"));
        deadlines.setRemoveOnCancelPolicy(true);
    }

    CompletableFuture<PartitionResult> write(
            TablePath path, long tableId, PartitionWrite input, short acks, long deadlineNanos) {
        WriteTask task = null;
        try {
            long inputBytes = estimatedInputBytes(input.records());
            if (inputBytes > maxInputBytes) {
                throw new RecordTooLargeException(
                        "Kafka partitioned input exceeds its byte limit.");
            }
            long reservation =
                    Math.addExact(inputBytes, Math.addExact(maxOutputBytes, maxDecodedBytes));
            synchronized (lock) {
                if (closed
                        || admitted.size() >= maxPendingInputs
                        || reservation > maxPendingBytes - reservedBytes) {
                    throw new RejectedExecutionException(
                            "Kafka partitioned preparation budget is exhausted or closing.");
                }
                task =
                        new WriteTask(
                                path,
                                tableId,
                                input.partitionId(),
                                acks,
                                deadlineNanos,
                                reservation);
                admitted.add(task);
                reservedBytes += reservation;
            }
            // Copy while the caller still owns the Kafka network frame.
            task.records = copyRecords(input.records());
            task.timer =
                    deadlines.schedule(
                            task::expire,
                            Math.max(0L, deadlineNanos - System.nanoTime()),
                            TimeUnit.NANOSECONDS);
            workers.execute(task);
            return task.result;
        } catch (Exception failure) {
            if (task != null) {
                task.result.complete(failedPartition(input.partitionId(), failure));
                task.releasePreparation();
                return task.result;
            }
            return CompletableFuture.completedFuture(failedPartition(input.partitionId(), failure));
        }
    }

    @Override
    public void close() throws Exception {
        List<WriteTask> pending;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            pending = new ArrayList<>(admitted);
        }
        for (WriteTask task : pending) {
            task.result.complete(
                    failedPartition(task.partitionId, new RejectedExecutionException("Closing.")));
        }
        for (Runnable queued : workers.shutdownNow()) {
            ((WriteTask) queued).releasePreparation();
        }
        if (!workers.awaitTermination(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Kafka preparation workers did not stop.");
        }
        deadlines.shutdownNow();
        encoder.close();
        // The TabletServer stops forwarding, closes its shared RPC client, then drains native
        // payload readers before closing Arrow/memory pools. This handler does not own the client.
    }

    private Map<String, PartitionMetadata> resolvePartitions(
            TablePath path, Collection<String> names) {
        List<PhysicalTablePath> paths = new ArrayList<>();
        for (String name : names) {
            paths.add(PhysicalTablePath.of(path, name));
        }
        Map<String, PartitionMetadata> resolved = new HashMap<>();
        try {
            for (PartitionMetadata metadata : service.getPartitionsForWrite(paths)) {
                resolved.put(metadata.getPartitionName(), metadata);
            }
        } catch (PartitionNotExistException failure) {
            throw new KafkaRecordEncodingException(failure.getMessage(), failure);
        } catch (RuntimeException failure) {
            throw new NetworkException("Could not resolve partition metadata.", failure);
        }
        return resolved;
    }

    private TableInfo resolveTable(TablePath path) {
        try {
            return service.getTableInfoForWrite(path);
        } catch (TableNotExistException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new NetworkException("Could not resolve table metadata.", failure);
        }
    }

    private final class WriteTask implements Runnable {
        private final TablePath path;
        private final long tableId;
        private final int partitionId;
        private final short acks;
        private final long deadlineNanos;
        private final long reservation;
        private final CompletableFuture<PartitionResult> result = new CompletableFuture<>();
        private final AtomicInteger readers = new AtomicInteger(1);
        private final AtomicBoolean preparationReleased = new AtomicBoolean();
        private final Object executionLock = new Object();

        @GuardedBy("executionLock")
        @Nullable
        private Thread executingThread;

        private List<Record> records = Collections.emptyList();
        private volatile ScheduledFuture<?> timer;

        private WriteTask(
                TablePath path,
                long tableId,
                int partitionId,
                short acks,
                long deadlineNanos,
                long reservation) {
            this.path = path;
            this.tableId = tableId;
            this.partitionId = partitionId;
            this.acks = acks;
            this.deadlineNanos = deadlineNanos;
            this.reservation = reservation;
        }

        @Override
        public void run() {
            List<EncodedTarget> unsubmitted = new ArrayList<>();
            try {
                synchronized (executionLock) {
                    executingThread = Thread.currentThread();
                }
                ensureActive();
                TableInfo table = resolveTable(path);
                ensureActive();
                if (table.getTableId() != tableId
                        || !KafkaTableSchema.isEnabled(table.toTableDescriptor())) {
                    throw new TableNotExistException("Kafka table identity or enablement changed.");
                }
                KafkaTableSchema schema = KafkaTableSchema.resolve(table.toTableDescriptor());
                checkArgument(
                        schema.isPartitionedIngest(), "Table is not in partitioned ingest mode.");
                checkArgument(
                        partitionId >= 0 && partitionId < schema.ingressPartitions(),
                        "Kafka partition ID is outside the configured ingress range.");
                unsubmitted.addAll(
                        encoder.encode(
                                partitionId,
                                records,
                                table,
                                names -> {
                                    Map<String, PartitionMetadata> resolved =
                                            resolvePartitions(path, names);
                                    try {
                                        ensureActive();
                                    } catch (TimeoutException expired) {
                                        throw new CompletionException(expired);
                                    }
                                    return resolved;
                                },
                                maxTargets,
                                maxOutputBytes,
                                maxDecodedBytes));
                ensureActive();
                // Resolve every endpoint before dispatch, so a missing route cannot append a
                // prefix.
                Map<ServerNode, List<EncodedTarget>> groups = new LinkedHashMap<>();
                for (EncodedTarget target : unsubmitted) {
                    if (!target.leaderId().isPresent()) {
                        throw new LeaderNotAvailableException("Partition bucket has no leader.");
                    }
                    ServerNode node =
                            service.getMetadataCache()
                                    .getTabletServer(
                                            target.leaderId().getAsInt(),
                                            service.getInternalListenerName())
                                    .orElseThrow(
                                            () ->
                                                    new LeaderNotAvailableException(
                                                            "No internal leader endpoint."));
                    groups.computeIfAbsent(node, ignored -> new ArrayList<>()).add(target);
                }
                // Recheck enablement/identity after slow preparation; never send to a recreated
                // table.
                org.apache.fluss.server.metadata.MetadataView.Table visible =
                        service.getMetadataCache()
                                .getMetadataView(service.getInternalListenerName(), ignored -> true)
                                .getTable(path)
                                .orElseThrow(
                                        () ->
                                                new TableNotExistException(
                                                        "Kafka mapping disappeared."));
                if (visible.getTableId() != tableId || !visible.isKafkaEnabled()) {
                    throw new TableNotExistException("Kafka mapping is no longer enabled.");
                }
                InternalLogWriteClient forwarding = service.getInternalLogWriteClient();
                Map<ServerNode, ProduceLogRequest> requests = new LinkedHashMap<>();
                Map<ServerNode, Set<TableBucket>> expectedByNode = new HashMap<>();
                for (Map.Entry<ServerNode, List<EncodedTarget>> group : groups.entrySet()) {
                    ensureActive();
                    ProduceLogRequest request =
                            new ProduceLogRequest()
                                    .setTableId(tableId)
                                    .setAcks(acks)
                                    .setTimeoutMs(remainingMillis());
                    List<EncodedTarget> targets = group.getValue();
                    Set<TableBucket> expected = new HashSet<>();
                    for (EncodedTarget target : targets) {
                        MemoryLogRecords encoded = target.encodedRecords().records();
                        request.addBucketsReq()
                                .setPartitionId(target.tableBucket().getPartitionId())
                                .setBucketId(target.tableBucket().getBucket())
                                .setRoutingBucketCount(target.routingBucketCount())
                                .setRecordsBytesView(
                                        new MemorySegmentBytesView(
                                                encoded.getMemorySegment(),
                                                encoded.getPosition(),
                                                encoded.sizeInBytes()));
                        expected.add(target.tableBucket());
                    }
                    if ((long) request.totalSize() + 32 > maxRequestBytes) {
                        throw new RecordTooLargeException(
                                "Native forwarding frame exceeds the request limit.");
                    }
                    requests.put(group.getKey(), request);
                    expectedByNode.put(group.getKey(), expected);
                }
                List<CompletableFuture<PartitionResult>> responses = new ArrayList<>();
                for (Map.Entry<ServerNode, List<EncodedTarget>> group : groups.entrySet()) {
                    ensureActive();
                    List<EncodedTarget> targets = group.getValue();
                    ProduceLogRequest request = requests.get(group.getKey());
                    Set<TableBucket> expected = expectedByNode.get(group.getKey());
                    readers.incrementAndGet();
                    unsubmitted.removeAll(targets);
                    AtomicBoolean released = new AtomicBoolean();
                    Runnable releasePayload =
                            () -> {
                                if (released.compareAndSet(false, true)) {
                                    try {
                                        IOUtils.closeAllQuietly(targets);
                                    } finally {
                                        releaseReader();
                                    }
                                }
                            };
                    CompletableFuture<ProduceLogResponse> response;
                    try {
                        response =
                                forwarding.produceLog(
                                        group.getKey(), request, deadlineNanos, releasePayload);
                    } catch (Exception failure) {
                        releasePayload.run();
                        throw failure;
                    }
                    responses.add(
                            response.handle(
                                    (value, failure) ->
                                            failure != null
                                                    ? failedPartition(partitionId, failure)
                                                    : validateResponse(
                                                            partitionId,
                                                            tableId,
                                                            expected,
                                                            value)));
                }
                FutureUtils.combineAll(responses)
                        .whenComplete(
                                (values, failure) -> {
                                    if (failure != null) {
                                        result.complete(failedPartition(partitionId, failure));
                                    } else {
                                        result.complete(aggregate(partitionId, values));
                                    }
                                });
            } catch (Exception failure) {
                result.complete(failedPartition(partitionId, failure));
            } finally {
                try {
                    IOUtils.closeAllQuietly(unsubmitted);
                } finally {
                    synchronized (executionLock) {
                        // A deadline must never interrupt this worker after it starts another
                        // task. Clear this task's interrupt before releasing the binding.
                        Thread.interrupted();
                        executingThread = null;
                    }
                    releasePreparation();
                }
            }
        }

        private int remainingMillis() throws TimeoutException {
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining <= 0) {
                throw new TimeoutException("Kafka Produce deadline expired.");
            }
            return (int)
                    Math.min(
                            Integer.MAX_VALUE,
                            Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)));
        }

        private void ensureActive() throws TimeoutException {
            if (result.isDone()) {
                throw new TimeoutException("Kafka Produce is no longer active.");
            }
            remainingMillis();
        }

        private void expire() {
            if (!result.complete(
                    failedPartition(
                            partitionId,
                            new TimeoutException("Kafka Produce deadline expired.")))) {
                return;
            }
            if (workers.remove(this)) {
                releasePreparation();
            } else {
                synchronized (executionLock) {
                    if (executingThread != null) {
                        // Preparing multiple targets can wait for pages retained by this same
                        // input. Completion alone cannot wake that wait or release its buffers.
                        executingThread.interrupt();
                    }
                }
            }
        }

        private void releasePreparation() {
            if (preparationReleased.compareAndSet(false, true)) {
                records = Collections.emptyList();
                releaseReader();
            }
        }

        private void releaseReader() {
            if (readers.decrementAndGet() == 0) {
                ScheduledFuture<?> deadline = timer;
                if (deadline != null) {
                    deadline.cancel(false);
                }
                synchronized (lock) {
                    admitted.remove(this);
                    reservedBytes -= reservation;
                }
            }
        }
    }

    static PartitionResult validateResponse(
            int partitionId, long tableId, Set<TableBucket> expected, ProduceLogResponse response) {
        Set<TableBucket> unseen = new HashSet<>(expected);
        List<PartitionResult> values = new ArrayList<>();
        for (PbProduceLogRespForBucket bucket : response.getBucketsRespsList()) {
            TableBucket identity =
                    new TableBucket(
                            tableId,
                            bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                            bucket.getBucketId());
            if (!unseen.remove(identity)) {
                return failedPartition(
                        partitionId,
                        new IllegalStateException("Unexpected or duplicate ProduceLog bucket."));
            }
            Errors error =
                    bucket.hasErrorCode()
                            ? KafkaErrorMapper.toKafkaError(
                                    org.apache.fluss.rpc.protocol.Errors.forCode(
                                            bucket.getErrorCode()))
                            : Errors.NONE;
            values.add(
                    new PartitionResult(
                            partitionId,
                            error,
                            -1L,
                            bucket.hasErrorMessage() ? bucket.getErrorMessage() : null));
        }
        if (!unseen.isEmpty()) {
            return failedPartition(
                    partitionId,
                    new IllegalStateException("ProduceLog response omitted a bucket."));
        }
        return aggregate(partitionId, values);
    }

    static PartitionResult aggregate(int partitionId, Collection<PartitionResult> values) {
        PartitionResult selected = new PartitionResult(partitionId, Errors.NONE, -1L, null);
        for (PartitionResult value : values) {
            if (value.error() == Errors.NONE) {
                continue;
            }
            if (selected.error() == Errors.NONE
                    || (selected.error().exception() instanceof RetriableException
                            && !(value.error().exception() instanceof RetriableException))
                    || ((selected.error().exception() instanceof RetriableException)
                                    == (value.error().exception() instanceof RetriableException)
                            && value.error().code() < selected.error().code())) {
                selected = value;
            }
        }
        return selected;
    }

    static long estimatedInputBytes(List<Record> records) {
        long size = 0;
        for (Record record : records) {
            size = Math.addExact(size, 256L);
            size = Math.addExact(size, record.key() == null ? 0 : record.key().remaining());
            size = Math.addExact(size, record.value() == null ? 0 : record.value().remaining());
            for (RecordHeader header : record.headers()) {
                size = Math.addExact(size, 64L + 2L * header.name().length());
                size = Math.addExact(size, header.value() == null ? 0 : header.value().length);
            }
        }
        return size;
    }

    static List<Record> copyRecords(List<Record> records) {
        List<Record> owned = new ArrayList<>(records.size());
        for (Record record : records) {
            List<RecordHeader> headers = new ArrayList<>(record.headers().size());
            for (RecordHeader header : record.headers()) {
                headers.add(
                        new RecordHeader(
                                header.name(),
                                header.value() == null ? null : header.value().clone()));
            }
            owned.add(
                    new Record(
                            record.timestamp(),
                            record.timestampType(),
                            copyBuffer(record.key()),
                            copyBuffer(record.value()),
                            headers));
        }
        return owned;
    }

    @Nullable
    private static ByteBuffer copyBuffer(@Nullable ByteBuffer source) {
        if (source == null) {
            return null;
        }
        byte[] bytes = new byte[source.remaining()];
        source.get(bytes);
        return ByteBuffer.wrap(bytes);
    }
}
