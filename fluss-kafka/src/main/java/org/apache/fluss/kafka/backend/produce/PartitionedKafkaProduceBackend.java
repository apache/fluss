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
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.TopicResult;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder.EncodedTarget;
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
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.tablet.InternalLogWriteClient;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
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
import java.util.function.Supplier;

import static org.apache.fluss.kafka.error.KafkaErrorMapper.failedPartition;
import static org.apache.fluss.security.acl.OperationType.WRITE;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Owns asynchronous preparation and fanout for partitioned Kafka inputs. */
final class PartitionedKafkaProduceBackend implements KafkaProduceBackend {

    private static final int MAX_RETRIES = 3;
    private static final long INITIAL_BACKOFF_MS = 50;

    private final Routing routing;
    private final Supplier<InternalLogWriteClient> forwarding;
    private final KafkaPartitionedLogEncoder encoder;
    private final ThreadPoolExecutor[] workers;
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
    // The head alone may dispatch or retry. Other logical partitions on its stripe remain runnable.
    @GuardedBy("lock")
    private final Map<TableBucket, Deque<WriteTask>> queues = new HashMap<>();

    private long reservedBytes;
    private boolean closed;

    PartitionedKafkaProduceBackend(
            TabletService service, KafkaTopicMapper topicMapper, Configuration conf) {
        this(
                conf,
                new KafkaPartitionedLogEncoder(
                        service.getReplicaManager().getArrowBufferAllocator(),
                        service.getReplicaManager().getMemorySegmentPool()),
                new TabletRouting(service, topicMapper),
                service::getInternalLogWriteClient);
    }

    PartitionedKafkaProduceBackend(
            Configuration conf,
            KafkaPartitionedLogEncoder encoder,
            Routing routing,
            Supplier<InternalLogWriteClient> forwarding) {
        this.routing = routing;
        this.forwarding = forwarding;
        this.encoder = encoder;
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
        workers = new ThreadPoolExecutor[threads];
        for (int i = 0; i < threads; i++) {
            workers[i] =
                    new ThreadPoolExecutor(
                            1,
                            1,
                            0L,
                            TimeUnit.MILLISECONDS,
                            new ArrayBlockingQueue<>(maxPendingInputs),
                            new ExecutorThreadFactory("kafka-partitioned-prepare-" + i));
        }
        deadlines =
                new ScheduledThreadPoolExecutor(
                        1, new ExecutorThreadFactory("kafka-partitioned-deadline"));
        deadlines.setRemoveOnCancelPolicy(true);
    }

    @Override
    public CompletableFuture<KafkaProduceResult> write(KafkaProduceCommand command) {
        long deadlineNanos = command.deadlineNanos();
        Session session = command.session();
        List<CompletableFuture<TopicResult>> topics = new ArrayList<>();
        for (TopicWrite topic : command.topics()) {
            String name = topic.topicName();
            List<CompletableFuture<PartitionResult>> partitions = new ArrayList<>();
            MetadataView.Table table;
            try {
                table = topic.partitionedTable();
                if (table == null) {
                    table = routing.resolvePartitionedTable(name, session.getListenerName());
                }
                if (!table.isKafkaEnabled()) {
                    throw new TableNotExistException(
                            "Table " + table.getTablePath() + " is not enabled for Kafka.");
                }
                routing.authorizeWrite(table.getTablePath(), session);
            } catch (Exception failure) {
                List<PartitionResult> errors = new ArrayList<>();
                for (PartitionWrite partition : topic.partitions()) {
                    errors.add(failedPartition(partition.partitionId(), failure));
                }
                topics.add(CompletableFuture.completedFuture(new TopicResult(name, errors)));
                continue;
            }
            for (PartitionWrite partition : topic.partitions()) {
                int id = partition.partitionId();
                if (id < 0 || id >= table.getPartitionedBucketCount()) {
                    partitions.add(
                            CompletableFuture.completedFuture(
                                    new PartitionResult(
                                            id,
                                            Errors.UNKNOWN_TOPIC_OR_PARTITION,
                                            -1L,
                                            "Unknown Kafka ingress partition.")));
                } else {
                    partitions.add(
                            writePartition(
                                    table.getTablePath(),
                                    table.getTableId(),
                                    partition,
                                    command.acks(),
                                    deadlineNanos));
                }
            }
            topics.add(
                    FutureUtils.combineAll(partitions)
                            .thenApply(results -> new TopicResult(name, new ArrayList<>(results))));
        }
        return FutureUtils.combineAll(topics)
                .thenApply(results -> new KafkaProduceResult(new ArrayList<>(results)));
    }

    private CompletableFuture<PartitionResult> writePartition(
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
                queues.computeIfAbsent(task.logicalPartition, ignored -> new ArrayDeque<>())
                        .addLast(task);
                admitted.add(task);
                reservedBytes += reservation;
            }
            // Copy while the caller still owns the Kafka network frame.
            task.records = copyRecords(input.records());
            task.enqueueWhenReady();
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

    /** Stops preparation and retries. Raw RPCs retain their read references until completion. */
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
            task.abort(new RejectedExecutionException("Closing."));
        }
        deadlines.shutdownNow();
        for (ThreadPoolExecutor worker : workers) {
            for (Runnable queued : worker.shutdownNow()) {
                ((WriteTask) queued).releasePreparation();
            }
        }
        for (ThreadPoolExecutor worker : workers) {
            if (!worker.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Kafka preparation worker did not stop.");
            }
        }
        encoder.close();
        // The TabletServer stops forwarding, closes its shared RPC client, then drains native
        // payload readers before closing Arrow/memory pools. This handler does not own the client.
    }

    /** Resolves and authorizes write destinations on the ingress and preparation threads. */
    interface Routing {
        /** Resolves a topic from the local cache when the caller has not already routed it. */
        MetadataView.Table resolvePartitionedTable(String topicName, String listenerName);

        /** Checks the Kafka request principal's write access before admitting a topic. */
        void authorizeWrite(TablePath path, Session session);

        /** Loads the table descriptor used to validate and encode this batch. */
        TableInfo resolveTable(TablePath path);

        /** Returns the latest available physical partition metadata for the requested names. */
        Map<String, PartitionMetadata> resolvePartitions(
                TablePath path, Collection<String> names, boolean forceRefresh);

        /** Resolves the leader's internal RPC endpoint. */
        ServerNode resolveNode(int leaderId);

        /** Checks that the table still has the expected identity and Kafka is enabled. */
        void verifyTable(TablePath path, long tableId);
    }

    private static final class TabletRouting implements Routing {
        private final TabletService service;

        private final KafkaTopicMapper topicMapper;

        private TabletRouting(TabletService service, KafkaTopicMapper topicMapper) {
            this.service = service;
            this.topicMapper = topicMapper;
        }

        @Override
        public MetadataView.Table resolvePartitionedTable(String topicName, String listenerName) {
            TablePath path = topicMapper.toTablePath(topicName);
            return service.getMetadataCache()
                    .getMetadataView(listenerName, ignored -> true)
                    .getTable(path)
                    .filter(MetadataView.Table::isPartitioned)
                    .orElseThrow(
                            () ->
                                    new TableNotExistException(
                                            "Unknown Kafka partitioned table: " + path));
        }

        @Override
        public void authorizeWrite(TablePath path, Session session) {
            service.setCurrentSession(session);
            service.authorizeTable(WRITE, path);
        }

        @Override
        public ServerNode resolveNode(int leaderId) {
            return service.getMetadataCache()
                    .getTabletServer(leaderId, service.getInternalListenerName())
                    .orElseThrow(
                            () -> new LeaderNotAvailableException("No internal leader endpoint."));
        }

        @Override
        public void verifyTable(TablePath path, long tableId) {
            MetadataView.Table table =
                    service.getMetadataCache()
                            .getMetadataView(service.getInternalListenerName(), ignored -> true)
                            .getTable(path)
                            .orElseThrow(
                                    () -> new TableNotExistException("Kafka mapping disappeared."));
            if (table.getTableId() != tableId || !table.isKafkaEnabled()) {
                throw new TableNotExistException("Kafka mapping is no longer enabled.");
            }
        }

        @Override
        public Map<String, PartitionMetadata> resolvePartitions(
                TablePath path, Collection<String> names, boolean forceRefresh) {
            List<PhysicalTablePath> paths = new ArrayList<>();
            for (String name : names) {
                paths.add(PhysicalTablePath.of(path, name));
            }
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            try {
                for (PartitionMetadata metadata :
                        service.getPartitionsForWrite(paths, forceRefresh)) {
                    resolved.put(metadata.getPartitionName(), metadata);
                }
            } catch (PartitionNotExistException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                throw new NetworkException("Could not resolve partition metadata.", failure);
            }
            return resolved;
        }

        @Override
        public TableInfo resolveTable(TablePath path) {
            try {
                return service.getTableInfoForWrite(path);
            } catch (TableNotExistException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new NetworkException("Could not resolve table metadata.", failure);
            }
        }
    }

    private final class WriteTask implements Runnable {
        private final ThreadPoolExecutor worker;
        private final TableBucket logicalPartition;

        @GuardedBy("lock")
        private boolean ready;

        @GuardedBy("lock")
        private boolean submitted;
        // One reference per unsettled bucket survives across attempts. Workers and native RPCs
        // take independent references while reading, even if the logical result has timed out.
        @GuardedBy("this")
        private final Map<TableBucket, Payload> pending = new LinkedHashMap<>();

        @GuardedBy("this")
        private int responsesRemaining;

        @GuardedBy("this")
        private ScheduledFuture<?> retry;

        private int retries;
        private PartitionResult lastRoutingError;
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
            this.worker =
                    workers[
                            Math.floorMod(
                                    Long.hashCode(tableId) * 31 + partitionId, workers.length)];
            this.logicalPartition = new TableBucket(tableId, partitionId);
            this.path = path;
            this.tableId = tableId;
            this.partitionId = partitionId;
            this.acks = acks;
            this.deadlineNanos = deadlineNanos;
            this.reservation = reservation;
            result.whenComplete(
                    (ignored, failure) -> {
                        releasePending();
                        advanceQueue();
                    });
        }

        private void enqueueWhenReady() throws TimeoutException {
            synchronized (lock) {
                ensureActive();
                if (closed) {
                    throw new RejectedExecutionException("Kafka forwarding is closing.");
                }
                timer =
                        deadlines.schedule(
                                this::expire,
                                Math.max(0L, deadlineNanos - System.nanoTime()),
                                TimeUnit.NANOSECONDS);
                ready = true;
                if (queues.get(logicalPartition).getFirst() == this) {
                    submit();
                }
            }
        }

        @GuardedBy("lock")
        private void submit() {
            worker.execute(this);
            submitted = true;
        }

        private void advanceQueue() {
            synchronized (lock) {
                Deque<WriteTask> queue = queues.get(logicalPartition);
                boolean first = queue.getFirst() == this;
                queue.remove(this);
                if (ready && !submitted) {
                    releasePreparation();
                }
                if (queue.isEmpty()) {
                    queues.remove(logicalPartition);
                } else if (first && !closed && queue.getFirst().ready) {
                    queue.getFirst().submit();
                }
            }
        }

        @Override
        public void run() {
            List<Payload> batch = new ArrayList<>();
            try {
                synchronized (executionLock) {
                    executingThread = Thread.currentThread();
                }
                ensureActive();
                boolean retrying = preparationReleased.get();
                if (retrying) {
                    synchronized (this) {
                        for (Payload payload : pending.values()) {
                            batch.add(payload.retain());
                        }
                    }
                } else {
                    prepare(batch);
                }
                ensureActive();
                Map<ServerNode, List<Payload>> groups;
                try {
                    groups = groupByLeader(batch, retrying);
                } catch (LeaderNotAvailableException missingLeader) {
                    retryOrFinish(failedPartition(partitionId, missingLeader));
                    return;
                }
                routing.verifyTable(path, tableId);
                dispatch(groups);
            } catch (Exception failure) {
                result.complete(failedPartition(partitionId, failure));
            } finally {
                batch.forEach(Payload::release);
                synchronized (executionLock) {
                    // Never interrupt this worker after it has started the next task.
                    Thread.interrupted();
                    executingThread = null;
                }
                releasePreparation();
            }
        }

        private void prepare(List<Payload> batch) throws Exception {
            TableInfo table = routing.resolveTable(path);
            ensureActive();
            if (table.getTableId() != tableId
                    || !KafkaTableSchema.isEnabled(table.toTableDescriptor())) {
                throw new TableNotExistException("Kafka table identity or enablement changed.");
            }
            if (partitionId < 0 || partitionId >= table.getNumBuckets()) {
                throw new UnknownTableOrBucketException(
                        "Kafka partition is outside the table bucket range.");
            }
            List<EncodedTarget> encoded =
                    encoder.encode(
                            partitionId,
                            records,
                            table,
                            names -> {
                                Map<String, PartitionMetadata> partitions =
                                        routing.resolvePartitions(path, names, false);
                                try {
                                    ensureActive();
                                } catch (TimeoutException expired) {
                                    throw new CompletionException(expired);
                                }
                                return partitions;
                            },
                            maxTargets,
                            maxOutputBytes,
                            maxDecodedBytes);
            for (EncodedTarget target : encoded) {
                batch.add(new Payload(target));
            }
            synchronized (this) {
                ensureActive();
                for (Payload payload : batch) {
                    pending.put(payload.target.tableBucket(), payload.retain());
                }
            }
        }

        private Map<ServerNode, List<Payload>> groupByLeader(List<Payload> batch, boolean refresh) {
            Map<String, PartitionMetadata> partitions = Collections.emptyMap();
            if (refresh) {
                List<String> names = new ArrayList<>(batch.size());
                for (Payload payload : batch) {
                    names.add(payload.target.partitionName());
                }
                partitions = routing.resolvePartitions(path, names, true);
            }
            Map<ServerNode, List<Payload>> groups = new LinkedHashMap<>();
            for (Payload payload : batch) {
                EncodedTarget target = payload.target;
                OptionalInt leader =
                        refresh
                                ? target.refreshedLeader(partitions.get(target.partitionName()))
                                : target.leaderId();
                if (!leader.isPresent()) {
                    throw new LeaderNotAvailableException("Partition bucket has no leader.");
                }
                ServerNode node = routing.resolveNode(leader.getAsInt());
                groups.computeIfAbsent(node, ignored -> new ArrayList<>()).add(payload);
            }
            return groups;
        }

        private void dispatch(Map<ServerNode, List<Payload>> groups) throws TimeoutException {
            InternalLogWriteClient client = forwarding.get();
            long frameLimit = Math.min(maxRequestBytes, client.maxBytesPerEndpoint());
            Map<ServerNode, ProduceLogRequest> requests = new LinkedHashMap<>();
            // Validate every frame before submitting any part of this attempt.
            for (Map.Entry<ServerNode, List<Payload>> group : groups.entrySet()) {
                ProduceLogRequest request =
                        new ProduceLogRequest()
                                .setTableId(tableId)
                                .setAcks(acks)
                                .setTimeoutMs(remainingMillis());
                for (Payload payload : group.getValue()) {
                    EncodedTarget target = payload.target;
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
                }
                if (InternalLogWriteClient.estimatedFrameBytes(request) > frameLimit) {
                    throw new RecordTooLargeException(
                            "Native forwarding frame exceeds " + frameLimit + " bytes.");
                }
                requests.put(group.getKey(), request);
            }
            synchronized (this) {
                responsesRemaining = groups.size();
            }
            for (Map.Entry<ServerNode, List<Payload>> group : groups.entrySet()) {
                send(client, group.getKey(), requests.get(group.getKey()), group.getValue());
            }
        }

        private void send(
                InternalLogWriteClient client,
                ServerNode node,
                ProduceLogRequest request,
                List<Payload> targets)
                throws TimeoutException {
            ensureActive();
            Set<TableBucket> expected = new HashSet<>();
            for (Payload payload : targets) {
                expected.add(payload.target.tableBucket());
                payload.retain();
            }
            AtomicBoolean released = new AtomicBoolean();
            Runnable releasePayload =
                    () -> {
                        if (released.compareAndSet(false, true)) {
                            targets.forEach(Payload::release);
                        }
                    };
            CompletableFuture<ProduceLogResponse> response;
            try {
                response = client.produceLog(node, request, deadlineNanos, releasePayload);
            } catch (RuntimeException failure) {
                releasePayload.run();
                throw failure;
            }
            response.whenComplete(
                    (value, failure) -> {
                        if (failure != null) {
                            result.complete(failedPartition(partitionId, failure));
                            return;
                        }
                        try {
                            onResponse(validateResponse(tableId, expected, value));
                        } catch (RuntimeException invalid) {
                            result.complete(failedPartition(partitionId, invalid));
                        }
                    });
        }

        private synchronized void onResponse(Map<TableBucket, PbProduceLogRespForBucket> outcomes) {
            if (result.isDone()) {
                return;
            }
            List<PartitionResult> terminal = new ArrayList<>();
            for (Map.Entry<TableBucket, PbProduceLogRespForBucket> entry : outcomes.entrySet()) {
                PbProduceLogRespForBucket bucket = entry.getValue();
                PartitionResult outcome = partitionResult(partitionId, bucket);
                if (outcome.error() == Errors.NONE) {
                    pending.remove(entry.getKey()).release();
                } else if ((outcome.error() == Errors.NOT_LEADER_OR_FOLLOWER
                                || outcome.error() == Errors.LEADER_NOT_AVAILABLE)
                        && definitelyUnwritten(bucket)) {
                    lastRoutingError = outcome;
                } else {
                    terminal.add(outcome);
                }
            }
            if (!terminal.isEmpty()) {
                result.complete(aggregate(partitionId, terminal));
            } else if (--responsesRemaining == 0) {
                if (pending.isEmpty()) {
                    result.complete(new PartitionResult(partitionId, Errors.NONE, -1L, null));
                } else {
                    retryOrFinish(lastRoutingError);
                }
            }
        }

        private boolean definitelyUnwritten(PbProduceLogRespForBucket bucket) {
            // A leader can step down after append while waiting for acks=all. Older servers
            // omit the offset on every error; only synchronous acknowledgments exclude that case.
            return bucket.hasBaseOffset() ? bucket.getBaseOffset() == -1 : acks != -1;
        }

        private synchronized void retryOrFinish(PartitionResult routingError) {
            if (result.isDone()) {
                return;
            }
            if (retries == MAX_RETRIES) {
                result.complete(routingError);
                return;
            }
            long delayMs = INITIAL_BACKOFF_MS << retries++;
            if (deadlineNanos - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(delayMs)) {
                result.complete(
                        failedPartition(
                                partitionId,
                                new TimeoutException(
                                        "Insufficient time for Kafka routing retry.")));
                return;
            }
            retry =
                    deadlines.schedule(
                            () -> {
                                try {
                                    ensureActive();
                                    worker.execute(this);
                                } catch (Exception failure) {
                                    result.complete(failedPartition(partitionId, failure));
                                }
                            },
                            delayMs,
                            TimeUnit.MILLISECONDS);
        }

        private synchronized void releasePending() {
            if (retry != null) {
                retry.cancel(false);
            }
            pending.values().forEach(Payload::release);
            pending.clear();
        }

        private final class Payload {
            private final EncodedTarget target;
            private final AtomicInteger references = new AtomicInteger(1);

            private Payload(EncodedTarget target) {
                this.target = target;
                readers.incrementAndGet();
            }

            private Payload retain() {
                references.incrementAndGet();
                return this;
            }

            private void release() {
                if (references.decrementAndGet() == 0) {
                    try {
                        target.close();
                    } finally {
                        releaseReader();
                    }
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
            abort(new TimeoutException("Kafka Produce deadline expired."));
        }

        private void abort(Exception failure) {
            result.complete(failedPartition(partitionId, failure));
            if (worker.remove(this)) {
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

    static Map<TableBucket, PbProduceLogRespForBucket> validateResponse(
            long tableId, Set<TableBucket> expected, ProduceLogResponse response) {
        Map<TableBucket, PbProduceLogRespForBucket> values = new LinkedHashMap<>();
        for (PbProduceLogRespForBucket bucket : response.getBucketsRespsList()) {
            TableBucket identity =
                    new TableBucket(
                            tableId,
                            bucket.hasPartitionId() ? bucket.getPartitionId() : null,
                            bucket.getBucketId());
            if (!expected.contains(identity) || values.put(identity, bucket) != null) {
                throw new IllegalStateException("Unexpected or duplicate ProduceLog bucket.");
            }
        }
        if (values.size() != expected.size()) {
            throw new IllegalStateException("ProduceLog response omitted a bucket.");
        }
        return values;
    }

    static PartitionResult partitionResult(int partitionId, PbProduceLogRespForBucket bucket) {
        Errors error =
                bucket.hasErrorCode()
                        ? KafkaErrorMapper.toKafkaError(
                                org.apache.fluss.rpc.protocol.Errors.forCode(bucket.getErrorCode()))
                        : Errors.NONE;
        return new PartitionResult(
                partitionId,
                error,
                -1L,
                bucket.hasErrorMessage() ? bucket.getErrorMessage() : null);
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
