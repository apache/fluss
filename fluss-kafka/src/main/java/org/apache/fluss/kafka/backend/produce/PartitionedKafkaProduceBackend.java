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
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.TopicResult;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedRecordConverter;
import org.apache.fluss.kafka.transcode.KafkaPartitionedRecordConverter.GroupedPartitionRows;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.kafka.error.KafkaErrorMapper.failedPartition;
import static org.apache.fluss.security.acl.OperationType.WRITE;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Prepares a Kafka partition batch on the request processor and forwards it once per leader. */
final class PartitionedKafkaProduceBackend implements KafkaProduceBackend {
    private final Routing routing;
    private final KafkaPartitionedRecordConverter converter;
    private final KafkaLogForwarder forwarder;
    private final long maxOutputBytes;
    private final long maxFrameBytes;
    private final int maxTargets;

    PartitionedKafkaProduceBackend(TabletService service, Configuration conf) {
        this(
                conf,
                new KafkaPartitionedRecordConverter(
                        service.getReplicaManager().getArrowBufferAllocator(),
                        service.getReplicaManager().getMemorySegmentPool()),
                new TabletRouting(service),
                new KafkaLogForwarder(conf, service.getRpcClient()));
    }

    PartitionedKafkaProduceBackend(
            Configuration conf,
            KafkaPartitionedRecordConverter converter,
            Routing routing,
            KafkaLogForwarder forwarder) {
        this.routing = routing;
        this.forwarder = forwarder;
        this.converter = converter;
        maxOutputBytes =
                conf.get(ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_OUTPUT_BYTES).getBytes();
        maxFrameBytes =
                Math.min(
                        conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes(),
                        conf.get(ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES)
                                .getBytes());
        maxTargets = conf.get(ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_TARGETS);
        checkArgument(
                maxOutputBytes > 0 && maxTargets > 0 && maxFrameBytes > 0,
                "Kafka partitioned write limits must be positive.");
    }

    /** Prepares and forwards each Kafka partition independently. */
    @Override
    public CompletableFuture<KafkaProduceResult> write(KafkaProduceCommand command) {
        Session session = command.session();
        List<CompletableFuture<TopicResult>> topics = new ArrayList<>();
        for (TopicWrite topic : command.topics()) {
            String topicName = topic.topicName();
            TableInfo table;
            int flussBucketCount;
            try {
                MetadataView.Table routedTable = checkNotNull(topic.partitionedTable());
                TablePath path = routedTable.getTablePath();
                if (!routedTable.isKafkaEnabled()) {
                    throw new TableNotExistException(
                            "Table " + path + " is not enabled for Kafka.");
                }
                routing.authorizeWrite(path, session);
                table = routing.resolveTable(path);
                if (table.getTableId() != routedTable.getTableId()
                        || !KafkaTableSchema.isEnabled(table.toTableDescriptor())) {
                    throw new TableNotExistException("Kafka table identity or enablement changed.");
                }
                flussBucketCount = routedTable.getPartitionedBucketCount();
            } catch (Exception failure) {
                List<PartitionResult> errors = new ArrayList<>();
                for (PartitionWrite kafkaPartition : topic.partitions()) {
                    errors.add(failedPartition(kafkaPartition.partitionId(), failure));
                }
                topics.add(CompletableFuture.completedFuture(new TopicResult(topicName, errors)));
                continue;
            }
            List<CompletableFuture<PartitionResult>> kafkaPartitionResults = new ArrayList<>();
            for (PartitionWrite kafkaPartition : topic.partitions()) {
                kafkaPartitionResults.add(
                        writeKafkaPartition(
                                table,
                                flussBucketCount,
                                kafkaPartition,
                                command.acks(),
                                command.timeoutMs()));
            }
            topics.add(
                    FutureUtils.combineAll(kafkaPartitionResults)
                            .thenApply(
                                    results ->
                                            new TopicResult(topicName, new ArrayList<>(results))));
        }
        return FutureUtils.combineAll(topics)
                .thenApply(results -> new KafkaProduceResult(new ArrayList<>(results)));
    }

    private CompletableFuture<PartitionResult> writeKafkaPartition(
            TableInfo table,
            int flussBucketCount,
            PartitionWrite kafkaPartition,
            short acks,
            int timeoutMs) {
        int kafkaPartitionId = kafkaPartition.partitionId();
        try {
            if (kafkaPartitionId < 0 || kafkaPartitionId >= flussBucketCount) {
                throw new UnknownTableOrBucketException("Unknown Kafka ingress partition.");
            }
            if (kafkaPartitionId >= table.getNumBuckets()) {
                throw new UnknownTableOrBucketException(
                        "Kafka partition is outside the table bucket range.");
            }
            GroupedPartitionRows flussPartitionRows =
                    converter.groupByPartition(
                            kafkaPartitionId, kafkaPartition.records(), table, maxTargets);
            Map<ServerNode, List<ResolvedTarget>> byLeader =
                    resolveTargets(
                            table, kafkaPartitionId, flussPartitionRows.flussPartitionNames());
            List<PreparedRequest> requests =
                    prepareRequests(table, acks, timeoutMs, flussPartitionRows, byLeader);
            return forwardBatch(kafkaPartitionId, requests);
        } catch (Exception failure) {
            return CompletableFuture.completedFuture(failedPartition(kafkaPartitionId, failure));
        }
    }

    private Map<String, PartitionMetadata> resolveFlussPartitions(
            TableInfo table, Set<String> flussPartitionNames) {
        TablePath path = table.getTablePath();
        Map<String, PartitionMetadata> flussPartitions =
                routing.resolveFlussPartitions(path, flussPartitionNames);
        List<PhysicalTablePath> missingPaths = new ArrayList<>();
        for (String flussPartitionName : flussPartitionNames) {
            PartitionMetadata flussPartition = flussPartitions.get(flussPartitionName);
            if (flussPartition == null) {
                missingPaths.add(PhysicalTablePath.of(path, flussPartitionName));
            } else {
                validateFlussPartition(table.getTableId(), flussPartitionName, flussPartition);
            }
        }
        if (!missingPaths.isEmpty()) {
            routing.refreshFlussPartitionsAsync(missingPaths);
            throw new PartitionNotExistException(
                    "No cached metadata for Fluss partition " + missingPaths.get(0) + ".");
        }
        return flussPartitions;
    }

    private static void validateFlussPartition(
            long tableId, String flussPartitionName, PartitionMetadata flussPartition) {
        if (flussPartition.getTableId() != tableId
                || flussPartition.getPartitionId() < 0
                || !flussPartitionName.equals(flussPartition.getPartitionName())) {
            throw new UnknownTableOrBucketException(
                    "Partition metadata does not match the requested table and partition.");
        }
        if (flussPartition.getBucketCount() == null || flussPartition.getBucketCount() <= 0) {
            throw new LeaderNotAvailableException(
                    "The actual bucket count for partition '"
                            + flussPartitionName
                            + "' is unavailable.");
        }
    }

    private Map<ServerNode, List<ResolvedTarget>> resolveTargets(
            TableInfo table, int kafkaPartitionId, Set<String> flussPartitionNames) {
        Map<String, PartitionMetadata> flussPartitions =
                resolveFlussPartitions(table, flussPartitionNames);
        Map<ServerNode, List<ResolvedTarget>> byLeader = new LinkedHashMap<>();
        for (String flussPartitionName : flussPartitionNames) {
            PartitionMetadata flussPartition = flussPartitions.get(flussPartitionName);
            // TODO: Bucket keys are intentionally ignored for now. Add bucket-key routing in a
            // follow-up PR.
            int flussBucketId = kafkaPartitionId % flussPartition.getBucketCount();
            ServerNode node;
            try {
                node = resolveLeader(flussPartition, flussBucketId);
            } catch (LeaderNotAvailableException failure) {
                routing.refreshFlussPartitionsAsync(
                        Collections.singletonList(
                                PhysicalTablePath.of(table.getTablePath(), flussPartitionName)));
                throw failure;
            }
            byLeader.computeIfAbsent(node, ignored -> new ArrayList<>())
                    .add(new ResolvedTarget(flussPartition, flussBucketId));
        }
        return byLeader;
    }

    private List<PreparedRequest> prepareRequests(
            TableInfo table,
            short acks,
            int timeoutMs,
            GroupedPartitionRows flussPartitionRows,
            Map<ServerNode, List<ResolvedTarget>> byLeader)
            throws Exception {
        List<PreparedRequest> prepared = new ArrayList<>(byLeader.size());
        long remainingBytes = maxOutputBytes;
        for (Map.Entry<ServerNode, List<ResolvedTarget>> entry : byLeader.entrySet()) {
            ProduceLogRequest message =
                    new ProduceLogRequest()
                            .setTableId(table.getTableId())
                            .setAcks(acks)
                            .setTimeoutMs(timeoutMs);
            Map<TableBucket, PhysicalTablePath> expectedFlussBuckets = new HashMap<>();
            for (ResolvedTarget target : entry.getValue()) {
                PartitionMetadata flussPartition = target.flussPartition;
                String flussPartitionName = flussPartition.getPartitionName();
                byte[] bytes =
                        converter.encodePartition(
                                table, flussPartitionRows, flussPartitionName, remainingBytes);
                remainingBytes -= bytes.length;
                expectedFlussBuckets.put(
                        new TableBucket(
                                table.getTableId(),
                                flussPartition.getPartitionId(),
                                target.flussBucketId),
                        PhysicalTablePath.of(table.getTablePath(), flussPartitionName));
                message.addBucketsReq()
                        .setPartitionId(flussPartition.getPartitionId())
                        .setBucketId(target.flussBucketId)
                        .setRoutingBucketCount(flussPartition.getBucketCount())
                        .setRecordsBytesView(
                                new MemorySegmentBytesView(
                                        MemorySegment.wrap(bytes), 0, bytes.length));
            }
            long frameBytes = KafkaLogForwarder.estimatedFrameBytes(message);
            if (frameBytes > maxFrameBytes) {
                throw new RecordTooLargeException(
                        "Native forwarding frame exceeds " + maxFrameBytes + " bytes.");
            }
            prepared.add(
                    new PreparedRequest(entry.getKey(), message, frameBytes, expectedFlussBuckets));
        }
        return prepared;
    }

    private ServerNode resolveLeader(PartitionMetadata flussPartition, int flussBucketId) {
        for (BucketMetadata flussBucket : flussPartition.getBucketMetadataList()) {
            if (flussBucket.getBucketId() == flussBucketId
                    && flussBucket.getLeaderId().isPresent()) {
                return routing.resolveNode(flussBucket.getLeaderId().getAsInt());
            }
        }
        throw new LeaderNotAvailableException("Partition bucket has no leader.");
    }

    private CompletableFuture<PartitionResult> forwardBatch(
            int kafkaPartitionId, List<PreparedRequest> requests) {
        long totalFrameBytes = 0;
        for (PreparedRequest request : requests) {
            totalFrameBytes += request.frameBytes;
        }
        List<CompletableFuture<PartitionResult>> results = new ArrayList<>(requests.size());
        forwarder.reserve(totalFrameBytes);
        long unsubmittedBytes = totalFrameBytes;
        try {
            for (PreparedRequest request : requests) {
                CompletableFuture<ProduceLogResponse> rpc =
                        forwarder.sendReserved(request.node, request.message, request.frameBytes);
                unsubmittedBytes -= request.frameBytes;
                results.add(
                        rpc.thenApply(
                                        response ->
                                                validateResponse(
                                                        kafkaPartitionId, request, response))
                                .exceptionally(
                                        failure -> failedPartition(kafkaPartitionId, failure)));
            }
        } finally {
            if (unsubmittedBytes > 0) {
                forwarder.release(unsubmittedBytes);
            }
        }
        return FutureUtils.combineAll(results)
                .thenApply(values -> aggregate(kafkaPartitionId, values));
    }

    private PartitionResult validateResponse(
            int kafkaPartitionId, PreparedRequest request, ProduceLogResponse response) {
        long tableId = request.message.getTableId();
        Map<TableBucket, PhysicalTablePath> expectedFlussBuckets = request.expectedFlussBuckets;
        List<PartitionResult> results = new ArrayList<>(expectedFlussBuckets.size());
        for (PbProduceLogRespForBucket flussBucket : response.getBucketsRespsList()) {
            if (!flussBucket.hasPartitionId()) {
                throw new IllegalStateException("ProduceLog bucket omitted its partition ID.");
            }
            PhysicalTablePath path =
                    expectedFlussBuckets.remove(
                            new TableBucket(
                                    tableId,
                                    flussBucket.getPartitionId(),
                                    flussBucket.getBucketId()));
            if (path == null) {
                throw new IllegalStateException("Unexpected or duplicate ProduceLog bucket.");
            }
            PartitionResult result = kafkaPartitionResult(kafkaPartitionId, flussBucket);
            if (result.error() == Errors.NOT_LEADER_OR_FOLLOWER
                    || result.error() == Errors.LEADER_NOT_AVAILABLE
                    || result.error() == Errors.UNKNOWN_TOPIC_OR_PARTITION) {
                routing.refreshFlussPartitionsAsync(Collections.singletonList(path));
            }
            results.add(result);
        }
        if (!expectedFlussBuckets.isEmpty()) {
            throw new IllegalStateException("ProduceLog response omitted a bucket.");
        }
        return aggregate(kafkaPartitionId, results);
    }

    private static PartitionResult kafkaPartitionResult(
            int kafkaPartitionId, PbProduceLogRespForBucket flussBucket) {
        Errors error =
                flussBucket.hasErrorCode()
                        ? KafkaErrorMapper.toKafkaError(
                                org.apache.fluss.rpc.protocol.Errors.forCode(
                                        flussBucket.getErrorCode()))
                        : Errors.NONE;
        return new PartitionResult(
                kafkaPartitionId,
                error,
                -1L,
                flussBucket.hasErrorMessage() ? flussBucket.getErrorMessage() : null);
    }

    private static PartitionResult aggregate(
            int kafkaPartitionId, Collection<PartitionResult> values) {
        PartitionResult selected = new PartitionResult(kafkaPartitionId, Errors.NONE, -1L, null);
        for (PartitionResult value : values) {
            if (value.error() == Errors.NONE) {
                continue;
            }
            boolean retriable = value.error().exception() instanceof RetriableException;
            boolean selectedRetriable = selected.error().exception() instanceof RetriableException;
            if (selected.error() == Errors.NONE
                    || (selectedRetriable && !retriable)
                    || (selectedRetriable == retriable
                            && value.error().code() < selected.error().code())) {
                selected = value;
            }
        }
        return selected;
    }

    /** Stops admissions and closes the converter's cached writers. */
    @Override
    public void close() {
        forwarder.close();
        converter.close();
    }

    private static final class ResolvedTarget {
        private final PartitionMetadata flussPartition;
        private final int flussBucketId;

        private ResolvedTarget(PartitionMetadata flussPartition, int flussBucketId) {
            this.flussPartition = flussPartition;
            this.flussBucketId = flussBucketId;
        }
    }

    private static final class PreparedRequest {
        private final ServerNode node;
        private final ProduceLogRequest message;
        private final long frameBytes;
        private final Map<TableBucket, PhysicalTablePath> expectedFlussBuckets;

        private PreparedRequest(
                ServerNode node,
                ProduceLogRequest message,
                long frameBytes,
                Map<TableBucket, PhysicalTablePath> expectedFlussBuckets) {
            this.node = node;
            this.message = message;
            this.frameBytes = frameBytes;
            this.expectedFlussBuckets = expectedFlussBuckets;
        }
    }

    /** Resolves and authorizes write destinations on the request processor. */
    interface Routing {
        /** Checks the Kafka request principal's write access before admitting a topic. */
        void authorizeWrite(TablePath path, Session session);

        /** Loads the table descriptor used to validate and encode this topic's partitions. */
        TableInfo resolveTable(TablePath path);

        /** Returns cached Fluss partition metadata for the requested names. */
        Map<String, PartitionMetadata> resolveFlussPartitions(
                TablePath path, Collection<String> flussPartitionNames);

        /** Schedules best-effort refreshes without waiting for ZooKeeper. */
        void refreshFlussPartitionsAsync(Collection<PhysicalTablePath> paths);

        /** Resolves the leader's internal RPC endpoint. */
        ServerNode resolveNode(int leaderId);
    }

    private static final class TabletRouting implements Routing {
        private final TabletService service;

        private TabletRouting(TabletService service) {
            this.service = service;
        }

        /** Authorizes the Kafka session before reading table metadata. */
        @Override
        public void authorizeWrite(TablePath path, Session session) {
            service.setCurrentSession(session);
            service.authorizeTable(WRITE, path);
        }

        /** Resolves the cached internal endpoint for a bucket leader. */
        @Override
        public ServerNode resolveNode(int leaderId) {
            return service.getMetadataCache()
                    .getTabletServer(leaderId, service.getInternalListenerName())
                    .orElseThrow(
                            () -> new LeaderNotAvailableException("No internal leader endpoint."));
        }

        /** Looks up the requested physical partitions in one cache snapshot. */
        @Override
        public Map<String, PartitionMetadata> resolveFlussPartitions(
                TablePath path, Collection<String> flussPartitionNames) {
            List<PhysicalTablePath> paths = new ArrayList<>();
            for (String flussPartitionName : flussPartitionNames) {
                paths.add(PhysicalTablePath.of(path, flussPartitionName));
            }
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            for (PartitionMetadata metadata : service.getPartitionsForWrite(paths)) {
                resolved.put(metadata.getPartitionName(), metadata);
            }
            return resolved;
        }

        /** Delegates refreshes to the TabletServer's bounded worker. */
        @Override
        public void refreshFlussPartitionsAsync(Collection<PhysicalTablePath> paths) {
            service.refreshPartitionsAsync(paths);
        }

        /** Returns the cached descriptor for a partitioned Kafka table. */
        @Override
        public TableInfo resolveTable(TablePath path) {
            return service.getTableInfoForWrite(path);
        }
    }
}
