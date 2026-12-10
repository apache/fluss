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
import org.apache.fluss.exception.DatabaseNotExistException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.TopicResult;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedRecordConverter;
import org.apache.fluss.kafka.transcode.KafkaPartitionedRecordConverter.EncodedTarget;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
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
        maxOutputBytes = conf.get(PartitionedWriteOptions.MAX_OUTPUT_BYTES).getBytes();
        maxFrameBytes =
                Math.min(
                        conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes(),
                        conf.get(PartitionedWriteOptions.MAX_INFLIGHT_BYTES).getBytes());
        maxTargets = conf.get(PartitionedWriteOptions.MAX_TARGETS);
        checkArgument(
                maxOutputBytes > 0 && maxTargets > 0 && maxFrameBytes > 0,
                "Kafka partitioned write limits must be positive.");
    }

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
        long tableId = table.getTableId();
        try {
            if (kafkaPartitionId < 0 || kafkaPartitionId >= flussBucketCount) {
                throw new UnknownTableOrBucketException("Unknown Kafka ingress partition.");
            }
            if (kafkaPartitionId >= table.getNumBuckets()) {
                throw new UnknownTableOrBucketException(
                        "Kafka partition is outside the table bucket range.");
            }
            Map<String, List<GenericRow>> flussPartitionRows =
                    converter.groupByPartition(
                            kafkaPartitionId, kafkaPartition.records(), table, maxTargets);
            Set<String> flussPartitionNames = flussPartitionRows.keySet();
            Map<String, PartitionMetadata> flussPartitions =
                    routing.resolveFlussPartitions(table.getTablePath(), flussPartitionNames);
            for (String flussPartitionName : flussPartitionNames) {
                validateFlussPartition(
                        tableId, flussPartitionName, flussPartitions.get(flussPartitionName));
            }
            List<EncodedTarget> targets =
                    converter.encodePartitions(
                            kafkaPartitionId,
                            table,
                            flussPartitionRows,
                            flussPartitions,
                            maxOutputBytes);
            List<PreparedRequest> requests = prepareRequests(tableId, acks, timeoutMs, targets);

            List<CompletableFuture<PartitionResult>> results = new ArrayList<>(requests.size());
            for (PreparedRequest request : requests) {
                CompletableFuture<PartitionResult> result =
                        forwarder
                                .send(request.node, request.message, request.frameBytes)
                                .thenApply(
                                        response ->
                                                validateResponse(
                                                        kafkaPartitionId,
                                                        request.message,
                                                        response))
                                .exceptionally(
                                        failure -> failedPartition(kafkaPartitionId, failure));
                results.add(result);
            }
            return FutureUtils.combineAll(results)
                    .thenApply(values -> aggregate(kafkaPartitionId, values));
        } catch (Exception failure) {
            return CompletableFuture.completedFuture(failedPartition(kafkaPartitionId, failure));
        }
    }

    private static void validateFlussPartition(
            long tableId, String flussPartitionName, @Nullable PartitionMetadata flussPartition) {
        if (flussPartition == null) {
            throw new PartitionNotExistException(
                    "Fluss partition '"
                            + flussPartitionName
                            + "' does not exist; create it before writing.");
        }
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

    private List<PreparedRequest> prepareRequests(
            long tableId, short acks, int timeoutMs, List<EncodedTarget> targets) {
        Map<ServerNode, ProduceLogRequest> requests = new LinkedHashMap<>();
        for (EncodedTarget target : targets) {
            if (!target.leaderId().isPresent()) {
                throw new LeaderNotAvailableException("Partition bucket has no leader.");
            }
            ServerNode node = routing.resolveNode(target.leaderId().getAsInt());
            ProduceLogRequest request =
                    requests.computeIfAbsent(
                            node,
                            ignored ->
                                    new ProduceLogRequest()
                                            .setTableId(tableId)
                                            .setAcks(acks)
                                            .setTimeoutMs(timeoutMs));
            byte[] bytes = target.recordBytes();
            request.addBucketsReq()
                    .setPartitionId(target.flussBucket().getPartitionId())
                    .setBucketId(target.flussBucket().getBucket())
                    .setRoutingBucketCount(target.flussBucketCount())
                    .setRecordsBytesView(
                            new MemorySegmentBytesView(MemorySegment.wrap(bytes), 0, bytes.length));
        }
        List<PreparedRequest> prepared = new ArrayList<>(requests.size());
        for (Map.Entry<ServerNode, ProduceLogRequest> entry : requests.entrySet()) {
            ProduceLogRequest message = entry.getValue();
            long frameBytes = KafkaLogForwarder.estimatedFrameBytes(message);
            if (frameBytes > maxFrameBytes) {
                throw new RecordTooLargeException(
                        "Native forwarding frame exceeds " + maxFrameBytes + " bytes.");
            }
            prepared.add(new PreparedRequest(entry.getKey(), message, frameBytes));
        }
        return prepared;
    }

    private static PartitionResult validateResponse(
            int kafkaPartitionId, ProduceLogRequest request, ProduceLogResponse response) {
        long tableId = request.getTableId();
        Set<TableBucket> expectedFlussBuckets = new HashSet<>();
        for (PbProduceLogReqForBucket flussBucket : request.getBucketsReqsList()) {
            expectedFlussBuckets.add(
                    new TableBucket(
                            tableId, flussBucket.getPartitionId(), flussBucket.getBucketId()));
        }
        List<PartitionResult> results = new ArrayList<>(expectedFlussBuckets.size());
        for (PbProduceLogRespForBucket flussBucket : response.getBucketsRespsList()) {
            if (!flussBucket.hasPartitionId()
                    || !expectedFlussBuckets.remove(
                            new TableBucket(
                                    tableId,
                                    flussBucket.getPartitionId(),
                                    flussBucket.getBucketId()))) {
                throw new IllegalStateException("Unexpected or duplicate ProduceLog bucket.");
            }
            results.add(kafkaPartitionResult(kafkaPartitionId, flussBucket));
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

    @Override
    public void close() {
        forwarder.close();
        converter.close();
    }

    private static final class PreparedRequest {
        private final ServerNode node;
        private final ProduceLogRequest message;
        private final long frameBytes;

        private PreparedRequest(ServerNode node, ProduceLogRequest message, long frameBytes) {
            this.node = node;
            this.message = message;
            this.frameBytes = frameBytes;
        }
    }

    /** Resolves and authorizes write destinations on the request processor. */
    interface Routing {
        /** Checks the Kafka request principal's write access before admitting a topic. */
        void authorizeWrite(TablePath path, Session session);

        /** Loads the table descriptor used to validate and encode this topic's partitions. */
        TableInfo resolveTable(TablePath path);

        /**
         * Returns the latest available physical Fluss partition metadata for the requested names.
         */
        Map<String, PartitionMetadata> resolveFlussPartitions(
                TablePath path, Collection<String> flussPartitionNames);

        /** Resolves the leader's internal RPC endpoint. */
        ServerNode resolveNode(int leaderId);
    }

    private static final class TabletRouting implements Routing {
        private final TabletService service;

        private TabletRouting(TabletService service) {
            this.service = service;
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
        public Map<String, PartitionMetadata> resolveFlussPartitions(
                TablePath path, Collection<String> flussPartitionNames) {
            List<PhysicalTablePath> paths = new ArrayList<>();
            for (String flussPartitionName : flussPartitionNames) {
                paths.add(PhysicalTablePath.of(path, flussPartitionName));
            }
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            try {
                for (PartitionMetadata metadata : service.getPartitionsForWrite(paths)) {
                    resolved.put(metadata.getPartitionName(), metadata);
                }
            } catch (PartitionNotExistException
                    | TableNotExistException
                    | DatabaseNotExistException
                    | UnknownTableOrBucketException failure) {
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
            } catch (TableNotExistException
                    | DatabaseNotExistException
                    | UnknownTableOrBucketException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new NetworkException("Could not resolve table metadata.", failure);
            }
        }
    }
}
