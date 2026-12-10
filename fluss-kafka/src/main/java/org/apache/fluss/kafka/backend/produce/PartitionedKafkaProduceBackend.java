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
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder.EncodedTarget;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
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

/** Prepares a Kafka partition batch on the request processor and forwards it once per leader. */
final class PartitionedKafkaProduceBackend implements KafkaProduceBackend {
    private final Routing routing;
    private final KafkaPartitionedLogEncoder encoder;
    private final KafkaLogForwarder forwarder;
    private final long maxOutputBytes;
    private final long maxDecodedBytes;
    private final long maxFrameBytes;
    private final int maxTargets;

    PartitionedKafkaProduceBackend(
            TabletService service, KafkaTopicMapper topicMapper, Configuration conf) {
        this(
                conf,
                new KafkaPartitionedLogEncoder(
                        service.getReplicaManager().getArrowBufferAllocator(),
                        service.getReplicaManager().getMemorySegmentPool()),
                new TabletRouting(service, topicMapper),
                new KafkaLogForwarder(conf, service.getRpcClient()));
    }

    PartitionedKafkaProduceBackend(
            Configuration conf,
            KafkaPartitionedLogEncoder encoder,
            Routing routing,
            KafkaLogForwarder forwarder) {
        this.routing = routing;
        this.forwarder = forwarder;
        this.encoder = encoder;
        maxOutputBytes = conf.get(PartitionedWriteOptions.MAX_OUTPUT_BYTES).getBytes();
        maxDecodedBytes = conf.get(PartitionedWriteOptions.MAX_DECODED_BYTES).getBytes();
        maxFrameBytes =
                Math.min(
                        conf.get(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE).getBytes(),
                        conf.get(PartitionedWriteOptions.MAX_INFLIGHT_BYTES).getBytes());
        maxTargets = conf.get(PartitionedWriteOptions.MAX_TARGETS);
        checkArgument(
                maxOutputBytes > 0 && maxDecodedBytes > 0 && maxTargets > 0 && maxFrameBytes > 0,
                "Kafka partitioned write limits must be positive.");
    }

    @Override
    public CompletableFuture<KafkaProduceResult> write(KafkaProduceCommand command) {
        Session session = command.session();
        List<CompletableFuture<TopicResult>> topics = new ArrayList<>();
        for (TopicWrite topic : command.topics()) {
            String name = topic.topicName();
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
            List<CompletableFuture<PartitionResult>> partitions = new ArrayList<>();
            for (PartitionWrite partition : topic.partitions()) {
                partitions.add(
                        writePartition(table, partition, command.acks(), command.timeoutMs()));
            }
            topics.add(
                    FutureUtils.combineAll(partitions)
                            .thenApply(results -> new TopicResult(name, new ArrayList<>(results))));
        }
        return FutureUtils.combineAll(topics)
                .thenApply(results -> new KafkaProduceResult(new ArrayList<>(results)));
    }

    private CompletableFuture<PartitionResult> writePartition(
            MetadataView.Table topic, PartitionWrite input, short acks, int timeoutMs) {
        int partitionId = input.partitionId();
        TablePath path = topic.getTablePath();
        long tableId = topic.getTableId();
        try {
            if (partitionId < 0 || partitionId >= topic.getPartitionedBucketCount()) {
                throw new UnknownTableOrBucketException("Unknown Kafka ingress partition.");
            }
            TableInfo table = routing.resolveTable(path);
            if (table.getTableId() != tableId
                    || !KafkaTableSchema.isEnabled(table.toTableDescriptor())) {
                throw new TableNotExistException("Kafka table identity or enablement changed.");
            }
            if (partitionId >= table.getNumBuckets()) {
                throw new UnknownTableOrBucketException(
                        "Kafka partition is outside the table bucket range.");
            }
            List<EncodedTarget> targets =
                    encoder.encode(
                            partitionId,
                            input.records(),
                            table,
                            names -> routing.resolvePartitions(path, names),
                            maxTargets,
                            maxOutputBytes,
                            maxDecodedBytes);
            Map<ServerNode, ProduceLogRequest> requests =
                    prepareRequests(tableId, acks, timeoutMs, targets);
            routing.verifyTable(path, tableId);

            List<CompletableFuture<PartitionResult>> results = new ArrayList<>(requests.size());
            for (Map.Entry<ServerNode, ProduceLogRequest> entry : requests.entrySet()) {
                ProduceLogRequest request = entry.getValue();
                CompletableFuture<PartitionResult> result =
                        forwarder
                                .send(entry.getKey(), request)
                                .thenApply(
                                        response ->
                                                validateResponse(partitionId, request, response))
                                .exceptionally(failure -> failedPartition(partitionId, failure));
                results.add(result);
            }
            return FutureUtils.combineAll(results)
                    .thenApply(values -> aggregate(partitionId, values));
        } catch (Exception failure) {
            return CompletableFuture.completedFuture(failedPartition(partitionId, failure));
        }
    }

    private Map<ServerNode, ProduceLogRequest> prepareRequests(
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
                    .setPartitionId(target.tableBucket().getPartitionId())
                    .setBucketId(target.tableBucket().getBucket())
                    .setRoutingBucketCount(target.routingBucketCount())
                    .setRecordsBytesView(
                            new MemorySegmentBytesView(MemorySegment.wrap(bytes), 0, bytes.length));
        }
        for (ProduceLogRequest request : requests.values()) {
            if (KafkaLogForwarder.estimatedFrameBytes(request) > maxFrameBytes) {
                throw new RecordTooLargeException(
                        "Native forwarding frame exceeds " + maxFrameBytes + " bytes.");
            }
        }
        return requests;
    }

    private static PartitionResult validateResponse(
            int partitionId, ProduceLogRequest request, ProduceLogResponse response) {
        long tableId = request.getTableId();
        Set<TableBucket> expected = new HashSet<>();
        for (PbProduceLogReqForBucket bucket : request.getBucketsReqsList()) {
            expected.add(new TableBucket(tableId, bucket.getPartitionId(), bucket.getBucketId()));
        }
        List<PartitionResult> results = new ArrayList<>(expected.size());
        for (PbProduceLogRespForBucket bucket : response.getBucketsRespsList()) {
            if (!bucket.hasPartitionId()
                    || !expected.remove(
                            new TableBucket(
                                    tableId, bucket.getPartitionId(), bucket.getBucketId()))) {
                throw new IllegalStateException("Unexpected or duplicate ProduceLog bucket.");
            }
            results.add(partitionResult(partitionId, bucket));
        }
        if (!expected.isEmpty()) {
            throw new IllegalStateException("ProduceLog response omitted a bucket.");
        }
        return aggregate(partitionId, results);
    }

    private static PartitionResult partitionResult(
            int partitionId, PbProduceLogRespForBucket bucket) {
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

    private static PartitionResult aggregate(int partitionId, Collection<PartitionResult> values) {
        PartitionResult selected = new PartitionResult(partitionId, Errors.NONE, -1L, null);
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
        encoder.close();
    }

    /** Resolves and authorizes write destinations on the request processor. */
    interface Routing {
        /** Resolves a topic from the local cache when the caller has not already routed it. */
        MetadataView.Table resolvePartitionedTable(String topicName, String listenerName);

        /** Checks the Kafka request principal's write access before admitting a topic. */
        void authorizeWrite(TablePath path, Session session);

        /** Loads the table descriptor used to validate and encode this batch. */
        TableInfo resolveTable(TablePath path);

        /** Returns the latest available physical partition metadata for the requested names. */
        Map<String, PartitionMetadata> resolvePartitions(TablePath path, Collection<String> names);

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
