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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.TopicResult;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.kafka.schema.KafkaTopicSchemaException;
import org.apache.fluss.kafka.transcode.ArrowKafkaRecordTranscoder;
import org.apache.fluss.kafka.transcode.EncodedRecords;
import org.apache.fluss.kafka.transcode.KafkaRecordEncodingException;
import org.apache.fluss.kafka.transcode.KafkaRecordTranscoder;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.server.entity.UserContext;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.protocol.Errors;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;

import static org.apache.fluss.kafka.error.KafkaErrorMapper.unwrap;
import static org.apache.fluss.security.acl.OperationType.WRITE;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Adapts local replicas to the Kafka Produce backend contract. */
@Internal
public final class GatewayKafkaProduceBackend implements KafkaProduceBackend {

    private final TabletService service;
    private final TabletServerMetadataCache metadataCache;
    private final ReplicaManager replicaManager;
    private final KafkaTopicMapper topicMapper;
    private final KafkaRecordTranscoder transcoder;

    /** Creates a Produce backend using the TabletServer's shared conversion memory. */
    public GatewayKafkaProduceBackend(TabletService service, KafkaTopicMapper topicMapper) {
        this.service = checkNotNull(service);
        this.metadataCache = service.getMetadataCache();
        this.replicaManager = service.getReplicaManager();
        this.topicMapper = checkNotNull(topicMapper);
        this.transcoder =
                new ArrowKafkaRecordTranscoder(
                        replicaManager.getArrowBufferAllocator(),
                        replicaManager.getMemorySegmentPool());
    }

    @Override
    public CompletableFuture<KafkaProduceResult> write(KafkaProduceCommand command) {
        setCurrentSession(command);
        List<CompletableFuture<TopicResult>> topics = new ArrayList<>();
        Map<TableBucket, PartitionAppend> appends = new HashMap<>();
        for (TopicWrite topic : command.topics()) {
            List<CompletableFuture<PartitionResult>> partitions = new ArrayList<>();
            for (PartitionWrite partition : topic.partitions()) {
                CompletableFuture<PartitionResult> result = new CompletableFuture<>();
                partitions.add(result);
                prepareAppend(topic.topicName(), partition, result, appends);
            }
            String topicName = topic.topicName();
            topics.add(
                    FutureUtils.combineAll(partitions)
                            .thenApply(
                                    results ->
                                            new TopicResult(topicName, new ArrayList<>(results))));
        }
        appendLogs(command, appends);
        return FutureUtils.combineAll(topics)
                .thenApply(results -> new KafkaProduceResult(new ArrayList<>(results)));
    }

    private void prepareAppend(
            String topicName,
            PartitionWrite partition,
            CompletableFuture<PartitionResult> result,
            Map<TableBucket, PartitionAppend> appends) {
        TablePath path;
        TableBucket bucket;
        TableInfo tableInfo;
        try {
            path = topicMapper.toTablePath(topicName);
            long tableId =
                    metadataCache
                            .getTableId(path)
                            .orElseThrow(
                                    () -> new TableNotExistException("Unknown table: " + path));
            bucket = new TableBucket(tableId, partition.partitionId());
            tableInfo = replicaManager.getReplicaOrException(bucket).getTableInfo();
            if (!KafkaTableSchema.isEnabled(tableInfo.toTableDescriptor())) {
                throw new TableNotExistException("Table " + path + " is not enabled for Kafka.");
            }
        } catch (Exception failure) {
            result.complete(
                    new PartitionResult(
                            partition.partitionId(),
                            Errors.UNKNOWN_TOPIC_OR_PARTITION,
                            -1L,
                            failure.getMessage()));
            return;
        }
        try {
            service.authorizeTable(WRITE, path);
            PartitionAppend append = new PartitionAppend(partition, tableInfo, result);
            append.previous = appends.put(bucket, append);
        } catch (Exception failure) {
            result.complete(failedPartition(partition.partitionId(), failure));
        }
    }

    private void setCurrentSession(KafkaProduceCommand command) {
        service.setCurrentSession(
                new Session(
                        (short) 0,
                        command.listenerName(),
                        false,
                        command.clientAddress(),
                        command.principal()));
    }

    /** Closes cached writers; shared memory remains owned by the TabletServer. */
    @Override
    public void close() throws Exception {
        transcoder.close();
    }

    private void appendLogs(
            KafkaProduceCommand command, Map<TableBucket, PartitionAppend> appends) {
        if (appends.isEmpty()) {
            return;
        }
        Map<TableBucket, ProduceLogResultForBucket> responses = new HashMap<>();
        Map<TableBucket, CompletableFuture<PartitionResult>> pending = new HashMap<>();
        UserContext userContext = new UserContext(command.principal());
        for (Map.Entry<TableBucket, PartitionAppend> entry : appends.entrySet()) {
            TableBucket bucket = entry.getKey();
            // Aliases may resolve to the same bucket. As before, only the last successfully
            // converted input for the bucket is appended.
            boolean appendSelected = false;
            for (PartitionAppend append = entry.getValue();
                    append != null;
                    append = append.previous) {
                try (EncodedRecords encoded =
                        transcoder.transcode(
                                bucket.getBucket(), append.partition.records(), append.tableInfo)) {
                    if (appendSelected) {
                        append.result.complete(
                                new PartitionResult(
                                        bucket.getBucket(),
                                        Errors.INVALID_REQUEST,
                                        -1L,
                                        "Another topic in the request resolves to this bucket."));
                        continue;
                    }
                    appendSelected = true;
                    ProduceLogResultForBucket response =
                            replicaManager.appendRecordsToLocalLog(
                                    bucket, encoded.records(), command.acks(), userContext);
                    responses.put(bucket, response);
                    pending.put(bucket, append.result);
                } catch (Exception failure) {
                    append.result.complete(failedPartition(bucket.getBucket(), failure));
                }
            }
        }
        if (!responses.isEmpty()) {
            // Delayed acknowledgements retain results only, after all partition scopes close.
            try {
                replicaManager.completeLogAppend(
                        command.timeoutMs(),
                        command.acks(),
                        responses,
                        results -> completeResults(pending, results));
            } catch (Exception failure) {
                pending.forEach(
                        (bucket, result) ->
                                result.complete(failedPartition(bucket.getBucket(), failure)));
            }
        }
    }

    private static final class PartitionAppend {
        private final PartitionWrite partition;
        private final TableInfo tableInfo;
        private final CompletableFuture<PartitionResult> result;
        private PartitionAppend previous;

        private PartitionAppend(
                PartitionWrite partition,
                TableInfo tableInfo,
                CompletableFuture<PartitionResult> result) {
            this.partition = partition;
            this.tableInfo = tableInfo;
            this.result = result;
        }
    }

    private static void completeResults(
            Map<TableBucket, CompletableFuture<PartitionResult>> pending,
            List<ProduceLogResultForBucket> responses) {
        for (ProduceLogResultForBucket response : responses) {
            CompletableFuture<PartitionResult> result = pending.remove(response.getTableBucket());
            if (result != null) {
                result.complete(
                        new PartitionResult(
                                response.getTableBucket().getBucket(),
                                KafkaErrorMapper.toKafkaError(response.getError().error()),
                                response.failed() ? -1L : response.getBaseOffset(),
                                response.getError().message()));
            }
        }
        pending.forEach(
                (bucket, result) ->
                        result.complete(
                                new PartitionResult(
                                        bucket.getBucket(),
                                        Errors.UNKNOWN_SERVER_ERROR,
                                        -1L,
                                        "Fluss Produce response omitted this bucket.")));
    }

    private static PartitionResult failedPartition(int partitionId, Throwable failure) {
        Throwable cause = unwrap(failure);
        Errors kafkaError;
        if (cause instanceof RejectedExecutionException
                || cause instanceof TimeoutException
                || cause instanceof InterruptedException
                || cause instanceof CancellationException) {
            kafkaError = Errors.REQUEST_TIMED_OUT;
        } else if (cause instanceof KafkaTopicSchemaException
                || cause instanceof InvalidTopicException) {
            kafkaError = Errors.INVALID_TOPIC_EXCEPTION;
        } else if (cause instanceof KafkaRecordEncodingException) {
            kafkaError = Errors.INVALID_RECORD;
        } else if (cause instanceof IllegalArgumentException) {
            kafkaError = Errors.INVALID_REQUEST;
        } else {
            kafkaError =
                    KafkaErrorMapper.toKafkaError(
                            org.apache.fluss.rpc.protocol.Errors.forException(cause));
        }
        return new PartitionResult(partitionId, kafkaError, -1L, cause.getMessage());
    }
}
