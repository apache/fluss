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

package org.apache.fluss.kafka.api.produce;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.kafka.KafkaRequestContext;
import org.apache.fluss.kafka.backend.produce.KafkaProduceBackend;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.dispatcher.KafkaApiHandler;
import org.apache.fluss.kafka.dispatcher.KafkaApiSpec;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidRequiredAcksException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.ProduceRequestData.PartitionProduceData;
import org.apache.kafka.common.message.ProduceRequestData.TopicProduceData;
import org.apache.kafka.common.message.ProduceResponseData;
import org.apache.kafka.common.message.ProduceResponseData.PartitionProduceResponse;
import org.apache.kafka.common.message.ProduceResponseData.TopicProduceResponse;
import org.apache.kafka.common.message.ProduceResponseData.TopicProduceResponseCollection;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.BaseRecords;
import org.apache.kafka.common.record.RecordBatch;
import org.apache.kafka.common.record.Records;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.utils.BufferSupplier;
import org.apache.kafka.common.utils.CloseableIterator;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.BufferUnderflowException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Implements non-idempotent Kafka Produce versions 3 through 11.
 *
 * <p>Topic names cross the backend boundary unchanged. The backend resolves bare and qualified
 * names and returns partition responses under the original request names.
 */
@Internal
public final class ProduceHandler implements KafkaApiHandler<ProduceRequest> {

    private static final short MIN_SUPPORTED_VERSION = 3;
    private static final KafkaApiSpec API_SPEC =
            new KafkaApiSpec(ApiKeys.PRODUCE, MIN_SUPPORTED_VERSION, (short) 11, true);

    private final KafkaProduceBackend backend;

    /** Creates a non-idempotent Produce handler. */
    public ProduceHandler(KafkaProduceBackend backend) {
        this.backend = checkNotNull(backend);
    }

    @Override
    public KafkaApiSpec apiSpec() {
        return API_SPEC;
    }

    @Override
    public CompletableFuture<? extends AbstractResponse> handle(
            KafkaRequestContext context, ProduceRequest request) {
        validateRequest(request);
        List<TopicWrite> topics = new ArrayList<>();
        // Conversion failures keyed by request topic name in first-failure order; they are merged
        // back after the written partitions of their topic.
        Map<String, List<PartitionProduceResponse>> failedByTopic = new LinkedHashMap<>();
        for (TopicProduceData topic : request.data().topicData()) {
            List<PartitionWrite> partitions = new ArrayList<>();
            for (PartitionProduceData partition : topic.partitionData()) {
                try {
                    if (!Topic.isValid(topic.name())) {
                        throw new InvalidTopicException("Invalid Kafka topic name " + topic.name());
                    }
                    if (partition.index() < 0) {
                        throw new InvalidRequestException("Negative Kafka partition ID.");
                    }
                    partitions.add(
                            new PartitionWrite(
                                    partition.index(),
                                    readRecords(request.version(), partition.records())));
                } catch (RuntimeException failure) {
                    failedByTopic
                            .computeIfAbsent(topic.name(), name -> new ArrayList<>())
                            .add(failedPartition(partition.index(), failure));
                }
            }
            if (!partitions.isEmpty()) {
                topics.add(new TopicWrite(topic.name(), partitions));
            }
        }
        KafkaProduceCommand command =
                new KafkaProduceCommand(
                        request.acks(),
                        request.timeout(),
                        topics,
                        context.listenerName(),
                        clientAddress(context.remoteAddress()),
                        context.principal());
        CompletableFuture<List<TopicProduceResponse>> result;
        try {
            // The backend consumes borrowed payloads before returning. Only the write result may
            // outlive request processing and the request buffer's release.
            result =
                    topics.isEmpty()
                            ? CompletableFuture.completedFuture(Collections.emptyList())
                            : checkNotNull(backend.write(command));
        } catch (RuntimeException failure) {
            result = FutureUtils.completedExceptionally(failure);
        }
        return result.handle(
                (written, failure) ->
                        new ProduceResponse(
                                new ProduceResponseData()
                                        .setThrottleTimeMs(0)
                                        .setResponses(
                                                mergeResponses(
                                                        command,
                                                        failedByTopic,
                                                        written,
                                                        failure))));
    }

    /**
     * Merges synchronous conversion failures into the backend's topic responses under one entry per
     * topic name. Written partitions keep the backend's entries (one each, per its contract);
     * conversion failures follow their topic's written partitions, and topics whose every partition
     * failed conversion come last. A backend failure overrides every command partition.
     */
    private static TopicProduceResponseCollection mergeResponses(
            KafkaProduceCommand command,
            Map<String, List<PartitionProduceResponse>> failedByTopic,
            List<TopicProduceResponse> written,
            Throwable failure) {
        List<TopicProduceResponse> topics = new ArrayList<>();
        if (failure == null) {
            for (TopicProduceResponse topic : written) {
                List<PartitionProduceResponse> failed = failedByTopic.remove(topic.name());
                topics.add(failed == null ? topic : appendFailures(topic, failed));
            }
        } else {
            for (TopicWrite topic : command.topics()) {
                List<PartitionProduceResponse> partitions = new ArrayList<>();
                for (PartitionWrite partition : topic.partitions()) {
                    partitions.add(failedPartition(partition.partitionId(), failure));
                }
                List<PartitionProduceResponse> failed = failedByTopic.remove(topic.topicName());
                if (failed != null) {
                    partitions.addAll(failed);
                }
                topics.add(
                        new TopicProduceResponse()
                                .setName(topic.topicName())
                                .setPartitionResponses(partitions));
            }
        }
        for (Map.Entry<String, List<PartitionProduceResponse>> entry : failedByTopic.entrySet()) {
            topics.add(
                    new TopicProduceResponse()
                            .setName(entry.getKey())
                            .setPartitionResponses(entry.getValue()));
        }
        return new TopicProduceResponseCollection(topics.iterator());
    }

    private static TopicProduceResponse appendFailures(
            TopicProduceResponse topic, List<PartitionProduceResponse> failed) {
        List<PartitionProduceResponse> partitions = new ArrayList<>(topic.partitionResponses());
        partitions.addAll(failed);
        return topic.setPartitionResponses(partitions);
    }

    private static PartitionProduceResponse failedPartition(int partitionId, Throwable failure) {
        Throwable cause = ExceptionUtils.stripCompletionException(failure);
        return new PartitionProduceResponse()
                .setIndex(partitionId)
                .setErrorCode(Errors.forException(cause).code())
                .setBaseOffset(-1L)
                .setErrorMessage(cause.getMessage());
    }

    private static void validateRequest(ProduceRequest request) {
        Set<String> names = new HashSet<>();
        for (TopicProduceData topic : request.data().topicData()) {
            if (!names.add(topic.name())) {
                throw new InvalidRequestException("Duplicate Kafka topic in Produce request.");
            }
            Set<Integer> partitions = new HashSet<>();
            for (PartitionProduceData partition : topic.partitionData()) {
                if (!partitions.add(partition.index())) {
                    throw new InvalidRequestException(
                            "Duplicate Kafka partition in Produce request.");
                }
            }
        }
        // Some Kafka clients encode an absent transactional ID as an empty string.
        String transactionalId = request.transactionalId();
        if (transactionalId != null && !transactionalId.isEmpty()) {
            throw new InvalidRequestException(
                    "Transactional Produce is not supported by the Fluss Kafka compatibility layer.");
        }
        if (request.acks() != -1 && request.acks() != 0 && request.acks() != 1) {
            throw new InvalidRequiredAcksException("Invalid required acks " + request.acks());
        }
    }

    private static List<KafkaProduceCommand.Record> readRecords(
            short version, BaseRecords baseRecords) {
        if (!(baseRecords instanceof Records)) {
            throw new InvalidRequestException("Unsupported Kafka records representation.");
        }
        ProduceRequest.validateRecords(version, baseRecords);
        Records records = (Records) baseRecords;
        if (records.sizeInBytes() == 0) {
            throw new InvalidRequestException("Empty or truncated Kafka record batch.");
        }
        List<KafkaProduceCommand.Record> parsedRecords = new ArrayList<>();
        int validBytes = 0;
        for (RecordBatch batch : records.batches()) {
            validBytes += batch.sizeInBytes();
            batch.ensureValid();
            if (batch.hasProducerId() || batch.isTransactional() || batch.isControlBatch()) {
                throw new InvalidRequestException(
                        "Idempotent, transactional, and control record batches are not supported.");
            }
            // Validate the incoming Kafka batch before discarding its offset metadata. Fluss
            // assigns its own storage offsets later, independently of this input validation.
            long countFromOffsets = batch.lastOffset() - batch.baseOffset() + 1;
            Integer recordCount = batch.countOrNull();
            if (countFromOffsets <= 0
                    || recordCount == null
                    || recordCount <= 0
                    || countFromOffsets != recordCount) {
                throw new InvalidRecordException(
                        "Invalid Kafka record batch offset range ["
                                + batch.baseOffset()
                                + ", "
                                + batch.lastOffset()
                                + "] for record count "
                                + recordCount
                                + ".");
            }
            TimestampType timestampType = timestampType(batch);
            // The ordinary compressed iterator preallocates a list using the untrusted record
            // count. Stream records instead and close the decompressor on success and failure.
            try (CloseableIterator<org.apache.kafka.common.record.Record> iterator =
                    batch.streamingIterator(BufferSupplier.NO_CACHING)) {
                while (iterator.hasNext()) {
                    org.apache.kafka.common.record.Record record = iterator.next();
                    record.ensureValid();
                    parsedRecords.add(
                            new KafkaProduceCommand.Record(
                                    record.timestamp(),
                                    timestampType,
                                    record.hasKey() ? record.key() : null,
                                    record.hasValue() ? record.value() : null,
                                    readHeaders(record.headers())));
                }
            } catch (RuntimeException failure) {
                throw normalizeRecordCopyFailure(failure);
            }
        }
        if (parsedRecords.isEmpty() || validBytes != records.sizeInBytes()) {
            throw new InvalidRequestException("Empty or truncated Kafka record batch.");
        }
        return parsedRecords;
    }

    private static TimestampType timestampType(RecordBatch batch) {
        switch (batch.timestampType()) {
            case CREATE_TIME:
                return TimestampType.CREATE_TIME;
            case LOG_APPEND_TIME:
                return TimestampType.LOG_APPEND_TIME;
            case NO_TIMESTAMP_TYPE:
                return TimestampType.UNKNOWN;
            default:
                throw new InvalidRecordException("Unknown batch timestamp type.");
        }
    }

    static RuntimeException normalizeRecordCopyFailure(RuntimeException failure) {
        Throwable cause = failure;
        Throwable streamFailure = null;
        while (cause != null && cause != cause.getCause()) {
            // Codec wrappers must preserve specific protocol errors, including admission limits.
            if (cause instanceof ApiException) {
                return (ApiException) cause;
            }
            // The LZ4 header reader can expose buffer underflow for a truncated descriptor.
            if (cause instanceof IOException || cause instanceof BufferUnderflowException) {
                streamFailure = cause;
            }
            cause = cause.getCause();
        }
        // The protocol sends only the message, so include codec diagnostics and retain the full
        // exception chain as the cause for server-side debugging.
        return streamFailure != null
                ? new InvalidRecordException(
                        "Failed to decompress Kafka record batch: " + streamFailure, failure)
                : failure;
    }

    private static List<RecordHeader> readHeaders(Header[] headers) {
        List<RecordHeader> copied = new ArrayList<>(headers.length);
        for (Header header : headers) {
            copied.add(new RecordHeader(header.key(), header.value()));
        }
        return copied;
    }

    private static InetAddress clientAddress(SocketAddress remoteAddress) {
        if (remoteAddress instanceof InetSocketAddress) {
            return ((InetSocketAddress) remoteAddress).getAddress();
        }
        return null;
    }
}
