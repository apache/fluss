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
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.kafka.transcode.KafkaRecordEncodingException;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.tablet.InternalLogWriteClient;
import org.apache.fluss.server.tablet.InternalLogWriteConfig;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.apache.fluss.kafka.backend.produce.PartitionedKafkaProduceBackend.partitionResult;
import static org.apache.fluss.rpc.protocol.Errors.LEADER_NOT_AVAILABLE_EXCEPTION;
import static org.apache.fluss.rpc.protocol.Errors.NONE;
import static org.apache.fluss.rpc.protocol.Errors.NOT_LEADER_OR_FOLLOWER;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests owned inputs and result aggregation at the partitioned native-write boundary. */
class PartitionedKafkaProduceBackendTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCopiesRemainingPayloadAndHeadersWithoutChangingBorrowedCursors(boolean direct) {
        ByteBuffer source = direct ? ByteBuffer.allocateDirect(6) : ByteBuffer.allocate(6);
        source.put(new byte[] {9, 1, 2, 3, 4, 9});
        source.position(1);
        source.limit(5);
        source.mark();
        byte[] headerValue = {7, 8};
        Record borrowed =
                new Record(
                        123L,
                        TimestampType.LOG_APPEND_TIME,
                        source,
                        source,
                        Arrays.asList(
                                new RecordHeader("same", headerValue),
                                new RecordHeader("same", null)));
        ByteBuffer borrowedKey = borrowed.key();
        ByteBuffer borrowedValue = borrowed.value();
        int keyPosition = borrowedKey.position();
        int keyLimit = borrowedKey.limit();
        int valuePosition = borrowedValue.position();
        int valueLimit = borrowedValue.limit();
        Record copied =
                PartitionedKafkaProduceBackend.copyRecords(Collections.singletonList(borrowed))
                        .get(0);

        assertThat(source.position()).isEqualTo(1);
        assertThat(source.limit()).isEqualTo(5);
        source.reset();
        assertThat(source.position()).isEqualTo(1);
        assertThat(borrowedKey.position()).isEqualTo(keyPosition);
        assertThat(borrowedKey.limit()).isEqualTo(keyLimit);
        assertThat(borrowedValue.position()).isEqualTo(valuePosition);
        assertThat(borrowedValue.limit()).isEqualTo(valueLimit);
        assertThat(borrowed.key().position()).isEqualTo(keyPosition);
        assertThat(borrowed.value().position()).isEqualTo(valuePosition);
        assertThat(borrowed.key().remaining()).isEqualTo(4);
        assertThat(borrowed.value().remaining()).isEqualTo(4);
        source.put(1, (byte) 0);
        headerValue[0] = 0;
        assertThat(bytes(copied.key())).containsExactly((byte) 1, (byte) 2, (byte) 3, (byte) 4);
        assertThat(bytes(copied.value())).containsExactly((byte) 1, (byte) 2, (byte) 3, (byte) 4);
        assertThat(copied.key().isReadOnly()).isTrue();
        assertThat(copied.value().isReadOnly()).isTrue();
        assertThat(copied.headers()).extracting(RecordHeader::name).containsExactly("same", "same");
        assertThat(copied.headers().get(0).value())
                .isNotSameAs(headerValue)
                .containsExactly((byte) 7, (byte) 8);
        assertThat(copied.headers().get(1).value()).isNull();
        assertThat(copied.timestamp()).isEqualTo(123L);
        assertThat(copied.timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
    }

    @Test
    void testCopyPreservesNullAndEmptyPayloads() {
        List<Record> source =
                Arrays.asList(
                        new Record(Record.NO_TIMESTAMP, null, null, Collections.emptyList()),
                        new Record(
                                0,
                                ByteBuffer.allocate(0),
                                ByteBuffer.allocate(0),
                                Collections.singletonList(new RecordHeader("h", new byte[0]))));
        List<Record> copied = PartitionedKafkaProduceBackend.copyRecords(source);
        assertThat(copied).hasSize(2);
        assertThat(copied.get(0).key()).isNull();
        assertThat(copied.get(0).value()).isNull();
        assertThat(copied.get(0).timestamp()).isEqualTo(Record.NO_TIMESTAMP);
        assertThat(copied.get(1).key().remaining()).isZero();
        assertThat(copied.get(1).value().remaining()).isZero();
        assertThat(copied.get(1).headers().get(0).value()).isEmpty();
    }

    @Test
    void testResponsesMatchFullPhysicalIdentityAndDiscardPhysicalOffsets() {
        Set<TableBucket> expected = targets();
        ProduceLogResponse response = new ProduceLogResponse();
        addResponse(response, 102, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
        addResponse(response, 101, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
        Map<TableBucket, PbProduceLogRespForBucket> result =
                PartitionedKafkaProduceBackend.validateResponse(42, expected, response);
        assertThat(result.keySet()).isEqualTo(expected);
        assertThat(result.values())
                .allSatisfy(value -> assertResult(partitionResult(5, value), Errors.NONE));
        assertThat(expected).hasSize(2);
    }

    @Test
    void testNativeSuccessMayOmitErrorCodeAndPhysicalOffsetsRemainUnknown() {
        ProduceLogResponse response = new ProduceLogResponse();
        response.addBucketsResp().setPartitionId(101).setBucketId(1).setBaseOffset(123L);
        response.addBucketsResp().setPartitionId(102).setBucketId(1).setBaseOffset(456L);
        assertThat(response.getBucketsRespsList())
                .allSatisfy(bucket -> assertThat(bucket.hasErrorCode()).isFalse());
        assertThat(
                        PartitionedKafkaProduceBackend.validateResponse(42, targets(), response)
                                .values())
                .hasSize(2)
                .allSatisfy(value -> assertResult(partitionResult(5, value), Errors.NONE));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "duplicate",
                "missing",
                "unknown-partition",
                "unknown-bucket",
                "unpartitioned"
            })
    void testMalformedNativeResponseFailsWholeInput(String kind) {
        ProduceLogResponse response = new ProduceLogResponse();
        addResponse(response, 101, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
        switch (kind) {
            case "duplicate":
                addResponse(response, 101, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
                addResponse(response, 102, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
                break;
            case "unknown-partition":
                addResponse(response, 999, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
                break;
            case "unknown-bucket":
                addResponse(response, 102, 999, org.apache.fluss.rpc.protocol.Errors.NONE);
                break;
            case "unpartitioned":
                response.addBucketsResp().setBucketId(1).setErrorCode((short) 0);
                break;
            case "missing":
                break;
            default:
                throw new IllegalArgumentException(kind);
        }
        assertThatThrownBy(
                        () ->
                                PartitionedKafkaProduceBackend.validateResponse(
                                        42, targets(), response))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testPartitionResolutionAndExtractionErrors() {
        assertResult(
                GatewayKafkaProduceBackend.failedPartition(
                        5, new PartitionNotExistException("Missing partition")),
                Errors.UNKNOWN_TOPIC_OR_PARTITION);
        assertResult(
                GatewayKafkaProduceBackend.failedPartition(
                        5, new KafkaRecordEncodingException("Invalid partition value")),
                Errors.INVALID_RECORD);
    }

    @Test
    void testNativeErrorsMapWithoutExposingPhysicalOffset() {
        org.apache.fluss.rpc.protocol.Errors[] nativeErrors = {
            org.apache.fluss.rpc.protocol.Errors.NOT_LEADER_OR_FOLLOWER,
            org.apache.fluss.rpc.protocol.Errors.PARTITION_NOT_EXISTS,
            org.apache.fluss.rpc.protocol.Errors.REQUEST_TIME_OUT,
            org.apache.fluss.rpc.protocol.Errors.NOT_ENOUGH_REPLICAS_AFTER_APPEND_EXCEPTION,
            org.apache.fluss.rpc.protocol.Errors.AUTHORIZATION_EXCEPTION,
            org.apache.fluss.rpc.protocol.Errors.RECORD_TOO_LARGE_EXCEPTION
        };
        Errors[] expectedErrors = {
            Errors.NOT_LEADER_OR_FOLLOWER,
            Errors.UNKNOWN_TOPIC_OR_PARTITION,
            Errors.REQUEST_TIMED_OUT,
            Errors.NOT_ENOUGH_REPLICAS_AFTER_APPEND,
            Errors.TOPIC_AUTHORIZATION_FAILED,
            Errors.MESSAGE_TOO_LARGE
        };
        for (int i = 0; i < nativeErrors.length; i++) {
            ProduceLogResponse response = new ProduceLogResponse();
            addResponse(response, 101, 1, org.apache.fluss.rpc.protocol.Errors.NONE);
            addResponse(response, 102, 1, nativeErrors[i]);
            Map<TableBucket, PbProduceLogRespForBucket> results =
                    PartitionedKafkaProduceBackend.validateResponse(42, targets(), response);
            assertResult(
                    partitionResult(5, results.get(new TableBucket(42, 101L, 1))), Errors.NONE);
            PartitionResult result = partitionResult(5, results.get(new TableBucket(42, 102L, 1)));
            assertResult(result, expectedErrors[i]);
            assertThat(result.errorMessage()).isEqualTo(nativeErrors[i].name());
        }
    }

    @Test
    void testAggregationPrefersPermanentErrorsIndependentlyOfCompletionOrder() {
        List<PartitionResult> responses =
                new ArrayList<>(
                        Arrays.asList(
                                result(Errors.NONE, 123),
                                result(Errors.NOT_LEADER_OR_FOLLOWER, -1),
                                result(Errors.MESSAGE_TOO_LARGE, -1),
                                result(Errors.INVALID_RECORD, -1)));
        assertAggregationForDifferentOrders(responses, Errors.MESSAGE_TOO_LARGE);
    }

    @Test
    void testAggregationChoosesStableTransientErrorAndUnknownSuccessOffset() {
        List<PartitionResult> responses =
                new ArrayList<>(
                        Arrays.asList(
                                result(Errors.NONE, 123),
                                result(Errors.REQUEST_TIMED_OUT, -1),
                                result(Errors.NOT_LEADER_OR_FOLLOWER, -1)));
        assertAggregationForDifferentOrders(responses, Errors.NOT_LEADER_OR_FOLLOWER);
        assertResult(
                PartitionedKafkaProduceBackend.aggregate(
                        5, Arrays.asList(result(Errors.NONE, 123), result(Errors.NONE, 456))),
                Errors.NONE);
        assertResult(
                PartitionedKafkaProduceBackend.aggregate(5, Collections.emptyList()), Errors.NONE);
    }

    @Test
    void testInputEstimateAccountsForRecordHeaderAndRemainingPayloadBytes() {
        Record empty = new Record(0, null, null, Collections.emptyList());
        Record headerOnly =
                new Record(
                        0,
                        null,
                        null,
                        Arrays.asList(
                                new RecordHeader("a", new byte[3]), new RecordHeader("名字", null)));
        ByteBuffer payload = ByteBuffer.wrap(new byte[10]);
        payload.position(2);
        payload.limit(7);
        Record withPayload = new Record(0, payload, payload, Collections.emptyList());
        long emptySize =
                PartitionedKafkaProduceBackend.estimatedInputBytes(
                        Collections.singletonList(empty));
        long headerSize =
                PartitionedKafkaProduceBackend.estimatedInputBytes(
                        Collections.singletonList(headerOnly));
        long payloadSize =
                PartitionedKafkaProduceBackend.estimatedInputBytes(
                        Collections.singletonList(withPayload));
        assertThat(emptySize).isGreaterThan(0);
        assertThat(headerSize).isGreaterThan(emptySize + 3 + 2 * ("a".length() + "名字".length()));
        assertThat(payloadSize).isEqualTo(emptySize + 10);
        assertThat(
                        PartitionedKafkaProduceBackend.estimatedInputBytes(
                                Arrays.asList(empty, headerOnly, withPayload)))
                .isEqualTo(emptySize + headerSize + payloadSize);
        assertThat(PartitionedKafkaProduceBackend.estimatedInputBytes(Collections.emptyList()))
                .isZero();
        assertThat(payload.position()).isEqualTo(2);
        assertThat(payload.limit()).isEqualTo(7);
    }

    @Test
    void testConsecutiveBatchesDispatchInOrderWithinStripe() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<Void> firstPreparing = new CompletableFuture<>();
            CompletableFuture<Void> resumeFirst = new CompletableFuture<>();
            fixture.onResolve =
                    names -> {
                        if (names.contains("101")) {
                            firstPreparing.complete(null);
                            resumeFirst.join();
                        }
                    };
            CompletableFuture<PartitionResult> first = fixture.write(5, "101");
            CompletableFuture<PartitionResult> second;
            CompletableFuture<PartitionResult> otherStripe;
            try {
                firstPreparing.get(10, TimeUnit.SECONDS);
                second = fixture.write(5, "102");
                otherStripe = fixture.write(4, "103");
                NativeWrite independent = fixture.nextRequest();
                assertThat(independent.partitionIds()).containsExactly(103L);
                independent.reply(NONE);
                assertThat(otherStripe.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            } finally {
                resumeFirst.complete(null);
            }
            NativeWrite firstRequest = fixture.nextRequest();
            assertThat(firstRequest.partitionIds()).containsExactly(101L);
            firstRequest.reply(NONE);
            NativeWrite secondRequest = fixture.nextRequest();
            assertThat(secondRequest.partitionIds()).containsExactly(102L);
            secondRequest.reply(NONE);
            assertResult(first.get(10, TimeUnit.SECONDS), Errors.NONE);
            assertResult(second.get(10, TimeUnit.SECONDS), Errors.NONE);
        }
    }

    @Test
    void testLaterBatchCannotOvertakePendingRoutingRetry() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> first = fixture.write(5, "101");
            NativeWrite original = fixture.nextRequest();
            CompletableFuture<PartitionResult> next = fixture.write(5, "102");
            CompletableFuture<PartitionResult> independent = fixture.write(4, "103");
            NativeWrite otherStripe = fixture.nextRequest();
            assertThat(otherStripe.partitionIds()).containsExactly(103L);
            otherStripe.reply(NONE);
            assertThat(independent.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);

            original.reply(NOT_LEADER_OR_FOLLOWER);
            NativeWrite retried = fixture.nextRequest();
            assertThat(retried.partitionIds()).containsExactly(101L);
            retried.reply(NONE);
            assertResult(first.get(10, TimeUnit.SECONDS), Errors.NONE);
            NativeWrite nextBatch = fixture.nextRequest();
            assertThat(nextBatch.partitionIds()).containsExactly(102L);
            nextBatch.reply(NONE);
            assertResult(next.get(10, TimeUnit.SECONDS), Errors.NONE);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testDeadlineInterruptsBlockedEncoderAndDispatchesQueuedSuccessor() throws Exception {
        Configuration conf = new Configuration();
        MemorySize page = MemorySize.parse("128kb");
        conf.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, page);
        conf.set(ConfigOptions.SERVER_BUFFER_PAGE_SIZE, page);
        conf.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, page);
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> first =
                    fixture.writeBefore(
                            System.nanoTime() + TimeUnit.SECONDS.toNanos(5), 5, "101", "102");
            retry(Duration.ofSeconds(5), () -> assertThat(fixture.pool.queued()).isOne());
            CompletableFuture<PartitionResult> successor = fixture.write(5, "103");
            assertResult(first.get(10, TimeUnit.SECONDS), Errors.REQUEST_TIMED_OUT);
            NativeWrite request = fixture.nextRequest();
            assertThat(request.partitionIds()).containsExactly(103L);
            request.reply(NONE);
            assertResult(successor.get(10, TimeUnit.SECONDS), Errors.NONE);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testExpiredQueuedBatchLetsFollowingBatchProceed() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> first = fixture.write(5, "101");
            NativeWrite original = fixture.nextRequest();
            CompletableFuture<PartitionResult> expiring =
                    fixture.writeBefore(System.nanoTime() + TimeUnit.SECONDS.toNanos(1), 5, "102");
            CompletableFuture<PartitionResult> last = fixture.write(5, "103");
            assertResult(expiring.get(10, TimeUnit.SECONDS), Errors.REQUEST_TIMED_OUT);
            original.reply(NONE);
            assertResult(first.get(10, TimeUnit.SECONDS), Errors.NONE);
            NativeWrite following = fixture.nextRequest();
            assertThat(following.partitionIds()).containsExactly(103L);
            following.reply(NONE);
            assertResult(last.get(10, TimeUnit.SECONDS), Errors.NONE);
            assertThat(fixture.history).hasSize(2);
            fixture.assertAllPagesReturned();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartialSuccessRetriesOnlyFailedPartitionAtNewLeader(boolean leaderUnavailable)
            throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite original = fixture.nextRequest();
            assertThat(original.node.id()).isOne();
            assertThat(original.partitionIds()).containsExactly(101L, 102L);
            assertThat(fixture.pool.usedPages()).isEqualTo(2);
            byte[] failedPayload = original.request.getBucketsReqAt(1).getRecords();
            fixture.route("102", 102, 2);
            original.reply(
                    NONE,
                    leaderUnavailable ? LEADER_NOT_AVAILABLE_EXCEPTION : NOT_LEADER_OR_FOLLOWER);

            NativeWrite retried = fixture.nextRequest();
            assertThat(retried.node.id()).isEqualTo(2);
            assertThat(retried.partitionIds()).containsExactly(102L);
            assertThat(retried.request.getBucketsReqAt(0).getRecords()).isEqualTo(failedPayload);
            assertThat(fixture.pool.usedPages()).isOne();
            retried.reply(NONE);
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.NONE);
            assertThat(fixture.history).hasSize(2);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testRetryExhaustionReleasesLastFailedPartition() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            fixture.nextRequest().reply(NONE, NOT_LEADER_OR_FOLLOWER);
            for (int retryIndex = 0; retryIndex < 3; retryIndex++) {
                NativeWrite attempt = fixture.nextRequest();
                assertThat(attempt.partitionIds()).containsExactly(102L);
                assertThat(fixture.pool.usedPages()).isOne();
                attempt.reply(NOT_LEADER_OR_FOLLOWER);
            }
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.NOT_LEADER_OR_FOLLOWER);
            assertThat(fixture.history).hasSize(4);
            fixture.assertAllPagesReturned();
        }
    }

    @ParameterizedTest
    @CsvSource({
        "-1,-1,true",
        "-1,,false",
        "-1,0,false",
        "-1,123,false",
        "1,,true",
        "0,,true",
        "1,123,false"
    })
    void testRoutingErrorRetryRequiresEvidenceOfNoAppend(
            short acks, @Nullable Long baseOffset, boolean expectRetry) throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            fixture.acks = acks;
            CompletableFuture<PartitionResult> result = fixture.write(5, "101");
            NativeWrite original = fixture.nextRequest();
            assertThat(original.request.getAcks()).isEqualTo(acks);
            ProduceLogResponse response = new ProduceLogResponse();
            PbProduceLogRespForBucket error =
                    response.addBucketsResp()
                            .setPartitionId(101)
                            .setBucketId(0)
                            .setErrorCode(NOT_LEADER_OR_FOLLOWER.code());
            if (baseOffset != null) {
                error.setBaseOffset(baseOffset);
            }
            original.response.complete(response);
            // DelayedWrite can lose leadership while waiting for replication after appending.
            // Older servers omit the offset and cannot distinguish that case with acks=-1.
            waitUntil(
                    () -> result.isDone() || fixture.history.size() > 1,
                    Duration.ofSeconds(5),
                    "The routing failure neither completed the write nor dispatched a retry");
            if (expectRetry) {
                NativeWrite retried = fixture.nextRequest();
                assertThat(retried.partitionIds()).containsExactly(101L);
                retried.reply(NONE);
                assertResult(result.get(10, TimeUnit.SECONDS), Errors.NONE);
            } else {
                assertThat(fixture.history)
                        .as("requests for a potentially appended batch")
                        .hasSize(1);
                assertResult(result.get(10, TimeUnit.SECONDS), Errors.NOT_LEADER_OR_FOLLOWER);
            }
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testRetryRejectsRecreatedPhysicalPartition() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite original = fixture.nextRequest();
            fixture.route("102", 202, 2);
            original.reply(NONE, NOT_LEADER_OR_FOLLOWER);
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testTerminalErrorAtOneLeaderFailsWhileAnotherStillOwnsPayload() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            fixture.route("102", 102, 2);
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite first = fixture.nextRequest();
            NativeWrite second = fixture.nextRequest();
            assertThat(first.node).isNotEqualTo(second.node);
            first.reply(org.apache.fluss.rpc.protocol.Errors.PARTITION_NOT_EXISTS);
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.UNKNOWN_TOPIC_OR_PARTITION);
            retry(Duration.ofSeconds(5), () -> assertThat(fixture.pool.usedPages()).isOne());
            assertThat(second.request.getBucketsReqAt(0).getRecords()).isNotEmpty();
            second.reply(NOT_LEADER_OR_FOLLOWER);
            fixture.assertAllPagesReturned();
            assertThat(fixture.history).hasSize(2);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"PARTITION_NOT_EXISTS", "REQUEST_TIME_OUT", "disconnect"})
    void testTerminalFailureSuppressesLocalRetry(String error) throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite original = fixture.nextRequest();
            Errors expected;
            if ("disconnect".equals(error)) {
                original.response.completeExceptionally(new NetworkException("Disconnected"));
                expected = Errors.NETWORK_EXCEPTION;
            } else {
                original.reply(
                        NOT_LEADER_OR_FOLLOWER,
                        org.apache.fluss.rpc.protocol.Errors.valueOf(error));
                expected =
                        "REQUEST_TIME_OUT".equals(error)
                                ? Errors.REQUEST_TIMED_OUT
                                : Errors.UNKNOWN_TOPIC_OR_PARTITION;
            }
            assertResult(result.get(10, TimeUnit.SECONDS), expected);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLateRetryResponseKeepsPayloadUntilNativeRelease(boolean closeBackend)
            throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(closeBackend ? 30 : 5);
            CompletableFuture<PartitionResult> result =
                    fixture.writeBefore(deadline, 5, "101", "102");
            fixture.nextRequest().reply(NONE, NOT_LEADER_OR_FOLLOWER);
            NativeWrite pending = fixture.nextRequest();
            assertThat(pending.partitionIds()).containsExactly(102L);
            byte[] payload = pending.request.getBucketsReqAt(0).getRecords();
            if (closeBackend) {
                fixture.backend.close();
            }
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.REQUEST_TIMED_OUT);
            assertThat(fixture.pool.usedPages()).isOne();
            assertThat(pending.request.getBucketsReqAt(0).getRecords()).isEqualTo(payload);
            pending.reply(NONE);
            fixture.assertAllPagesReturned();
            assertThat(fixture.history).hasSize(2);
        }
    }

    private static void assertAggregationForDifferentOrders(
            List<PartitionResult> responses, Errors expected) {
        for (int index = 0; index < responses.size(); index++) {
            Collections.rotate(responses, 1);
            assertResult(PartitionedKafkaProduceBackend.aggregate(5, responses), expected);
            Collections.reverse(responses);
            assertResult(PartitionedKafkaProduceBackend.aggregate(5, responses), expected);
        }
    }

    private static void assertResult(PartitionResult result, Errors error) {
        assertThat(result.partitionId()).isEqualTo(5);
        assertThat(result.error()).isEqualTo(error);
        assertThat(result.baseOffset()).isEqualTo(-1L);
    }

    @Test
    void testInitialMissingLeaderRetriesLocallyAndSucceeds() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            // Attempt 0 has no leader for partition 101; retry refreshes and discovers leader 2.
            BucketMetadata noLeader = new BucketMetadata(0, null, 0, Collections.singletonList(1));
            fixture.routes.put(
                    "101",
                    new PartitionMetadata(
                            fixture.table.getTableId(),
                            "101",
                            101L,
                            Collections.singletonList(noLeader),
                            1));
            AtomicInteger resolves = new AtomicInteger();
            fixture.onResolve =
                    names -> {
                        if (resolves.incrementAndGet() >= 2) {
                            fixture.route("101", 101L, 2);
                        }
                    };
            CompletableFuture<PartitionResult> result = fixture.write(0, "101");
            NativeWrite write = fixture.nextRequest();
            assertThat(write.node.id()).isEqualTo(2);
            assertThat(write.partitionIds()).containsExactly(101L);
            write.reply(NONE);
            assertThat(result.get(5, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            assertThat(resolves.get()).isGreaterThanOrEqualTo(2);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testRetryStopsImmediatelyWhenBucketCountChanges() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            AtomicInteger resolves = new AtomicInteger();
            fixture.onResolve =
                    names -> {
                        if (resolves.incrementAndGet() == 2) {
                            BucketMetadata b0 =
                                    new BucketMetadata(0, 2, 1, Collections.singletonList(2));
                            BucketMetadata b1 =
                                    new BucketMetadata(1, 2, 1, Collections.singletonList(2));
                            fixture.routes.put(
                                    "101",
                                    new PartitionMetadata(
                                            fixture.table.getTableId(),
                                            "101",
                                            101L,
                                            Arrays.asList(b0, b1),
                                            2));
                        }
                    };
            CompletableFuture<PartitionResult> result = fixture.write(0, "101");
            fixture.nextRequest().reply(NOT_LEADER_OR_FOLLOWER);
            PartitionResult outcome = result.get(5, TimeUnit.SECONDS);
            assertThat(outcome.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(resolves.get()).isEqualTo(2);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testRetryShortCircuitsWhenDeadlineCannotFitBackoff() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            long tightDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(40);
            CompletableFuture<PartitionResult> result =
                    fixture.writeBefore(tightDeadline, 0, "101");
            fixture.nextRequest().reply(NOT_LEADER_OR_FOLLOWER);
            PartitionResult outcome = result.get(5, TimeUnit.SECONDS);
            assertThat(outcome.error()).isEqualTo(Errors.REQUEST_TIMED_OUT);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    @Test
    void testRetryFailsWhenTableDisappearsBeforeRedispatch() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            AtomicInteger verifications = new AtomicInteger();
            fixture.onVerify =
                    () -> {
                        if (verifications.incrementAndGet() >= 2) {
                            throw new TableNotExistException("Table dropped during retry.");
                        }
                    };
            CompletableFuture<PartitionResult> result = fixture.write(0, "101");
            fixture.nextRequest().reply(NOT_LEADER_OR_FOLLOWER);
            PartitionResult outcome = result.get(5, TimeUnit.SECONDS);
            assertThat(outcome.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
        }
    }

    private static PartitionResult result(Errors error, long offset) {
        return new PartitionResult(5, error, offset, error.name());
    }

    private static Set<TableBucket> targets() {
        return new HashSet<>(
                Arrays.asList(new TableBucket(42, 101L, 1), new TableBucket(42, 102L, 1)));
    }

    private static void addResponse(
            ProduceLogResponse response,
            long partitionId,
            int bucket,
            org.apache.fluss.rpc.protocol.Errors error) {
        response.addBucketsResp()
                .setPartitionId(partitionId)
                .setBucketId(bucket)
                .setErrorCode(error.code())
                .setErrorMessage(error.name())
                .setBaseOffset(error == NONE ? 123L : -1L);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static final class NativeWrite {
        private final ServerNode node;
        private final ProduceLogRequest request;
        private final CompletableFuture<ApiMessage> response = new CompletableFuture<>();

        private NativeWrite(ServerNode node, ProduceLogRequest request) {
            this.node = node;
            this.request = request;
        }

        private List<Long> partitionIds() {
            List<Long> partitions = new ArrayList<>();
            for (PbProduceLogReqForBucket bucket : request.getBucketsReqsList()) {
                partitions.add(bucket.getPartitionId());
            }
            return partitions;
        }

        private void reply(org.apache.fluss.rpc.protocol.Errors... errors) {
            assertThat(request.getBucketsReqsCount()).isEqualTo(errors.length);
            ProduceLogResponse reply = new ProduceLogResponse();
            for (int i = 0; i < errors.length; i++) {
                PbProduceLogReqForBucket bucket = request.getBucketsReqAt(i);
                addResponse(reply, bucket.getPartitionId(), bucket.getBucketId(), errors[i]);
            }
            response.complete(reply);
        }
    }

    /** Runs real encoding and forwarding with controllable routing and native completions. */
    private static final class WriteFixture
            implements RpcClient, PartitionedKafkaProduceBackend.Routing {
        private final TablePath path = TablePath.of("db", "partitioned");
        private final TableInfo table;
        private final BufferAllocator allocator = BufferAllocatorUtil.createBufferAllocator(null);
        private final LazyMemorySegmentPool pool;
        private final InternalLogWriteClient forwarding;
        private final PartitionedKafkaProduceBackend backend;
        private final BlockingQueue<NativeWrite> requests = new LinkedBlockingQueue<>();
        private final List<NativeWrite> history = new CopyOnWriteArrayList<>();

        private final Map<String, PartitionMetadata> routes = new ConcurrentHashMap<>();
        private Consumer<Collection<String>> onResolve = ignored -> {};
        private Runnable onVerify = () -> {};
        private short acks = 1;

        private WriteFixture() {
            this(new Configuration());
        }

        private WriteFixture(Configuration conf) {
            conf.set(PartitionedWriteOptions.PREPARATION_THREADS, 2);
            conf.set(PartitionedWriteOptions.MAX_DECODED_BYTES, MemorySize.ofMebiBytes(1));
            conf.set(PartitionedWriteOptions.MAX_OUTPUT_BYTES, MemorySize.ofMebiBytes(1));
            pool = LazyMemorySegmentPool.createServerBufferPool(conf);
            TableDescriptor descriptor =
                    TableDescriptor.builder()
                            .schema(Schema.newBuilder().column("p", DataTypes.STRING()).build())
                            .partitionedBy("p")
                            .distributedBy(6)
                            .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                            .build();
            table = TableInfo.of(path, 42, 1, descriptor, null, 1L, 1L);
            route("101", 101, 1);
            route("102", 102, 1);
            route("103", 103, 1);
            forwarding = new InternalLogWriteClient(this, new InternalLogWriteConfig(conf));
            backend =
                    new PartitionedKafkaProduceBackend(
                            conf,
                            new KafkaPartitionedLogEncoder(allocator, pool),
                            this,
                            () -> forwarding);
        }

        private void route(String name, long partitionId, int leader) {
            BucketMetadata bucket =
                    new BucketMetadata(0, leader, 0, Collections.singletonList(leader));
            routes.put(
                    name,
                    new PartitionMetadata(
                            table.getTableId(),
                            name,
                            partitionId,
                            Collections.singletonList(bucket),
                            1));
        }

        private CompletableFuture<PartitionResult> write(
                int logicalPartition, String... partitions) {
            return writeBefore(
                    System.nanoTime() + TimeUnit.SECONDS.toNanos(30), logicalPartition, partitions);
        }

        private CompletableFuture<PartitionResult> writeBefore(
                long deadline, int logicalPartition, String... partitions) {
            List<Record> records = new ArrayList<>();
            for (String partition : partitions) {
                String json = "{\"p\":\"" + partition + "\"}";
                records.add(
                        new Record(
                                0L,
                                null,
                                ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)),
                                Collections.emptyList()));
            }
            return backend.write(
                    path,
                    table.getTableId(),
                    new PartitionWrite(logicalPartition, records),
                    acks,
                    deadline);
        }

        private NativeWrite nextRequest() throws InterruptedException {
            NativeWrite request = requests.poll(10, TimeUnit.SECONDS);
            assertThat(request).as("next native Produce request").isNotNull();
            return request;
        }

        private void assertAllPagesReturned() {
            retry(Duration.ofSeconds(5), () -> assertThat(pool.usedPages()).isZero());
        }

        @Override
        public TableInfo resolveTable(TablePath requested) {
            assertThat(requested).isEqualTo(path);
            return table;
        }

        @Override
        public Map<String, PartitionMetadata> resolvePartitions(
                TablePath requested, Collection<String> names) {
            onResolve.accept(names);
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            for (String name : names) {
                resolved.put(name, routes.get(name));
            }
            return resolved;
        }

        @Override
        public void verifyTable(TablePath requested, long tableId) {
            onVerify.run();
            assertThat(resolveTable(requested).getTableId()).isEqualTo(tableId);
        }

        @Override
        public ServerNode resolveNode(int leaderId) {
            return new ServerNode(leaderId, "localhost", 9000 + leaderId, ServerType.TABLET_SERVER);
        }

        @Override
        public CompletableFuture<ApiMessage> sendRequest(
                ServerNode node, ApiKeys apiKey, ApiMessage message) {
            assertThat(apiKey).isEqualTo(ApiKeys.PRODUCE_LOG);
            NativeWrite pending = new NativeWrite(node, (ProduceLogRequest) message);
            history.add(pending);
            requests.add(pending);
            return pending.response;
        }

        @Override
        public boolean connect(ServerNode node) {
            return true;
        }

        @Override
        public boolean isReady(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<Void> disconnect(ServerNode node) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> disconnect(String serverUid) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() throws Exception {
            backend.close();
            forwarding.stop();
            for (NativeWrite nativeWrite : history) {
                nativeWrite.response.completeExceptionally(
                        new NetworkException("Closing test transport"));
            }
            IOUtils.closeAll(forwarding, allocator, pool);
        }
    }
}
