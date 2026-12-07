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

import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.transcode.KafkaRecordEncodingException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.ProduceLogResponse;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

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
        PartitionResult result =
                PartitionedKafkaProduceBackend.validateResponse(5, 42, expected, response);
        assertResult(result, Errors.NONE);
        assertThat(expected).hasSize(2);
    }

    @Test
    void testNativeSuccessMayOmitErrorCodeAndPhysicalOffsetsRemainUnknown() {
        ProduceLogResponse response = new ProduceLogResponse();
        response.addBucketsResp().setPartitionId(101).setBucketId(1).setBaseOffset(123L);
        response.addBucketsResp().setPartitionId(102).setBucketId(1).setBaseOffset(456L);
        assertThat(response.getBucketsRespsList())
                .allSatisfy(bucket -> assertThat(bucket.hasErrorCode()).isFalse());
        assertResult(
                PartitionedKafkaProduceBackend.validateResponse(5, 42, targets(), response),
                Errors.NONE);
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
        assertResult(
                PartitionedKafkaProduceBackend.validateResponse(5, 42, targets(), response),
                Errors.UNKNOWN_SERVER_ERROR);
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
            PartitionResult result =
                    PartitionedKafkaProduceBackend.validateResponse(5, 42, targets(), response);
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
                .setBaseOffset(123L);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
