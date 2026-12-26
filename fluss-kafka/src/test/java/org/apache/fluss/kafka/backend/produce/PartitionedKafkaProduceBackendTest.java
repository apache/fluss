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

import org.apache.fluss.client.table.BucketCalculator;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.kafka.KafkaServerTestBase;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.transcode.KafkaPartitionedRecordConverter;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.MessageCodec;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.fluss.config.ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES;
import static org.apache.fluss.config.ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_OUTPUT_BYTES;
import static org.apache.fluss.config.ConfigOptions.KAFKA_PARTITIONED_WRITE_MAX_TARGETS;
import static org.apache.fluss.rpc.protocol.Errors.LEADER_NOT_AVAILABLE_EXCEPTION;
import static org.apache.fluss.rpc.protocol.Errors.NONE;
import static org.apache.fluss.rpc.protocol.Errors.NOT_LEADER_OR_FOLLOWER;
import static org.apache.fluss.rpc.protocol.Errors.RECORD_TOO_LARGE_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Tests synchronous preparation, native request admission and partition result aggregation. */
class PartitionedKafkaProduceBackendTest {
    private static final TablePath PATH = TablePath.of("db", "partitioned");
    private static final int TIMEOUT_MS = 1742;

    @Test
    void testRoutedWriteRejectsRecreatedTable() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            KafkaProduceCommand command =
                    command(fixture.metadata, partition(0, "101"), partition(1, "102"));
            fixture.table = table(43);

            KafkaProduceResult result = fixture.backend.write(command).get(10, TimeUnit.SECONDS);
            assertThat(result.topics().get(0).partitions())
                    .extracting(PartitionResult::partitionId, PartitionResult::error)
                    .containsExactly(
                            tuple(0, Errors.UNKNOWN_TOPIC_OR_PARTITION),
                            tuple(1, Errors.UNKNOWN_TOPIC_OR_PARTITION));
            assertThat(fixture.tableLookups).isOne();
            assertThat(fixture.requests).isEmpty();
        }
    }

    @Test
    void testCacheMissRefreshesOnlyMissingFlussPartitionsBeforeDispatch() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            PartitionResult result = fixture.write("105", "101", "106").get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(fixture.requests).isEmpty();
            assertThat(fixture.refreshes)
                    .containsExactlyInAnyOrder(
                            PhysicalTablePath.of(PATH, "105"), PhysicalTablePath.of(PATH, "106"));
        }
    }

    @Test
    void testPartialFanoutReturnsRoutingErrorWithoutRetry() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<PartitionResult> result = fixture.write("101", "102", "103");
            assertThat(fixture.requests).hasSize(2);
            NativeWrite first = fixture.forLeader(1);
            assertThat(first.request.getBucketsReqsList())
                    .extracting(PbProduceLogReqForBucket::getPartitionId)
                    .containsExactlyInAnyOrder(101L, 103L);
            assertThat(first.request.getTimeoutMs()).isEqualTo(TIMEOUT_MS);
            assertThat(first.request.getAcks()).isEqualTo((short) -1);
            first.reply(NONE);
            assertThat(result).isNotDone();

            NativeWrite second = fixture.forLeader(2);
            assertThat(second.request.getBucketsReqsList())
                    .extracting(PbProduceLogReqForBucket::getPartitionId)
                    .containsExactly(102L);
            second.reply(NOT_LEADER_OR_FOLLOWER);
            PartitionResult failure = result.get(10, TimeUnit.SECONDS);
            assertThat(failure.error()).isEqualTo(Errors.NOT_LEADER_OR_FOLLOWER);
            assertThat(failure.baseOffset()).isEqualTo(-1L);
            assertThat(fixture.refreshes).containsExactly(PhysicalTablePath.of(PATH, "102"));
            assertThat(fixture.requests).hasSize(2);
        }
    }

    @Test
    void testIncompletePartitionMetadataRejectsBatchBeforeDispatch() throws Exception {
        Configuration conf =
                new Configuration()
                        .set(KAFKA_PARTITIONED_WRITE_MAX_OUTPUT_BYTES, new MemorySize(1));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            fixture.setPartition("102", 2, null);
            PartitionResult missingBuckets = fixture.write("101", "102").get(10, TimeUnit.SECONDS);
            assertThat(missingBuckets.error()).isEqualTo(Errors.LEADER_NOT_AVAILABLE);
            assertThat(missingBuckets.errorMessage())
                    .contains("actual bucket count for partition '102'");
            assertThat(fixture.requests).isEmpty();
        }
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            fixture.setPartition("102", null, 1);
            assertThat(fixture.write("101", "102").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.LEADER_NOT_AVAILABLE);
            assertThat(fixture.refreshes).containsExactly(PhysicalTablePath.of(PATH, "102"));
            assertThat(fixture.requests).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testTerminalErrorTakesPrecedenceOverEarlierRetriableFailure(boolean transportFailure)
            throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<PartitionResult> result = fixture.write("101", "102");
            NativeWrite first = fixture.forLeader(1);
            if (transportFailure) {
                first.response.completeExceptionally(new NetworkException("disconnected"));
            } else {
                first.reply(LEADER_NOT_AVAILABLE_EXCEPTION);
            }
            assertThat(result).isNotDone();
            fixture.forLeader(2).reply(RECORD_TOO_LARGE_EXCEPTION);
            assertThat(result.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.MESSAGE_TOO_LARGE);
            if (transportFailure) {
                assertThat(fixture.refreshes).isEmpty();
            } else {
                assertThat(fixture.refreshes).containsExactly(PhysicalTablePath.of(PATH, "101"));
            }
            assertThat(fixture.requests).hasSize(2);
        }
    }

    @ParameterizedTest
    @MethodSource("malformedResponsePartitions")
    void testMalformedNativeResponseFailsPartition(List<Long> partitionIds) throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<PartitionResult> result = fixture.write("101");
            ProduceLogResponse response = new ProduceLogResponse();
            for (long partitionId : partitionIds) {
                response.addBucketsResp().setPartitionId(partitionId).setBucketId(0);
            }
            fixture.forLeader(1).response.complete(response);
            assertThat(result.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.UNKNOWN_SERVER_ERROR);
        }
    }

    private static Stream<List<Long>> malformedResponsePartitions() {
        return Stream.of(
                Collections.emptyList(),
                Arrays.asList(101L, 101L),
                Collections.singletonList(102L));
    }

    @Test
    void testResolvesTableOnceForThreeKafkaPartitions() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<KafkaProduceResult> result =
                    fixture.backend.write(
                            command(
                                    fixture.metadata,
                                    partition(2, "101"),
                                    partition(0, "102"),
                                    partition(1, "103")));
            assertThat(fixture.tableLookups).isOne();
            assertThat(fixture.requests).hasSize(3);
            for (int i = fixture.requests.size() - 1; i >= 0; i--) {
                fixture.requests.get(i).reply(NONE);
            }
            assertThat(result.get(10, TimeUnit.SECONDS).topics().get(0).partitions())
                    .extracting(
                            PartitionResult::partitionId,
                            PartitionResult::error,
                            PartitionResult::baseOffset)
                    .containsExactly(
                            tuple(2, Errors.NONE, -1L),
                            tuple(0, Errors.NONE, -1L),
                            tuple(1, Errors.NONE, -1L));
        }
    }

    @Test
    void testDistinctBucketsRetainTheirBatchesWithOnePooledPage() throws Exception {
        Configuration conf =
                new Configuration()
                        .set(KAFKA_PARTITIONED_WRITE_MAX_TARGETS, 2)
                        .set(
                                ConfigOptions.SERVER_BUFFER_MEMORY_SIZE,
                                ConfigOptions.SERVER_BUFFER_PAGE_SIZE.defaultValue())
                        .set(ConfigOptions.SERVER_BUFFER_POOL_WAIT_TIMEOUT, Duration.ZERO);
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> result = fixture.write("101", "102", "101");
            assertThat(fixture.pool.usedPages()).isZero();
            assertThat(fixture.requests)
                    .extracting(write -> write.request.getTableId())
                    .containsOnly(42L);
            assertThat(fixture.requests)
                    .flatExtracting(write -> write.request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            bucket ->
                                    MemoryLogRecords.pointToBytes(bucket.getRecords())
                                            .batchIterator()
                                            .next()
                                            .getRecordCount())
                    .containsExactlyInAnyOrder(tuple(101L, 0, 2), tuple(102L, 0, 1));
            fixture.requests.forEach(write -> write.reply(NONE));
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testArrowEncodingRejectsSecondPageAndReturnsFirst(int budgetPages) throws Exception {
        // The header fits in one page. Arrow serialization needs a second page.
        MemorySize page = new MemorySize(64);
        Configuration conf =
                new Configuration()
                        .set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, page)
                        .set(ConfigOptions.SERVER_BUFFER_PAGE_SIZE, page)
                        .set(ConfigOptions.SERVER_BUFFER_POOL_WAIT_TIMEOUT, Duration.ZERO)
                        .set(
                                KAFKA_PARTITIONED_WRITE_MAX_OUTPUT_BYTES,
                                new MemorySize(budgetPages * page.getBytes()));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            PartitionResult result = fixture.write("101").get(10, TimeUnit.SECONDS);
            assertThat(result.error())
                    .isEqualTo(
                            budgetPages == 1 ? Errors.MESSAGE_TOO_LARGE : Errors.REQUEST_TIMED_OUT);
            assertThat(fixture.pool.usedPages()).isZero();
            assertThat(fixture.requests).isEmpty();
        }
    }

    @ParameterizedTest
    @MethodSource("writeLimits")
    void testOversizedBatchRejectedBeforeDispatch(Configuration conf, String expectedMessage)
            throws Exception {
        try (WriteFixture fixture = new WriteFixture(conf)) {
            // The first leader has one bucket. The second leader has two.
            PartitionResult result = fixture.write("101", "102", "104").get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.MESSAGE_TOO_LARGE);
            assertThat(result.errorMessage()).contains(expectedMessage);
            assertThat(fixture.requests).isEmpty();
            assertThat(fixture.pool.usedPages()).isZero();

            CompletableFuture<PartitionResult> oneBucket = fixture.write("101");
            fixture.forLeader(1).reply(NONE);
            assertThat(oneBucket.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    private static Stream<Arguments> writeLimits() throws Exception {
        ProduceLogRequest request = oneBucketRequest();
        MemorySize page = ConfigOptions.SERVER_BUFFER_PAGE_SIZE.defaultValue();
        MemorySize frame = new MemorySize(frameBytes(request));
        return Stream.of(
                Arguments.of(
                        new Configuration().set(KAFKA_PARTITIONED_WRITE_MAX_TARGETS, 2),
                        "physical write targets"),
                Arguments.of(
                        new Configuration().set(KAFKA_PARTITIONED_WRITE_MAX_OUTPUT_BYTES, page),
                        "output exceeds"),
                Arguments.of(
                        new Configuration().set(ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE, frame),
                        "frame exceeds"),
                Arguments.of(
                        new Configuration().set(KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES, frame),
                        "frame exceeds"));
    }

    @Test
    void testFrameSizeRejectsPositiveIntegerWraparound() {
        MemorySegment page = MemorySegment.wrap(new byte[1024 * 1024]);
        MemorySegmentBytesView records = new MemorySegmentBytesView(page, 0, page.size());
        ProduceLogRequest request =
                new ProduceLogRequest().setTableId(42).setAcks(1).setTimeoutMs(TIMEOUT_MS);
        // Four GiB of logical payload shares one page. The protobuf's 32-bit total wraps positive.
        for (int i = 0; i < 4096; i++) {
            request.addBucketsReq().setBucketId(i).setRecordsBytesView(records);
        }
        assertThatThrownBy(() -> KafkaLogForwarder.estimatedFrameBytes(request))
                .isInstanceOf(RecordTooLargeException.class);
    }

    @Test
    void testConcurrentSendsToOneLeaderShareOnlyTheByteBudget() throws Exception {
        ProduceLogRequest request =
                new ProduceLogRequest().setTableId(42).setAcks(1).setTimeoutMs(TIMEOUT_MS);
        long frameBytes = KafkaLogForwarder.estimatedFrameBytes(request);
        int capacity = 20;
        Configuration conf = new Configuration();
        conf.set(KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES, new MemorySize(capacity * frameBytes));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            ServerNode node = fixture.resolveNode(1);
            IntStream.range(0, 32)
                    .parallel()
                    .forEach(
                            i -> {
                                try {
                                    fixture.forwarder.reserve(frameBytes);
                                } catch (RejectedExecutionException exhausted) {
                                    return;
                                }
                                fixture.forwarder.sendReserved(node, request, frameBytes);
                            });
            assertThat(fixture.requests).hasSize(capacity);
            assertThatThrownBy(() -> fixture.forwarder.reserve(1))
                    .isInstanceOf(RejectedExecutionException.class);
            fixture.requests.forEach(write -> write.reply(NONE));
            fixture.forwarder.reserve(capacity * frameBytes);
            fixture.forwarder.release(capacity * frameBytes);
        }
    }

    @Test
    void testInsufficientBudgetRejectsWholeBatchBeforeAnyLeaderReceivesIt() throws Exception {
        Configuration conf =
                new Configuration()
                        .set(
                                KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES,
                                new MemorySize(2 * frameBytes(oneBucketRequest())));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> pending = fixture.write("101");
            CompletableFuture<PartitionResult> rejected = fixture.write("101", "102");
            assertThat(fixture.requests).hasSize(1);
            assertThat(rejected.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            fixture.forLeader(1).reply(NONE);
            assertThat(pending.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);

            CompletableFuture<PartitionResult> retry = fixture.write("101", "102");
            assertThat(fixture.requests).hasSize(3);
            fixture.requests.subList(1, 3).forEach(write -> write.reply(NONE));
            assertThat(retry.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Test
    void testInflightByteBudgetAdmissionReleaseAndClose() throws Exception {
        Configuration conf = new Configuration();
        conf.set(
                KAFKA_PARTITIONED_WRITE_MAX_INFLIGHT_BYTES,
                new MemorySize(2 * frameBytes(oneBucketRequest())));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            // Synchronous send failure immediately returns its reserved bytes.
            fixture.failSend = true;
            assertThat(fixture.write("101").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.NETWORK_EXCEPTION);
            fixture.failSend = false;

            // Two leader writes fill the shared byte budget; a third is rejected.
            CompletableFuture<PartitionResult> fanout = fixture.write("101", "102");
            assertThat(fixture.requests).hasSize(2);
            assertThat(fixture.write("101").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);

            // Transport failure on leader 1 releases its half while leader 2 remains in flight.
            NativeWrite leader2 = fixture.forLeader(2);
            fixture.forLeader(1)
                    .response
                    .completeExceptionally(new NetworkException("disconnected"));
            assertThat(fanout).isNotDone();

            // Freed bytes allow another write; closing still lets pending RPCs complete.
            CompletableFuture<PartitionResult> replacement = fixture.write("101");
            assertThat(fixture.requests).hasSize(3);
            fixture.forwarder.close();
            assertThat(fixture.write("102").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            fixture.requests.get(2).reply(NONE);
            assertThat(replacement.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            leader2.reply(NONE);
            assertThat(fanout.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.NETWORK_EXCEPTION);
        }
    }

    @Test
    void testBucketKeyRoutesSingleIngressPartitionAcrossMultipleBucketsAndLeaders()
            throws Exception {
        TableInfo bucketed = bucketedTable(42, 3, null, "k");
        int[] keysForBucket = findKeysForBuckets(bucketed, 3);
        try (WriteFixture fixture = new WriteFixture(new Configuration(), bucketed)) {
            // Partition 101 has 3 buckets: bucket 0 -> leader 1, bucket 1 -> leader 2,
            // bucket 2 -> leader 1.
            fixture.setPartitionBuckets("101", 1, 2, 1);
            CompletableFuture<PartitionResult> result =
                    fixture.writePartition(
                            2,
                            jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[0] + "}"),
                            jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[1] + "}"),
                            jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[2] + "}"),
                            jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[0] + "}"));
            assertThat(fixture.requests).hasSize(2);
            NativeWrite leader1 = fixture.forLeader(1);
            assertThat(leader1.request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount,
                            bucket ->
                                    MemoryLogRecords.pointToBytes(bucket.getRecords())
                                            .batchIterator()
                                            .next()
                                            .getRecordCount())
                    .containsExactlyInAnyOrder(tuple(101L, 0, 3, 2), tuple(101L, 2, 3, 1));
            NativeWrite leader2 = fixture.forLeader(2);
            assertThat(leader2.request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount,
                            bucket ->
                                    MemoryLogRecords.pointToBytes(bucket.getRecords())
                                            .batchIterator()
                                            .next()
                                            .getRecordCount())
                    .containsExactly(tuple(101L, 1, 3, 1));
            leader1.reply(NONE);
            leader2.reply(NONE);
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Test
    void testBucketKeyRespectsPerPartitionBucketCountAfterRescaling() throws Exception {
        TableInfo bucketed = bucketedTable(42, 3, null, "k");
        int[] keysForBucket = findKeysForBuckets(bucketed, 3);
        try (WriteFixture fixture = new WriteFixture(new Configuration(), bucketed)) {
            // Partition 101 was created with 1 bucket; partition 102 was created with 3 buckets.
            fixture.setPartitionBuckets("101", 1);
            fixture.setPartitionBuckets("102", 2, 2, 2);
            CompletableFuture<PartitionResult> result =
                    fixture.writePartition(
                            0,
                            jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[2] + "}"),
                            jsonRecord("{\"p\":\"102\",\"k\":" + keysForBucket[2] + "}"),
                            jsonRecord("{\"p\":\"102\",\"k\":" + keysForBucket[1] + "}"));
            assertThat(fixture.requests).hasSize(2);
            assertThat(fixture.forLeader(1).request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount)
                    .containsExactly(tuple(101L, 0, 1));
            assertThat(fixture.forLeader(2).request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount)
                    .containsExactlyInAnyOrder(tuple(102L, 2, 3), tuple(102L, 1, 3));
            fixture.requests.forEach(write -> write.reply(NONE));
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Test
    void testBucketKeyTargetLimitRejectsFanoutAcrossBucketsBeforeDispatch() throws Exception {
        TableInfo bucketed = bucketedTable(42, 3, null, "k");
        int[] keysForBucket = findKeysForBuckets(bucketed, 3);
        Configuration conf = new Configuration().set(KAFKA_PARTITIONED_WRITE_MAX_TARGETS, 2);
        try (WriteFixture fixture = new WriteFixture(conf, bucketed)) {
            fixture.setPartitionBuckets("101", 1, 2, 1);
            PartitionResult result =
                    fixture.writePartition(
                                    0,
                                    jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[0] + "}"),
                                    jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[1] + "}"),
                                    jsonRecord("{\"p\":\"101\",\"k\":" + keysForBucket[2] + "}"))
                            .get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.MESSAGE_TOO_LARGE);
            assertThat(result.errorMessage()).contains("physical write targets");
            assertThat(fixture.requests).isEmpty();
            assertThat(fixture.pool.usedPages()).isZero();
        }
    }

    @Test
    void testNullBucketKeyRejectsBatchBeforePartitionLookupForDefaultFormat() throws Exception {
        TableInfo bucketed = bucketedTable(42, 3, null, "k");
        try (WriteFixture fixture = new WriteFixture(new Configuration(), bucketed)) {
            PartitionResult result =
                    fixture.writePartition(
                                    0,
                                    jsonRecord("{\"p\":\"999\",\"k\":1}"),
                                    jsonRecord("{\"p\":\"101\",\"k\":null}"))
                            .get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.INVALID_RECORD);
            assertThat(result.errorMessage()).contains("Invalid bucket key fields");
            assertThat(fixture.requests).isEmpty();
            assertThat(fixture.refreshes).isEmpty();
        }
    }

    @ParameterizedTest
    @MethodSource("lakeFormatsForBucketKey")
    void testBucketKeyMatchesBucketCalculatorAcrossLakeFormats(
            @Nullable DataLakeFormat lakeFormat, boolean allowsNullBucketKey) throws Exception {
        TableInfo bucketed = bucketedTable(42, 4, lakeFormat, "k");
        BucketCalculator calculator = BucketCalculator.forAppendRow(bucketed);
        int expectedFor42 =
                calculator.getBucketId(
                        calculator.encodeKey(GenericRow.of(BinaryString.fromString("101"), 42)), 4);
        try (WriteFixture fixture = new WriteFixture(new Configuration(), bucketed)) {
            fixture.setPartitionBuckets("101", 1, 1, 1, 1);
            CompletableFuture<PartitionResult> nonNull =
                    fixture.writePartition(0, jsonRecord("{\"p\":\"101\",\"k\":42}"));
            assertThat(fixture.requests).hasSize(1);
            assertThat(fixture.requests.get(0).request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount)
                    .containsExactly(tuple(101L, expectedFor42, 4));
            fixture.requests.get(0).reply(NONE);
            assertThat(nonNull.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);

            CompletableFuture<PartitionResult> nullResult =
                    fixture.writePartition(0, jsonRecord("{\"p\":\"101\",\"k\":null}"));
            if (allowsNullBucketKey) {
                int expectedForNull =
                        calculator.getBucketId(
                                calculator.encodeKey(
                                        GenericRow.of(BinaryString.fromString("101"), null)),
                                4);
                assertThat(fixture.requests).hasSize(2);
                assertThat(fixture.requests.get(1).request.getBucketsReqsList())
                        .extracting(PbProduceLogReqForBucket::getBucketId)
                        .containsExactly(expectedForNull);
                fixture.requests.get(1).reply(NONE);
                assertThat(nullResult.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            } else {
                assertThat(nullResult.get(10, TimeUnit.SECONDS).error())
                        .isEqualTo(Errors.INVALID_RECORD);
                assertThat(fixture.requests).hasSize(1);
            }
        }
    }

    private static Stream<Arguments> lakeFormatsForBucketKey() {
        return Stream.of(
                Arguments.of(null, false),
                Arguments.of(DataLakeFormat.PAIMON, true),
                Arguments.of(DataLakeFormat.ICEBERG, false),
                Arguments.of(DataLakeFormat.HUDI, true));
    }

    @Test
    void testCompositeAndKafkaKeyBucketRoutingMatchesBucketCalculator() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("_kafka_key", DataTypes.BYTES())
                                        .column("_kafka_value", DataTypes.STRING())
                                        .column("p", DataTypes.STRING().copy(false))
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(4, "_kafka_key")
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE,
                                KafkaValueConversionType.STRING)
                        .property("table.kafka.partition.p.value", "_kafka_value")
                        .build();
        TableInfo tableInfo = TableInfo.of(PATH, 42L, 1, descriptor, null, 1L, 1L);
        BucketCalculator calculator = BucketCalculator.forAppendRow(tableInfo);
        byte[] keyBytes = "order-99".getBytes(StandardCharsets.UTF_8);
        int expectedBucket =
                calculator.getBucketId(
                        calculator.encodeKey(
                                GenericRow.of(
                                        keyBytes,
                                        BinaryString.fromString("101"),
                                        BinaryString.fromString("101"))),
                        4);
        try (WriteFixture fixture = new WriteFixture(new Configuration(), tableInfo)) {
            fixture.setPartitionBuckets("101", 1, 1, 1, 1);
            Record record =
                    new Record(
                            0L,
                            ByteBuffer.wrap(keyBytes),
                            ByteBuffer.wrap("101".getBytes(StandardCharsets.UTF_8)),
                            Collections.emptyList());
            CompletableFuture<PartitionResult> result = fixture.writePartition(0, record);
            assertThat(fixture.requests).hasSize(1);
            assertThat(fixture.requests.get(0).request.getBucketsReqsList())
                    .extracting(
                            PbProduceLogReqForBucket::getPartitionId,
                            PbProduceLogReqForBucket::getBucketId,
                            PbProduceLogReqForBucket::getRoutingBucketCount)
                    .containsExactly(tuple(101L, expectedBucket, 4));
            fixture.requests.get(0).reply(NONE);
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Nested
    class TabletRoutingTest extends KafkaServerTestBase {
        @Test
        void testMissingTableDuringPartitionResolutionReachesProducer() throws Exception {
            serverMetadataCache =
                    new TabletServerMetadataCache(null) {
                        @Override
                        public Map<PhysicalTablePath, PartitionMetadata> getPartitionsMetadata(
                                Collection<PhysicalTablePath> paths) {
                            throw new TableNotExistException(
                                    "Table disappeared during partition lookup");
                        }
                    };
            serverMetadataCache.updateTableMetadata(
                    new TableMetadata(table(42), Collections.emptyList()));
            try (PartitionedKafkaProduceBackend backend =
                    new PartitionedKafkaProduceBackend(createTabletService(), conf)) {
                PartitionResult result =
                        backend.write(command(serverMetadataCache, partition(0, "101")))
                                .get(10, TimeUnit.SECONDS)
                                .topics()
                                .get(0)
                                .partitions()
                                .get(0);
                assertThat(result.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
                assertThat(result.errorMessage())
                        .contains("Table disappeared during partition lookup");
            }
        }
    }

    private static ProduceLogRequest oneBucketRequest() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<PartitionResult> result = fixture.write("101");
            NativeWrite pending = fixture.forLeader(1);
            pending.reply(NONE);
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            return pending.request;
        }
    }

    private static long frameBytes(ProduceLogRequest request) {
        return Integer.BYTES + MessageCodec.REQUEST_HEADER_LENGTH + (long) request.totalSize();
    }

    private static TableInfo table(long tableId) {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("p", DataTypes.STRING()).build())
                        .partitionedBy("p")
                        .distributedBy(3)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .build();
        return TableInfo.of(PATH, tableId, 1, descriptor, null, 1L, 1L);
    }

    private static TableInfo bucketedTable(
            long tableId,
            int numBuckets,
            @Nullable DataLakeFormat lakeFormat,
            String... bucketKeys) {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("p", DataTypes.STRING())
                                        .column("k", DataTypes.INT())
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(numBuckets, bucketKeys)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true);
        if (lakeFormat != null) {
            builder.property(ConfigOptions.TABLE_DATALAKE_FORMAT, lakeFormat);
        }
        return TableInfo.of(PATH, tableId, 1, builder.build(), null, 1L, 1L);
    }

    private static int[] findKeysForBuckets(TableInfo tableInfo, int bucketCount) {
        BucketCalculator calculator = BucketCalculator.forAppendRow(tableInfo);
        int[] keys = new int[bucketCount];
        Arrays.fill(keys, -1);
        int found = 0;
        for (int candidate = 0; found < bucketCount; candidate++) {
            int bucket =
                    calculator.getBucketId(
                            calculator.encodeKey(
                                    GenericRow.of(BinaryString.fromString("101"), candidate)),
                            bucketCount);
            if (keys[bucket] == -1) {
                keys[bucket] = candidate;
                found++;
            }
        }
        return keys;
    }

    private static Record jsonRecord(String json) {
        return new Record(
                0L,
                null,
                ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)),
                Collections.emptyList());
    }

    private static KafkaProduceCommand command(
            TabletServerMetadataCache metadata, PartitionWrite... partitions) {
        MetadataView.Table table =
                metadata.getMetadataView("KAFKA", ignored -> true).getTable(PATH).get();
        TopicWrite topic = new TopicWrite(PATH.toString(), Arrays.asList(partitions));
        return new KafkaProduceCommand(
                (short) -1,
                TIMEOUT_MS,
                Collections.singletonList(new TopicWrite(topic, table)),
                "KAFKA",
                null,
                FlussPrincipal.ANONYMOUS);
    }

    private static PartitionWrite partition(int id, String... names) {
        List<Record> records = new ArrayList<>();
        for (String name : names) {
            String json = "{\"p\":\"" + name + "\"}";
            records.add(
                    new Record(
                            0L,
                            null,
                            ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)),
                            Collections.emptyList()));
        }
        return new PartitionWrite(id, records);
    }

    private static final class NativeWrite {
        private final ServerNode node;
        private final ProduceLogRequest request;
        private final CompletableFuture<ApiMessage> response = new CompletableFuture<>();

        private NativeWrite(ServerNode node, ProduceLogRequest request) {
            this.node = node;
            this.request = request;
        }

        private void reply(org.apache.fluss.rpc.protocol.Errors error) {
            ProduceLogResponse reply = new ProduceLogResponse();
            for (PbProduceLogReqForBucket bucket : request.getBucketsReqsList()) {
                PbProduceLogRespForBucket result =
                        reply.addBucketsResp()
                                .setPartitionId(bucket.getPartitionId())
                                .setBucketId(bucket.getBucketId())
                                .setErrorCode(error.code());
                if (error == NONE) {
                    result.setBaseOffset(123L);
                }
            }
            response.complete(reply);
        }
    }

    /** Runs real encoding and forwarding with controllable routing and native completions. */
    private static final class WriteFixture
            implements AutoCloseable, PartitionedKafkaProduceBackend.Routing {
        private TableInfo table = table(42);
        private final TabletServerMetadataCache metadata = new TabletServerMetadataCache(null);
        private final BufferAllocator allocator = BufferAllocatorUtil.createBufferAllocator(null);
        private final LazyMemorySegmentPool pool;
        private final KafkaLogForwarder forwarder;
        private final PartitionedKafkaProduceBackend backend;
        private final List<NativeWrite> requests = Collections.synchronizedList(new ArrayList<>());
        private final Map<String, PartitionMetadata> partitions = new HashMap<>();
        private final List<PhysicalTablePath> refreshes = new ArrayList<>();
        private int tableLookups;
        private boolean failSend;

        private WriteFixture(Configuration conf) {
            this(conf, table(42));
        }

        private WriteFixture(Configuration conf, TableInfo initialTable) {
            this.table = initialTable;
            setPartition("101", 1, 1);
            setPartition("102", 2, 1);
            setPartition("103", 1, 1);
            setPartition("104", 2, 1);
            metadata.updateTableMetadata(new TableMetadata(table, Collections.emptyList()));
            pool = LazyMemorySegmentPool.createServerBufferPool(conf);
            forwarder = new KafkaLogForwarder(conf, new RecordingRpcClient());
            backend =
                    new PartitionedKafkaProduceBackend(
                            conf,
                            new KafkaPartitionedRecordConverter(allocator, pool),
                            this,
                            forwarder);
        }

        private void setPartition(
                String name, @Nullable Integer leader, @Nullable Integer bucketCount) {
            BucketMetadata bucket = new BucketMetadata(0, leader, 0, Arrays.asList(1, 2));
            partitions.put(
                    name,
                    new PartitionMetadata(
                            table.getTableId(),
                            name,
                            Long.parseLong(name),
                            Collections.singletonList(bucket),
                            bucketCount));
        }

        private void setPartitionBuckets(String name, int... leaders) {
            List<BucketMetadata> bucketMetadata = new ArrayList<>(leaders.length);
            for (int bucketId = 0; bucketId < leaders.length; bucketId++) {
                bucketMetadata.add(
                        new BucketMetadata(bucketId, leaders[bucketId], 0, Arrays.asList(1, 2)));
            }
            partitions.put(
                    name,
                    new PartitionMetadata(
                            table.getTableId(),
                            name,
                            Long.parseLong(name),
                            bucketMetadata,
                            leaders.length));
        }

        private CompletableFuture<PartitionResult> write(String... partitions) {
            return backend.write(command(metadata, partition(0, partitions)))
                    .thenApply(result -> result.topics().get(0).partitions().get(0));
        }

        private CompletableFuture<PartitionResult> writePartition(
                int kafkaPartitionId, Record... records) {
            return backend.write(
                            command(
                                    metadata,
                                    new PartitionWrite(kafkaPartitionId, Arrays.asList(records))))
                    .thenApply(result -> result.topics().get(0).partitions().get(0));
        }

        private NativeWrite forLeader(int leaderId) {
            return requests.stream().filter(write -> write.node.id() == leaderId).findFirst().get();
        }

        @Override
        public void authorizeWrite(TablePath requested, Session session) {
            assertThat(requested).isEqualTo(PATH);
            assertThat(session.getPrincipal()).isEqualTo(FlussPrincipal.ANONYMOUS);
        }

        @Override
        public TableInfo resolveTable(TablePath requested) {
            assertThat(requested).isEqualTo(PATH);
            tableLookups++;
            return table;
        }

        @Override
        public Map<String, PartitionMetadata> resolveFlussPartitions(
                TablePath requested, Collection<String> flussPartitionNames) {
            assertThat(requested).isEqualTo(PATH);
            Map<String, PartitionMetadata> resolved = new HashMap<>(partitions);
            resolved.keySet().retainAll(flussPartitionNames);
            return resolved;
        }

        /** Records the physical paths scheduled for background refresh. */
        @Override
        public void refreshFlussPartitionsAsync(Collection<PhysicalTablePath> paths) {
            refreshes.addAll(paths);
        }

        @Override
        public ServerNode resolveNode(int leaderId) {
            return new ServerNode(leaderId, "localhost", 9000 + leaderId, ServerType.TABLET_SERVER);
        }

        @Override
        public void close() throws Exception {
            IOUtils.closeAll(backend, allocator, pool);
        }

        private final class RecordingRpcClient implements RpcClient {
            @Override
            public CompletableFuture<ApiMessage> sendRequest(
                    ServerNode node, ApiKeys apiKey, ApiMessage message) {
                assertThat(apiKey).isEqualTo(ApiKeys.PRODUCE_LOG);
                if (failSend) {
                    throw new NetworkException("send failed");
                }
                NativeWrite pending = new NativeWrite(node, (ProduceLogRequest) message);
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
            public void close() {
                throw new AssertionError("The forwarder closed the shared RPC client.");
            }
        }
    }
}
