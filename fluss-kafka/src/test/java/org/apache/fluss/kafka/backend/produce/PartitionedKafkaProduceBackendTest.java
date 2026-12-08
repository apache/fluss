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
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.Schema;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.apache.fluss.rpc.protocol.Errors.LEADER_NOT_AVAILABLE_EXCEPTION;
import static org.apache.fluss.rpc.protocol.Errors.NONE;
import static org.apache.fluss.rpc.protocol.Errors.NOT_LEADER_OR_FOLLOWER;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests owned inputs and result aggregation at the partitioned native-write boundary. */
class PartitionedKafkaProduceBackendTest {

    @Test
    void testCopiesBorrowedPayloadAndHeadersBeforeAsyncWrite() {
        ByteBuffer source = ByteBuffer.allocateDirect(6);
        source.put(new byte[] {9, 1, 2, 3, 4, 9});
        source.position(1);
        source.limit(5);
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
        Record copied =
                PartitionedKafkaProduceBackend.copyRecords(Collections.singletonList(borrowed))
                        .get(0);

        assertThat(source.position()).isEqualTo(1);
        assertThat(source.limit()).isEqualTo(5);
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWriteRequiresSuccessFromEveryBucket(boolean complete) throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            ProduceLogResponse response = new ProduceLogResponse();
            response.addBucketsResp().setPartitionId(102).setBucketId(0).setBaseOffset(456L);
            if (complete) {
                response.addBucketsResp().setPartitionId(101).setBucketId(0).setBaseOffset(123L);
            }
            fixture.nextRequest().response.complete(response);
            assertResult(
                    result.get(10, TimeUnit.SECONDS),
                    complete ? Errors.NONE : Errors.UNKNOWN_SERVER_ERROR);
            assertThat(fixture.history).hasSize(1);
            fixture.assertAllPagesReturned();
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
        conf.set(PartitionedWriteOptions.PREPARATION_THREADS, 1);
        MemorySize page = MemorySize.parse("128kb");
        conf.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, page);
        conf.set(ConfigOptions.SERVER_BUFFER_PAGE_SIZE, page);
        conf.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, page);
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> first =
                    fixture.writeBefore(
                            System.nanoTime() + TimeUnit.SECONDS.toNanos(10), 5, "101", "102");
            retry(Duration.ofSeconds(5), () -> assertThat(fixture.pool.queued()).isOne());
            CompletableFuture<PartitionResult> successor = fixture.write(5, "103");
            assertResult(first.get(15, TimeUnit.SECONDS), Errors.REQUEST_TIMED_OUT);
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
            List<String> refreshed = new CopyOnWriteArrayList<>();
            fixture.onResolve =
                    (names, forceRefresh) -> {
                        if (forceRefresh) {
                            refreshed.addAll(names);
                            fixture.route("102", 102, 2);
                        }
                    };
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite original = fixture.nextRequest();
            assertThat(original.node.id()).isOne();
            assertThat(original.partitionIds()).containsExactly(101L, 102L);
            assertThat(fixture.pool.usedPages()).isEqualTo(2);
            byte[] failedPayload = original.request.getBucketsReqAt(1).getRecords();
            original.reply(
                    NONE,
                    leaderUnavailable ? LEADER_NOT_AVAILABLE_EXCEPTION : NOT_LEADER_OR_FOLLOWER);

            NativeWrite retried = fixture.nextRequest();
            assertThat(retried.node.id()).isEqualTo(2);
            assertThat(refreshed).containsExactly("102");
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

    @ParameterizedTest
    @CsvSource({"202,1", "102,2"})
    void testRetryRejectsChangedPartitionIdentityOrBucketCount(long partitionId, int bucketCount)
            throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101", "102");
            NativeWrite original = fixture.nextRequest();
            PartitionMetadata current = fixture.routes.get("102");
            fixture.routes.put(
                    "102",
                    new PartitionMetadata(
                            current.getTableId(),
                            "102",
                            partitionId,
                            current.getBucketMetadataList(),
                            bucketCount));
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

    @Test
    void testEndpointFrameLimitIncludesFramingBytes() throws Exception {
        int requestBytes;
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write(5, "101");
            NativeWrite write = fixture.nextRequest();
            requestBytes = write.request.totalSize();
            write.reply(NONE);
            assertResult(result.get(10, TimeUnit.SECONDS), Errors.NONE);
        }

        Configuration conf = new Configuration();
        conf.set(InternalLogWriteConfig.MAX_BYTES_PER_ENDPOINT, new MemorySize(requestBytes + 16));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            assertResult(
                    fixture.write(5, "101").get(10, TimeUnit.SECONDS), Errors.MESSAGE_TOO_LARGE);
            assertThat(fixture.history).isEmpty();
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

    private static void assertResult(PartitionResult result, Errors error) {
        assertThat(result.partitionId()).isEqualTo(5);
        assertThat(result.error()).isEqualTo(error);
        assertThat(result.baseOffset()).isEqualTo(-1L);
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
        private BiConsumer<Collection<String>, Boolean> onResolve = (names, forceRefresh) -> {};
        private short acks = 1;

        private WriteFixture() {
            this(new Configuration());
        }

        private WriteFixture(Configuration conf) {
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
                TablePath requested, Collection<String> names, boolean forceRefresh) {
            onResolve.accept(names, forceRefresh);
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            for (String name : names) {
                resolved.put(name, routes.get(name));
            }
            return resolved;
        }

        @Override
        public void verifyTable(TablePath requested, long tableId) {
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
