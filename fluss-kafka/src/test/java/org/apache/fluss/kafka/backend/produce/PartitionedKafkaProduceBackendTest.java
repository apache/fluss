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
import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.kafka.KafkaServerTestBase;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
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
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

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
            KafkaProduceCommand command = command(partition(0, "101"));
            TopicWrite topic = command.topics().get(0);
            TopicWrite routed =
                    new TopicWrite(
                            topic,
                            fixture.resolvePartitionedTable(
                                    topic.topicName(), command.listenerName()));
            fixture.table = table(43);

            PartitionResult result =
                    fixture.write(command.withTopics(Collections.singletonList(routed)))
                            .get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(fixture.requests).isEmpty();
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
            assertThat(fixture.requests).hasSize(2);
        }
    }

    @Test
    void testMissingLeaderRejectsWholePartitionBeforeDispatch() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            fixture.leaders.remove("102");
            assertThat(fixture.write("101", "102").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.LEADER_NOT_AVAILABLE);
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
                first.reply(NOT_LEADER_OR_FOLLOWER);
            }
            assertThat(result).isNotDone();
            fixture.forLeader(2).reply(RECORD_TOO_LARGE_EXCEPTION);
            assertThat(result.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.MESSAGE_TOO_LARGE);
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
    void testDefaultLimitsAdmitThreeKafkaPartitionsInOneRequest() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<KafkaProduceResult> result =
                    fixture.backend.write(
                            command(partition(2, "101"), partition(0, "102"), partition(1, "103")));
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testOversizedSecondLeaderFrameRejectsWholePartition(boolean limitInflightBytes)
            throws Exception {
        ConfigOption<MemorySize> option =
                limitInflightBytes
                        ? PartitionedWriteOptions.MAX_INFLIGHT_BYTES
                        : ConfigOptions.NETTY_SERVER_MAX_REQUEST_SIZE;
        Configuration conf = new Configuration();
        conf.set(option, new MemorySize(oneBucketFrameBytes()));
        try (WriteFixture fixture = new WriteFixture(conf)) {
            // One bucket for leader 1 fits by itself. Leader 2 receives both of the other buckets.
            assertThat(fixture.write("101", "102", "104").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.MESSAGE_TOO_LARGE);
            assertThat(fixture.requests).isEmpty();
        }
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReleasesEachLeadersBudgetIndependently(boolean limitInflightBytes) throws Exception {
        Configuration conf = new Configuration();
        if (limitInflightBytes) {
            conf.set(
                    PartitionedWriteOptions.MAX_INFLIGHT_BYTES,
                    new MemorySize(2 * oneBucketFrameBytes()));
        } else {
            conf.set(PartitionedWriteOptions.MAX_INFLIGHT_REQUESTS, 2);
        }
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> original = fixture.write("101", "102");
            assertThat(fixture.requests).hasSize(2);
            assertThat(fixture.write("101").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            NativeWrite sibling = fixture.forLeader(2);
            fixture.forLeader(1).reply(NONE);
            assertThat(original).isNotDone();

            CompletableFuture<PartitionResult> replacement = fixture.write("101");
            assertThat(fixture.requests).hasSize(3);
            fixture.requests.get(2).reply(NONE);
            assertThat(replacement.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            sibling.reply(NONE);
            assertThat(original.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Test
    void testPerEndpointAdmissionAndReleaseAfterTransportFailure() throws Exception {
        Configuration conf = new Configuration();
        conf.set(PartitionedWriteOptions.MAX_INFLIGHT_REQUESTS_PER_ENDPOINT, 1);
        try (WriteFixture fixture = new WriteFixture(conf)) {
            CompletableFuture<PartitionResult> first = fixture.write("101");
            assertThat(fixture.write("103").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            CompletableFuture<PartitionResult> other = fixture.write("102");
            assertThat(fixture.requests).hasSize(2);
            fixture.forLeader(1)
                    .response
                    .completeExceptionally(new NetworkException("disconnected"));
            assertThat(first.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NETWORK_EXCEPTION);
            CompletableFuture<PartitionResult> retry = fixture.write("103");
            assertThat(fixture.requests).hasSize(3);
            fixture.requests.get(2).reply(NONE);
            assertThat(retry.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            fixture.forLeader(2).reply(NONE);
            assertThat(other.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @Test
    void testSynchronousSendFailureReturnsBudgetAndCloseAllowsPendingCompletion() throws Exception {
        Configuration conf = new Configuration();
        conf.set(PartitionedWriteOptions.MAX_INFLIGHT_REQUESTS, 1);
        try (WriteFixture fixture = new WriteFixture(conf)) {
            fixture.failSend = true;
            assertThat(fixture.write("101").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.NETWORK_EXCEPTION);
            fixture.failSend = false;
            CompletableFuture<PartitionResult> pending = fixture.write("101");
            assertThat(fixture.requests).hasSize(1);
            fixture.forwarder.close();
            assertThat(fixture.write("102").get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            fixture.forLeader(1).reply(NONE);
            assertThat(pending.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            assertThat(fixture.requests).hasSize(1);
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
                    new PartitionedKafkaProduceBackend(
                            createTabletService(), new KafkaTopicMapper(conf), conf)) {
                PartitionResult result =
                        backend.write(command(partition(0, "101")))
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

    private static long oneBucketFrameBytes() throws Exception {
        try (WriteFixture fixture = new WriteFixture(new Configuration())) {
            CompletableFuture<PartitionResult> result = fixture.write("101");
            NativeWrite pending = fixture.forLeader(1);
            long size =
                    Integer.BYTES
                            + MessageCodec.REQUEST_HEADER_LENGTH
                            + (long) pending.request.totalSize();
            pending.reply(NONE);
            assertThat(result.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
            return size;
        }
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

    private static KafkaProduceCommand command(PartitionWrite... partitions) {
        return new KafkaProduceCommand(
                (short) -1,
                TIMEOUT_MS,
                Collections.singletonList(
                        new TopicWrite(PATH.toString(), Arrays.asList(partitions))),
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
        private final List<NativeWrite> requests = new ArrayList<>();
        private final Map<String, Integer> leaders = new HashMap<>();
        private boolean failSend;

        private WriteFixture(Configuration conf) {
            leaders.put("101", 1);
            leaders.put("102", 2);
            leaders.put("103", 1);
            leaders.put("104", 2);
            metadata.updateTableMetadata(new TableMetadata(table, Collections.emptyList()));
            pool = LazyMemorySegmentPool.createServerBufferPool(conf);
            forwarder = new KafkaLogForwarder(conf, new RecordingRpcClient());
            backend =
                    new PartitionedKafkaProduceBackend(
                            conf, new KafkaPartitionedLogEncoder(allocator, pool), this, forwarder);
        }

        private CompletableFuture<PartitionResult> write(String... partitions) {
            return write(command(partition(0, partitions)));
        }

        private CompletableFuture<PartitionResult> write(KafkaProduceCommand command) {
            return backend.write(command)
                    .thenApply(result -> result.topics().get(0).partitions().get(0));
        }

        private NativeWrite forLeader(int leaderId) {
            return requests.stream().filter(write -> write.node.id() == leaderId).findFirst().get();
        }

        @Override
        public MetadataView.Table resolvePartitionedTable(String topicName, String listenerName) {
            assertThat(topicName).isEqualTo(PATH.toString());
            return metadata.getMetadataView(listenerName, ignored -> true).getTable(PATH).get();
        }

        @Override
        public void authorizeWrite(TablePath requested, Session session) {
            assertThat(requested).isEqualTo(PATH);
            assertThat(session.getPrincipal()).isEqualTo(FlussPrincipal.ANONYMOUS);
        }

        @Override
        public TableInfo resolveTable(TablePath requested) {
            assertThat(requested).isEqualTo(PATH);
            return table;
        }

        @Override
        public Map<String, PartitionMetadata> resolvePartitions(
                TablePath requested, Collection<String> names) {
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            for (String name : names) {
                long id = Long.parseLong(name);
                Integer leader = leaders.get(name);
                BucketMetadata bucket = new BucketMetadata(0, leader, 0, Arrays.asList(1, 2));
                resolved.put(
                        name,
                        new PartitionMetadata(
                                table.getTableId(),
                                name,
                                id,
                                Collections.singletonList(bucket),
                                1));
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
