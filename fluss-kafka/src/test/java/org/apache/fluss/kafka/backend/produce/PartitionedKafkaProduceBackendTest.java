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
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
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
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.MetadataView;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.tablet.InternalLogWriteClient;
import org.apache.fluss.server.tablet.InternalLogWriteConfig;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.rpc.protocol.Errors.NONE;
import static org.apache.fluss.rpc.protocol.Errors.NOT_LEADER_OR_FOLLOWER;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests owned inputs and result aggregation at the partitioned native-write boundary. */
class PartitionedKafkaProduceBackendTest {

    @Test
    void testCopiesBorrowedPayloadAndHeadersBeforeAsyncWrite() {
        byte[] header = {2};
        ByteBuffer buffer = ByteBuffer.allocateDirect(2);
        buffer.put(1, (byte) 1);
        buffer.position(1);
        Record record =
                new Record(
                        0L,
                        buffer,
                        buffer,
                        Collections.singletonList(new RecordHeader("h", header)));
        Record owned =
                PartitionedKafkaProduceBackend.copyRecords(Collections.singletonList(record))
                        .get(0);

        buffer.put(1, (byte) 0);
        header[0] = 0;
        assertThat(owned.key().get()).isEqualTo((byte) 1);
        assertThat(owned.value().get()).isEqualTo((byte) 1);
        assertThat(owned.headers().get(0).value()).containsExactly((byte) 2);
    }

    @Test
    void testRoutedWriteRejectsRecreatedTable() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            KafkaProduceCommand command = fixture.command("101");
            TopicWrite topic = command.topics().get(0);
            TopicWrite routed =
                    new TopicWrite(
                            topic,
                            fixture.resolvePartitionedTable(
                                    topic.topicName(), command.listenerName()));
            fixture.table =
                    TableInfo.of(
                            fixture.path, 43, 1, fixture.table.toTableDescriptor(), null, 1L, 1L);
            fixture.metadata.updateTableMetadata(
                    new TableMetadata(fixture.table, Collections.emptyList()));

            PartitionResult result =
                    fixture.write(
                                    command.withTopics(
                                            Collections.singletonList(routed),
                                            command.deadlineNanos()))
                            .get(10, TimeUnit.SECONDS);
            assertThat(result.error()).isEqualTo(Errors.UNKNOWN_TOPIC_OR_PARTITION);
            assertThat(fixture.history).isEmpty();
        }
    }

    @Test
    void testRoutedWriteHonorsOriginalDeadline() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            KafkaProduceCommand command = fixture.command("101");
            KafkaProduceCommand expired =
                    command.withTopics(command.topics(), System.nanoTime() - 1);
            assertThat(fixture.write(expired).get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            assertThat(fixture.history).isEmpty();
        }
    }

    @Test
    void testRetriesOnlyUnwrittenBucketBeforeNextBatch() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> first = fixture.write("101", "102");
            NativeWrite original = fixture.nextRequest();
            original.assertRoute(1, 101L, 102L);
            CompletableFuture<PartitionResult> next = fixture.write("103");
            byte[] failedPayload = original.request.getBucketsReqAt(1).getRecords();
            original.reply(NONE, NOT_LEADER_OR_FOLLOWER);

            NativeWrite retried = fixture.nextRequest();
            retried.assertRoute(2, 102L);
            assertThat(retried.request.getBucketsReqAt(0).getRecords()).isEqualTo(failedPayload);
            retried.reply(NONE);
            assertThat(first.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);

            NativeWrite nextBatch = fixture.nextRequest();
            nextBatch.assertRoute(1, 103L);
            nextBatch.reply(NONE);
            assertThat(next.get(10, TimeUnit.SECONDS).error()).isEqualTo(Errors.NONE);
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = 123L)
    void testPossibleAppendStopsRetriesForWholeBatch(@Nullable Long baseOffset) throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write("101", "102");
            NativeWrite original = fixture.nextRequest();
            assertThat(original.request.getAcks()).isEqualTo((short) -1);
            ProduceLogResponse response = new ProduceLogResponse();
            response.addBucketsResp()
                    .setPartitionId(101)
                    .setBucketId(0)
                    .setErrorCode(NOT_LEADER_OR_FOLLOWER.code())
                    .setBaseOffset(-1L);
            PbProduceLogRespForBucket ambiguous =
                    response.addBucketsResp()
                            .setPartitionId(102)
                            .setBucketId(0)
                            .setErrorCode(NOT_LEADER_OR_FOLLOWER.code());
            if (baseOffset != null) {
                ambiguous.setBaseOffset(baseOffset);
            }
            original.response.complete(response);

            assertThat(result.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.NOT_LEADER_OR_FOLLOWER);
            assertThat(fixture.history).hasSize(1);
        }
    }

    @Test
    void testCloseRetainsPayloadUntilNativeWriteCompletes() throws Exception {
        try (WriteFixture fixture = new WriteFixture()) {
            CompletableFuture<PartitionResult> result = fixture.write("101");
            NativeWrite pending = fixture.nextRequest();
            fixture.backend.close();
            assertThat(result.get(10, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            assertThat(fixture.pool.usedPages()).isOne();
            pending.reply(NONE);
            retry(Duration.ofSeconds(5), () -> assertThat(fixture.pool.usedPages()).isZero());
        }
    }

    private static final class NativeWrite {
        private final ServerNode node;
        private final ProduceLogRequest request;
        private final CompletableFuture<ApiMessage> response = new CompletableFuture<>();

        private NativeWrite(ServerNode node, ProduceLogRequest request) {
            this.node = node;
            this.request = request;
        }

        private void assertRoute(int leader, Long... partitionIds) {
            assertThat(node.id()).isEqualTo(leader);
            assertThat(request.getBucketsReqsList())
                    .extracting(PbProduceLogReqForBucket::getPartitionId)
                    .containsExactly(partitionIds);
        }

        private void reply(org.apache.fluss.rpc.protocol.Errors... errors) {
            assertThat(request.getBucketsReqsCount()).isEqualTo(errors.length);
            ProduceLogResponse reply = new ProduceLogResponse();
            for (int i = 0; i < errors.length; i++) {
                PbProduceLogReqForBucket bucket = request.getBucketsReqAt(i);
                reply.addBucketsResp()
                        .setPartitionId(bucket.getPartitionId())
                        .setBucketId(bucket.getBucketId())
                        .setErrorCode(errors[i].code())
                        .setBaseOffset(errors[i] == NONE ? 123L : -1L);
            }
            response.complete(reply);
        }
    }

    /** Runs real encoding and forwarding with controllable routing and native completions. */
    private static final class WriteFixture
            implements RpcClient, PartitionedKafkaProduceBackend.Routing {
        private final TablePath path = TablePath.of("db", "partitioned");
        private TableInfo table;
        private final TabletServerMetadataCache metadata = new TabletServerMetadataCache(null);
        private final BufferAllocator allocator = BufferAllocatorUtil.createBufferAllocator(null);
        private final LazyMemorySegmentPool pool;
        private final InternalLogWriteClient forwarding;
        private final PartitionedKafkaProduceBackend backend;
        private final BlockingQueue<NativeWrite> requests = new LinkedBlockingQueue<>();
        private final List<NativeWrite> history = new CopyOnWriteArrayList<>();

        private WriteFixture() {
            Configuration conf = new Configuration();
            pool = LazyMemorySegmentPool.createServerBufferPool(conf);
            TableDescriptor descriptor =
                    TableDescriptor.builder()
                            .schema(Schema.newBuilder().column("p", DataTypes.STRING()).build())
                            .partitionedBy("p")
                            .distributedBy(1)
                            .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                            .build();
            table = TableInfo.of(path, 42, 1, descriptor, null, 1L, 1L);
            metadata.updateTableMetadata(new TableMetadata(table, Collections.emptyList()));
            forwarding = new InternalLogWriteClient(this, new InternalLogWriteConfig(conf));
            backend =
                    new PartitionedKafkaProduceBackend(
                            conf,
                            new KafkaPartitionedLogEncoder(allocator, pool),
                            this,
                            () -> forwarding);
        }

        private CompletableFuture<PartitionResult> write(String... partitions) {
            return write(command(partitions));
        }

        private KafkaProduceCommand command(String... partitions) {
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
            return new KafkaProduceCommand(
                    (short) -1,
                    30000,
                    Collections.singletonList(
                            new TopicWrite(
                                    path.toString(),
                                    Collections.singletonList(new PartitionWrite(0, records)))),
                    "KAFKA",
                    null,
                    FlussPrincipal.ANONYMOUS);
        }

        private CompletableFuture<PartitionResult> write(KafkaProduceCommand command) {
            return backend.write(command)
                    .thenApply(result -> result.topics().get(0).partitions().get(0));
        }

        @Override
        public MetadataView.Table resolvePartitionedTable(String topicName, String listenerName) {
            assertThat(topicName).isEqualTo(path.toString());
            return metadata.getMetadataView(listenerName, ignored -> true).getTable(path).get();
        }

        @Override
        public void authorizeWrite(TablePath requested, Session session) {
            assertThat(requested).isEqualTo(path);
            assertThat(session.getPrincipal()).isEqualTo(FlussPrincipal.ANONYMOUS);
        }

        private NativeWrite nextRequest() throws InterruptedException {
            NativeWrite request = requests.poll(10, TimeUnit.SECONDS);
            assertThat(request).as("next native Produce request").isNotNull();
            return request;
        }

        @Override
        public TableInfo resolveTable(TablePath requested) {
            assertThat(requested).isEqualTo(path);
            return table;
        }

        @Override
        public Map<String, PartitionMetadata> resolvePartitions(
                TablePath requested, Collection<String> names, boolean forceRefresh) {
            int leader = forceRefresh ? 2 : 1;
            BucketMetadata bucket =
                    new BucketMetadata(0, leader, 0, Collections.singletonList(leader));
            Map<String, PartitionMetadata> resolved = new HashMap<>();
            for (String name : names) {
                resolved.put(
                        name,
                        new PartitionMetadata(
                                table.getTableId(),
                                name,
                                Long.parseLong(name),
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
