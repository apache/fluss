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
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.kafka.KafkaServerTestBase;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.PbProduceLogReqForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.tablet.InternalLogWriteClient;
import org.apache.fluss.server.tablet.InternalLogWriteConfig;
import org.apache.fluss.server.tablet.TabletService;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTableConfig;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.types.DataTypes;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests deadline cancellation while preparation is blocked on its own retained output pages. */
class PartitionedKafkaPreparationTest extends KafkaServerTestBase {
    private final ExecutorService serviceExecutor = Executors.newSingleThreadExecutor();

    @AfterEach
    void closeExecutor() {
        serviceExecutor.shutdownNow();
    }

    @Override
    protected Configuration getServerConf() {
        Configuration config = super.getServerConf();
        config.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, MemorySize.parse("128kb"));
        config.set(ConfigOptions.SERVER_BUFFER_PAGE_SIZE, MemorySize.parse("128kb"));
        config.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, MemorySize.parse("128kb"));
        config.set(PartitionedWriteOptions.PREPARATION_THREADS, 1);
        return config;
    }

    @Test
    void testDeadlineReleasesBlockedPreparationAndReusesWorker() throws Exception {
        MetadataManager metadata =
                new MetadataManager(
                        zkClient,
                        conf,
                        new LakeCatalogDynamicLoader(new Configuration(), null, true));
        TablePath path = TablePath.of("kafka", "blocked_preparation");
        TableInfo table = registerPartitionedTable(metadata, path);
        AcknowledgingRpcClient rpc = new AcknowledgingRpcClient();
        LazyMemorySegmentPool pool = replicaManager.getMemorySegmentPool();
        try (InternalLogWriteClient forwarding =
                        new InternalLogWriteClient(rpc, new InternalLogWriteConfig(conf));
                PartitionedKafkaProduceBackend backend =
                        new PartitionedKafkaProduceBackend(service(metadata, forwarding), conf)) {
            CompletableFuture<PartitionResult> blocked =
                    backend.write(
                            path,
                            table.getTableId(),
                            new PartitionWrite(0, Arrays.asList(record("a"), record("b"))),
                            (short) 1,
                            System.nanoTime() + TimeUnit.SECONDS.toNanos(10));
            retry(Duration.ofSeconds(5), () -> assertThat(pool.queued()).isOne());
            assertThat(pool.usedPages()).isOne();
            assertThat(blocked.get(15, TimeUnit.SECONDS).error())
                    .isEqualTo(Errors.REQUEST_TIMED_OUT);
            retry(
                    Duration.ofSeconds(3),
                    () -> {
                        assertThat(pool.usedPages()).isZero();
                        assertThat(pool.queued()).isZero();
                    });
            assertThat(rpc.requests).hasValue(0);

            PartitionResult next =
                    backend.write(
                                    path,
                                    table.getTableId(),
                                    new PartitionWrite(0, Collections.singletonList(record("a"))),
                                    (short) 1,
                                    System.nanoTime() + TimeUnit.SECONDS.toNanos(10))
                            .get(15, TimeUnit.SECONDS);
            assertThat(next.error()).isEqualTo(Errors.NONE);
            assertThat(next.baseOffset()).isEqualTo(-1L);
            assertThat(rpc.requests).hasValue(1);
            assertThat(pool.usedPages()).isZero();
        }
    }

    private TableInfo registerPartitionedTable(MetadataManager metadata, TablePath path)
            throws Exception {
        long tableId = 900L;
        Schema schema = Schema.newBuilder().column("p", DataTypes.STRING()).build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("p")
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_WRITE_MODE, "partitioned-ingest")
                        .property(ConfigOptions.TABLE_KAFKA_INGRESS_PARTITIONS, 1)
                        .build();
        zkClient.registerTable(
                path,
                TableRegistration.newTable(
                        tableId, conf.get(ConfigOptions.REMOTE_DATA_DIR), descriptor));
        zkClient.registerFirstSchema(path, schema);
        int partitionId = 901;
        for (String partition : Arrays.asList("a", "b")) {
            zkClient.registerPartitionAssignmentAndMetadata(
                    partitionId,
                    partition,
                    new PartitionAssignment(
                            tableId,
                            Collections.singletonMap(0, BucketAssignment.of(TABLET_SERVER_ID))),
                    conf.get(ConfigOptions.REMOTE_DATA_DIR),
                    path,
                    tableId,
                    1);
            zkClient.registerLeaderAndIsr(
                    new TableBucket(tableId, (long) partitionId, 0),
                    new LeaderAndIsr(
                            TABLET_SERVER_ID,
                            0,
                            Collections.singletonList(TABLET_SERVER_ID),
                            Collections.emptyList(),
                            0,
                            0),
                    -1);
            partitionId++;
        }
        TableInfo table = metadata.getTable(path);
        serverMetadataCache.updateTableMetadata(new TableMetadata(table, Collections.emptyList()));
        return table;
    }

    private TabletService service(MetadataManager metadata, InternalLogWriteClient forwarding) {
        return new TabletService(
                TABLET_SERVER_ID,
                null,
                zkClient,
                replicaManager,
                serverMetadataCache,
                metadata,
                null,
                null,
                serviceExecutor,
                serviceExecutor,
                scannerManager,
                testCoordinatorGateway,
                "CLIENT",
                ConsumerOffsetTableConfig.from(conf),
                forwarding);
    }

    private static Record record(String partition) {
        return new Record(
                Record.NO_TIMESTAMP,
                null,
                ByteBuffer.wrap(("{\"p\":\"" + partition + "\"}").getBytes(StandardCharsets.UTF_8)),
                Collections.emptyList());
    }

    private static final class AcknowledgingRpcClient implements RpcClient {
        private final AtomicInteger requests = new AtomicInteger();

        @Override
        public boolean connect(ServerNode node) {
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
        public boolean isReady(ServerNode node) {
            return true;
        }

        @Override
        public CompletableFuture<ApiMessage> sendRequest(
                ServerNode node, ApiKeys apiKey, ApiMessage message) {
            assertThat(apiKey).isEqualTo(ApiKeys.PRODUCE_LOG);
            requests.incrementAndGet();
            ProduceLogResponse response = new ProduceLogResponse();
            for (PbProduceLogReqForBucket bucket :
                    ((ProduceLogRequest) message).getBucketsReqsList()) {
                response.addBucketsResp()
                        .setBucketId(bucket.getBucketId())
                        .setPartitionId(bucket.getPartitionId())
                        .setBaseOffset(0);
            }
            return CompletableFuture.completedFuture(response);
        }

        @Override
        public void close() {}
    }
}
