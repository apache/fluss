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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.kafka.KafkaServerTestBase;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.PartitionWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TopicWrite;
import org.apache.fluss.kafka.backend.produce.KafkaProduceResult.PartitionResult;
import org.apache.fluss.kafka.mapping.KafkaTopicMapper;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.PKBasedKvRecordFactory;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.security.acl.OperationType;
import org.apache.fluss.security.acl.Resource;
import org.apache.fluss.server.authorizer.AuthorizationPlugin;
import org.apache.fluss.server.authorizer.DefaultAuthorizer;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests direct local append, per-partition failures and shared conversion memory. */
class GatewayKafkaProduceBackendTest extends KafkaServerTestBase {
    private final List<GatewayKafkaProduceBackend> backends = new ArrayList<>();

    @Override
    protected Configuration getServerConf() {
        Configuration conf = super.getServerConf();
        conf.set(ConfigOptions.SERVER_BUFFER_MEMORY_SIZE, MemorySize.parse("1mb"));
        conf.set(ConfigOptions.SERVER_BUFFER_PAGE_SIZE, MemorySize.parse("128kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_PER_REQUEST_MEMORY_SIZE, MemorySize.parse("128kb"));
        conf.set(ConfigOptions.SERVER_BUFFER_POOL_WAIT_TIMEOUT, Duration.ofSeconds(3));
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofMinutes(10));
        return conf;
    }

    @AfterEach
    void closeBackends() throws Exception {
        IOUtils.closeAll(backends);
        assertThat(replicaManager.getMemorySegmentPool().usedPages()).isZero();
    }

    @Test
    void testMultiTableAppendIsolatesUnknownTopicsAndBuckets() throws Exception {
        createTable("topic", 42L, Collections.singletonList(TABLET_SERVER_ID));
        createTable("other", 43L, Collections.singletonList(TABLET_SERVER_ID));
        KafkaProduceResult result =
                backend()
                        .write(
                                command(
                                        (short) 1,
                                        topic("topic", good(0), good(8), good(1)),
                                        topic("missing", good(0)),
                                        topic("other", good(0)),
                                        topic("kafka.topic", good(2))))
                        .get(10, TimeUnit.SECONDS);
        assertErrors(result, Errors.NONE, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.NONE);
        assertThat(result.topics())
                .extracting(t -> t.partitions().get(0).error())
                .containsExactly(
                        Errors.NONE, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.NONE, Errors.NONE);
        assertThat(result.topics())
                .extracting(t -> t.partitions().get(0).baseOffset())
                .containsExactly(0L, -1L, 0L, 0L);
        assertThat(
                        replicaManager
                                .getReplicaOrException(new TableBucket(42L, 0))
                                .getLocalLogEndOffset())
                .isEqualTo(1L);
        assertThat(
                        replicaManager
                                .getReplicaOrException(new TableBucket(43L, 0))
                                .getLocalLogEndOffset())
                .isEqualTo(1L);
    }

    @Test
    void testKafkaVictimReturnsRetriableErrorAndReleasesPagesForKv() throws Exception {
        createTable("topic", 42L, Collections.singletonList(TABLET_SERVER_ID));
        TablePath kvPath = TablePath.of("kafka", "kv");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("value", DataTypes.BYTES())
                        .primaryKey("id")
                        .build();
        registerTableInZkClient(
                kvPath, schema, 43L, Collections.emptyList(), Collections.emptyMap());
        makeKvTableAsLeader(43L, kvPath, 0);
        TableBucket kafkaBucket = new TableBucket(42L, 0);
        Replica kafka = replicaManager.getReplicaOrException(kafkaBucket);
        Replica kv = replicaManager.getReplicaOrException(new TableBucket(43L, 0));
        byte[] payload = new byte[930 * 1024];
        new Random(42).nextBytes(payload);
        PKBasedKvRecordFactory records =
                PKBasedKvRecordFactory.of(kv.getTableInfo().getRowType(), new int[] {0});
        DefaultKvRecordBatch batch =
                (DefaultKvRecordBatch)
                        KvRecordBatchFactory.of(kv.getTableInfo().getSchemaId())
                                .ofRecords(
                                        Arrays.asList(
                                                records.ofRecord(new Object[] {1, new byte[] {1}}),
                                                records.ofRecord(new Object[] {2, payload})),
                                        100L,
                                        0);

        CountDownLatch kvStarted = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        DefaultKvRecordBatch gatedBatch =
                new DefaultKvRecordBatch() {
                    @Override
                    public Iterable<KvRecord> records(ReadContext context) {
                        return () -> {
                            Iterator<KvRecord> delegate = super.records(context).iterator();
                            return new Iterator<KvRecord>() {
                                private int seen;

                                @Override
                                public boolean hasNext() {
                                    return delegate.hasNext();
                                }

                                @Override
                                public KvRecord next() {
                                    if (seen++ == 1) {
                                        pauseEncoding(kvStarted, finish);
                                    }
                                    return delegate.next();
                                }
                            };
                        };
                    }
                };
        gatedBatch.pointTo(batch.getMemorySegment(), batch.getPosition());
        GatewayKafkaProduceBackend backend = backend();
        KafkaProduceCommand command = command((short) 1, topic("topic", record(0, payload)));
        LazyMemorySegmentPool pool = replicaManager.getMemorySegmentPool();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<LogAppendInfo> kvWrite =
                    workers.submit(
                            () -> kv.putRecordsToLeader(gatedBatch, null, MergeMode.DEFAULT, 1));
            assertThat(kvStarted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(pool.usedPages()).isEqualTo(1);
            Future<KafkaProduceResult> produce =
                    workers.submit(() -> backend.write(command).get(10, TimeUnit.SECONDS));
            waitUntil(
                    () -> pool.queued() == 1,
                    Duration.ofSeconds(2),
                    "Kafka Produce did not wait for the page held by KV");
            assertThat(pool.freePages()).isZero();
            finish.countDown();
            KafkaProduceResult failed = produce.get(10, TimeUnit.SECONDS);
            assertErrors(failed, Errors.REQUEST_TIMED_OUT);
            assertThat(failed.topics().get(0).partitions().get(0).errorMessage())
                    .contains("cannot make progress");
            assertThat(kvWrite.get(10, TimeUnit.SECONDS).duplicated()).isFalse();
            assertThat(kafka.getLocalLogEndOffset()).isZero();
            assertThat(pool.usedPages()).isZero();
            assertErrors(backend.write(command).get(10, TimeUnit.SECONDS), Errors.NONE);
            assertThat(kafka.getLocalLogEndOffset()).isEqualTo(1);
            assertThat(kv.getLocalLogEndOffset()).isEqualTo(2);
            assertThat(replicaManager.getMemorySegmentPool().usedPages()).isZero();
        } finally {
            finish.countDown();
            workers.shutdownNow();
            assertThat(workers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void pauseEncoding(CountDownLatch started, CountDownLatch finish) {
        started.countDown();
        try {
            assertThat(finish.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void testMultiTableProduceReusesPoolBeforeAcknowledgement() throws Exception {
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, 2);
        createTable("topic", 42L, replicas);
        createTable("other", 43L, replicas);
        TableBucket first = new TableBucket(42L, 0);
        TableBucket second = new TableBucket(43L, 0);
        byte[] firstPayload = new byte[600 * 1024];
        byte[] secondPayload = new byte[600 * 1024];
        Random random = new Random(42);
        random.nextBytes(firstPayload);
        random.nextBytes(secondPayload);

        GatewayKafkaProduceBackend backend = backend();
        CompletableFuture<KafkaProduceResult> result =
                backend.write(
                        command(
                                (short) -1,
                                topic("topic", record(0, firstPayload)),
                                topic("other", record(0, secondPayload))));

        assertThat(replicaManager.getReplicaOrException(first).getLocalLogEndOffset())
                .isEqualTo(1L);
        assertThat(replicaManager.getReplicaOrException(second).getLocalLogEndOffset())
                .isEqualTo(1L);
        assertThat(result).isNotDone();
        assertThat(replicaManager.getDelayedWriteManager().numDelayed()).isEqualTo(1);
        assertThat(replicaManager.getMemorySegmentPool().usedPages()).isZero();
        backend.close();
        acknowledge(first);
        assertThat(result).isNotDone();
        acknowledge(second);
        KafkaProduceResult response = result.get(10, TimeUnit.SECONDS);
        assertThat(response.topics())
                .extracting(topic -> topic.partitions().get(0).error())
                .containsExactly(Errors.NONE, Errors.NONE);
        assertThat(response.topics())
                .extracting(topic -> topic.partitions().get(0).baseOffset())
                .containsExactly(0L, 0L);
        assertLogValue(first, firstPayload);
        assertLogValue(second, secondPayload);
    }

    @Test
    void testProduceWaitsForPagesHeldByAnActiveWriter() throws Exception {
        createTable("topic", 42L, Collections.singletonList(TABLET_SERVER_ID));
        GatewayKafkaProduceBackend backend = backend();
        LazyMemorySegmentPool pool = replicaManager.getMemorySegmentPool();
        List<MemorySegment> held = pool.allocatePages(pool.freePages());
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            Future<KafkaProduceResult> result;
            try {
                result =
                        worker.submit(
                                () ->
                                        backend.write(command((short) 1, topic("topic", good(0))))
                                                .get(10, TimeUnit.SECONDS));
                waitUntil(
                        () -> pool.queued() == 1,
                        Duration.ofSeconds(2),
                        "Produce did not wait for a page");
                assertThat(result).isNotDone();
            } finally {
                pool.returnAll(held);
            }
            assertErrors(result.get(10, TimeUnit.SECONDS), Errors.NONE);
            assertThat(pool.usedPages()).isZero();
        } finally {
            worker.shutdownNow();
            assertThat(worker.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void testAliasesThatShareAPhysicalBucketCompleteBothResults() throws Exception {
        createTable("topic", 42L, Arrays.asList(TABLET_SERVER_ID, 2));
        TableBucket bucket = new TableBucket(42L, 0);
        byte[] earlier = new byte[600 * 1024];
        byte[] later = new byte[600 * 1024];
        Random random = new Random(42);
        random.nextBytes(earlier);
        random.nextBytes(later);

        KafkaProduceResult response =
                backend()
                        .write(
                                command(
                                        (short) 1,
                                        topic("topic", record(0, earlier)),
                                        topic("kafka.topic", record(0, later))))
                        .get(10, TimeUnit.SECONDS);

        assertErrors(response, Errors.INVALID_REQUEST);
        List<PartitionResult> selected = response.topics().get(1).partitions();
        assertThat(selected).extracting(PartitionResult::error).containsExactly(Errors.NONE);
        assertThat(selected).extracting(PartitionResult::baseOffset).containsExactly(0L);
        assertThat(replicaManager.getReplicaOrException(bucket).getLocalLogEndOffset())
                .isEqualTo(1L);
        acknowledge(bucket);
        assertLogValue(bucket, later);
    }

    @ParameterizedTest
    @CsvSource({"1, 1, NONE", "-1, 0, REQUEST_TIMED_OUT"})
    void testOversizedPartitionDoesNotPreventAnotherPartitionFromAppending(
            short acks, int validPartition, Errors validPartitionResult) throws Exception {
        createTable("topic", 42L, Arrays.asList(TABLET_SERVER_ID, 2));
        byte[] payload = new byte[1200 * 1024];
        new Random(42).nextBytes(payload);
        int oversizedPartition = 1 - validPartition;
        PartitionWrite[] partitions = new PartitionWrite[2];
        partitions[validPartition] = good(validPartition);
        partitions[oversizedPartition] = record(oversizedPartition, payload);
        KafkaProduceResult result =
                backend()
                        .write(command(acks, 250, topic("topic", partitions)))
                        .get(10, TimeUnit.SECONDS);
        Errors[] errors = new Errors[2];
        errors[validPartition] = validPartitionResult;
        errors[oversizedPartition] = Errors.MESSAGE_TOO_LARGE;
        assertErrors(result, errors);
        assertThat(
                        replicaManager
                                .getReplicaOrException(new TableBucket(42L, validPartition))
                                .getLocalLogEndOffset())
                .isEqualTo(1L);
        assertThat(
                        replicaManager
                                .getReplicaOrException(new TableBucket(42L, oversizedPartition))
                                .getLocalLogEndOffset())
                .isZero();
    }

    @Test
    void testRevokedWritePermissionIsCheckedForEveryRequest() throws Exception {
        createTable("topic", 42L, Collections.singletonList(TABLET_SERVER_ID));
        boolean[] allowed = {true};
        FlussPrincipal principal = new FlussPrincipal("writer", "User");
        DefaultAuthorizer authorizer =
                new DefaultAuthorizer(
                        new AuthorizationPlugin.Context() {
                            @Override
                            public Configuration getConfiguration() {
                                return conf;
                            }

                            @Override
                            public Optional<ZooKeeperClient> getZooKeeperClient() {
                                return Optional.of(zkClient);
                            }
                        }) {
                    @Override
                    public void authorize(
                            Session session, OperationType operation, Resource resource) {
                        assertThat(session.getPrincipal()).isEqualTo(principal);
                        assertThat(session.getListenerName()).isEqualTo("KAFKA");
                        assertThat(session.getInetAddress())
                                .isEqualTo(InetAddress.getLoopbackAddress());
                        assertThat(operation).isEqualTo(OperationType.WRITE);
                        if (!allowed[0]) {
                            throw new AuthorizationException("Write denied");
                        }
                    }
                };
        GatewayKafkaProduceBackend backend =
                new GatewayKafkaProduceBackend(createTabletService(authorizer), mapper());
        backends.add(backend);
        try {
            KafkaProduceCommand command =
                    new KafkaProduceCommand(
                            (short) 1,
                            5000,
                            Collections.singletonList(topic("topic", good(0))),
                            "KAFKA",
                            InetAddress.getLoopbackAddress(),
                            principal);
            assertErrors(backend.write(command).join(), Errors.NONE);
            allowed[0] = false;
            assertErrors(backend.write(command).join(), Errors.TOPIC_AUTHORIZATION_FAILED);
            assertThat(
                            replicaManager
                                    .getReplicaOrException(new TableBucket(42L, 0))
                                    .getLocalLogEndOffset())
                    .isEqualTo(1L);
        } finally {
            authorizer.close();
        }
    }

    @Test
    void testInsufficientReplicasReleasesAllConvertedRecords() throws Exception {
        createTable("topic", 42L, Collections.singletonList(TABLET_SERVER_ID));
        createTable("other", 43L, Collections.singletonList(TABLET_SERVER_ID));
        KafkaProduceResult result =
                backend()
                        .write(
                                command(
                                        (short) -1,
                                        topic("topic", good(0), good(1)),
                                        topic("other", good(0))))
                        .join();
        assertErrors(result, Errors.NOT_ENOUGH_REPLICAS, Errors.NOT_ENOUGH_REPLICAS);
        assertThat(result.topics().get(1).partitions().get(0).error())
                .isEqualTo(Errors.NOT_ENOUGH_REPLICAS);
        assertThat(replicaManager.getMemorySegmentPool().usedPages()).isZero();
    }

    private void acknowledge(TableBucket bucket) throws Exception {
        CompletableFuture<Void> fetched = new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParams(2, Integer.MAX_VALUE),
                Collections.singletonMap(
                        bucket, new FetchReqInfo(bucket.getTableId(), 1L, Integer.MAX_VALUE)),
                null,
                ignored -> fetched.complete(null));
        fetched.get(10, TimeUnit.SECONDS);
    }

    private void assertLogValue(TableBucket bucket, byte[] expected) throws Exception {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> fetched =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParams(-1, Integer.MAX_VALUE),
                Collections.singletonMap(
                        bucket, new FetchReqInfo(bucket.getTableId(), 0L, Integer.MAX_VALUE)),
                null,
                fetched::complete);
        FetchLogResultForBucket result = fetched.get(10, TimeUnit.SECONDS).get(bucket);
        assertThat(result.failed()).isFalse();
        TableInfo table = replicaManager.getReplicaOrException(bucket).getTableInfo();
        Iterable<LogRecordBatch> batches = result.recordsOrEmpty().batches();
        assertThat(batches).hasSize(1);
        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                table.getRowType(),
                                table.getSchemaId(),
                                new TestingSchemaGetter(
                                        new SchemaInfo(table.getSchema(), table.getSchemaId())));
                CloseableIterator<LogRecord> records = batches.iterator().next().records(context)) {
            assertThat(records.next().getRow().getBytes(0)).isEqualTo(expected);
            assertThat(records.hasNext()).isFalse();
        }
    }

    private void createTable(String name, long tableId, List<Integer> replicas) throws Exception {
        TablePath path = TablePath.of("kafka", name);
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KAFKA_ENABLED.key(), "true");
        properties.put(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE.key(), "binary");
        registerTableInZkClient(
                path,
                Schema.newBuilder().column("_kafka_value", DataTypes.BYTES()).build(),
                tableId,
                Collections.emptyList(),
                properties);
        List<BucketMetadata> buckets = new ArrayList<>();
        for (int bucket = 0; bucket < 3; bucket++) {
            makeLeaderAndFollower(
                    Collections.singletonList(
                            new NotifyLeaderAndIsrData(
                                    PhysicalTablePath.of(path),
                                    new TableBucket(tableId, bucket),
                                    replicas,
                                    new LeaderAndIsr(
                                            TABLET_SERVER_ID,
                                            0,
                                            replicas,
                                            Collections.emptyList(),
                                            0,
                                            0),
                                    3,
                                    0L)));
            buckets.add(new BucketMetadata(bucket, TABLET_SERVER_ID, 0, replicas, replicas, 0));
        }
        TableInfo tableInfo =
                replicaManager.getReplicaOrException(new TableBucket(tableId, 0)).getTableInfo();
        serverMetadataCache.updateTableMetadata(new TableMetadata(tableInfo, buckets));
    }

    private GatewayKafkaProduceBackend backend() {
        GatewayKafkaProduceBackend backend =
                new GatewayKafkaProduceBackend(createTabletService(), mapper());
        backends.add(backend);
        return backend;
    }

    private static KafkaTopicMapper mapper() {
        Configuration config = new Configuration();
        config.set(ConfigOptions.KAFKA_DEFAULT_DATABASE, "kafka");
        return new KafkaTopicMapper(config);
    }

    private static KafkaProduceCommand command(short acks, TopicWrite... topics) {
        return command(acks, 30000, topics);
    }

    private static KafkaProduceCommand command(short acks, int timeoutMs, TopicWrite... topics) {
        return new KafkaProduceCommand(
                acks,
                timeoutMs,
                Arrays.asList(topics),
                "KAFKA",
                InetAddress.getLoopbackAddress(),
                FlussPrincipal.ANONYMOUS);
    }

    private static TopicWrite topic(String name, PartitionWrite... partitions) {
        return new TopicWrite(name, Arrays.asList(partitions));
    }

    private static PartitionWrite good(int id) {
        return record(id, new byte[] {65});
    }

    private static PartitionWrite record(int id, byte[] payload) {
        return new PartitionWrite(
                id,
                Collections.singletonList(
                        new Record(123L, null, ByteBuffer.wrap(payload), Collections.emptyList())));
    }

    private static void assertErrors(KafkaProduceResult result, Errors... errors) {
        assertThat(result.topics().get(0).partitions())
                .extracting(PartitionResult::error)
                .containsExactly(errors);
        result.topics()
                .forEach(
                        topic ->
                                topic.partitions()
                                        .forEach(
                                                partition -> {
                                                    if (partition.error() != Errors.NONE) {
                                                        assertThat(partition.baseOffset())
                                                                .isEqualTo(-1L);
                                                    }
                                                }));
    }
}
