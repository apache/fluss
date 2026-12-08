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

package org.apache.fluss.kafka;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.KafkaValueConversionLayout;
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.kafka.backend.produce.PartitionedWriteOptions;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceRequestData.PartitionProduceData;
import org.apache.kafka.common.message.ProduceRequestData.TopicProduceData;
import org.apache.kafka.common.message.ProduceResponseData.PartitionProduceResponse;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.fluss.kafka.KafkaSocketTestUtils.connect;
import static org.apache.fluss.kafka.KafkaSocketTestUtils.sendRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Real Kafka ingress, cross-server partition fanout, and native partitioned log readback. */
class KafkaPartitionedProduceITCase {
    private static final String DATABASE = "partitioned_produce";

    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(clusterConfig())
                    .setTabletServerListeners("FLUSS://localhost:0,KAFKA://localhost:0")
                    .build();

    @Test
    void testCrossLeaderFanoutValidationAndAliasedInputs() throws Exception {
        TablePath path = TablePath.of(DATABASE, "fanout");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, 1);
            try (KafkaProducer<byte[], byte[]> producer = producer("1")) {
                // Logical ingress exists before the first physical partition is created.
                assertThat(admin.listPartitionInfos(path).get()).isEmpty();
                assertThat(producer.partitionsFor(path.toString())).hasSize(1);
            }
            long tableId = admin.getTableInfo(path).get().getTableId();
            PartitionInfo a = createPartition(admin, path, "A");
            admin.alterTable(
                            path,
                            Collections.singletonList(TableChange.modifyBucketCount(3)),
                            false)
                    .get();
            PartitionInfo b = createPartition(admin, path, "B");
            assertThat(a.getBucketCount()).isOne();
            assertThat(b.getBucketCount()).isEqualTo(3);
            retry(
                    Duration.ofSeconds(30),
                    () -> {
                        // A fresh producer observes the current broker snapshot on every probe.
                        try (KafkaProducer<byte[], byte[]> producer = producer("1")) {
                            assertThat(producer.partitionsFor(path.toString())).hasSize(3);
                        }
                    });
            TableBucket aBucket = new TableBucket(tableId, a.getPartitionId(), 0);
            int aLeader = CLUSTER.waitAndGetLeader(aBucket);
            int ingress = 0;
            while (ingress < 3
                    && CLUSTER.waitAndGetLeader(
                                    new TableBucket(tableId, b.getPartitionId(), ingress))
                            == aLeader) {
                ingress++;
            }
            assertThat(ingress).isLessThan(3);
            TableBucket bBucket = new TableBucket(tableId, b.getPartitionId(), ingress);
            int bLeader = CLUSTER.waitAndGetLeader(bBucket);
            ServerNode entry =
                    CLUSTER.getTabletServerNodes("KAFKA").stream()
                            .filter(node -> node.id() != aLeader && node.id() != bLeader)
                            .findFirst()
                            .get();
            assertThat(
                            CLUSTER.getTabletServerById(entry.id())
                                    .getReplicaManager()
                                    .getReplica(aBucket))
                    .isInstanceOf(ReplicaManager.NoneReplica.class);
            assertThat(
                            CLUSTER.getTabletServerById(entry.id())
                                    .getReplicaManager()
                                    .getReplica(bBucket))
                    .isInstanceOf(ReplicaManager.NoneReplica.class);

            try (Socket socket = connect(entry, 15000)) {
                ProduceResponse mixed =
                        query(
                                socket,
                                topic(
                                        path.toString(),
                                        input(ingress, json(1, "A"), json(2, "B"), json(3, "A"))));
                assertResult(mixed, path.toString(), ingress, Errors.NONE);
                assertThat(read(connection, path, a, 0, 2)).containsExactly(1, 3);
                assertThat(read(connection, path, b, ingress, 1)).containsExactly(2);

                for (String invalid :
                        Arrays.asList("{\"seq\":6,\"dt\":null}", json(6, "__historical__"))) {
                    assertResult(
                            query(
                                    socket,
                                    topic(
                                            path.toString(),
                                            input(ingress, json(4, "A"), json(5, "B"), invalid))),
                            path.toString(),
                            ingress,
                            Errors.INVALID_RECORD);
                }
                assertResult(
                        query(
                                socket,
                                topic(
                                        path.toString(),
                                        input(ingress, json(7, "A"), json(8, "missing")))),
                        path.toString(),
                        ingress,
                        Errors.UNKNOWN_TOPIC_OR_PARTITION);
                // Error completion is the barrier: no target append has been submitted.
                assertThat(CLUSTER.waitAndGetLeaderReplica(aBucket).getLocalLogEndOffset())
                        .isEqualTo(2);
                assertThat(CLUSTER.waitAndGetLeaderReplica(bBucket).getLocalLogEndOffset()).isOne();

                ProduceResponse aliases =
                        query(
                                socket,
                                topic(
                                        path.toString(),
                                        input(0, json(10, "A")),
                                        input(1, json(11, "A"))),
                                topic(
                                        path.getTableName(),
                                        input(0, json(12, "A")),
                                        input(1, json(13, "A"))));
                assertThat(aliases.data().responses()).hasSize(2);
                for (String name : Arrays.asList(path.toString(), path.getTableName())) {
                    assertThat(aliases.data().responses().find(name).partitionResponses())
                            .hasSize(2);
                    assertResult(aliases, name, 0, Errors.NONE);
                    assertResult(aliases, name, 1, Errors.NONE);
                }
                List<Integer> rows = read(connection, path, a, 0, 6);
                assertThat(rows.subList(0, 2)).containsExactly(1, 3);
                assertThat(rows.subList(2, 6)).containsExactlyInAnyOrder(10, 11, 12, 13);
            }
        }
    }

    @Test
    void testProduceRefreshesMissingCachedLeader() throws Exception {
        TablePath path = TablePath.of(DATABASE, "refresh_leader");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, 1);
            PartitionInfo partition = createPartition(admin, path, "A");
            long tableId = admin.getTableInfo(path).get().getTableId();
            int leader =
                    CLUSTER.waitAndGetLeader(
                            new TableBucket(tableId, partition.getPartitionId(), 0));
            ServerNode ingress = CLUSTER.getTabletServerNodes("KAFKA").get(0);
            TabletServerMetadataCache cache =
                    CLUSTER.getTabletServerById(ingress.id()).getMetadataCache();
            PhysicalTablePath target = PhysicalTablePath.of(path, partition.getPartitionName());
            retry(
                    Duration.ofSeconds(30),
                    () -> assertCachedLeader(cache, target, OptionalInt.of(leader)));
            // Only the ingress loses the leader. ZooKeeper still has the original assignment.
            cache.updatePartitionMetadata(
                    new PartitionMetadata(
                            tableId,
                            partition.getPartitionName(),
                            partition.getPartitionId(),
                            Collections.singletonList(
                                    new BucketMetadata(
                                            0, null, null, Collections.singletonList(leader))),
                            1));
            assertCachedLeader(cache, target, OptionalInt.empty());
            try (Socket socket = connect(ingress, 15000)) {
                assertResult(
                        query(socket, topic(path.toString(), input(0, json(1, "A")))),
                        path.toString(),
                        0,
                        Errors.NONE);
            }
            assertCachedLeader(cache, target, OptionalInt.of(leader));
            assertThat(read(connection, path, partition, 0, 1)).containsExactly(1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "1", "all"})
    void testProducerUnknownOffsetsForSingleAndMultipleTargets(String acks) throws Exception {
        TablePath path = TablePath.of(DATABASE, "producer_" + acks);
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, "all".equals(acks) ? 3 : 1);
            PartitionInfo a = createPartition(admin, path, "A");
            PartitionInfo b = createPartition(admin, path, "B");
            long tableId = admin.getTableInfo(path).get().getTableId();
            if ("all".equals(acks)) {
                for (PartitionInfo partition : Arrays.asList(a, b)) {
                    TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), 0);
                    retry(
                            Duration.ofSeconds(30),
                            () ->
                                    assertThat(
                                                    CLUSTER.getZooKeeperClient()
                                                            .getLeaderAndIsr(bucket)
                                                            .get()
                                                            .isr())
                                            .hasSize(3));
                }
            }
            try (KafkaProducer<byte[], byte[]> producer = producer(acks)) {
                assertThat(producer.partitionsFor(path.toString())).hasSize(1);
                sendBatch(producer, path.toString(), json(1, "A"), json(2, "A"));
                // This read also waits for the unacknowledged first batch before the next batch.
                assertThat(read(connection, path, a, 0, 2)).containsExactly(1, 2);
                sendBatch(producer, path.toString(), json(3, "A"), json(4, "B"), json(5, "A"));
                assertThat(read(connection, path, a, 0, 4)).containsExactly(1, 2, 3, 5);
                assertThat(read(connection, path, b, 0, 1)).containsExactly(4);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(KafkaValueConversionType.class)
    void testMappedPartitionAndValueReadback(KafkaValueConversionType format) throws Exception {
        TablePath path = TablePath.of(DATABASE, "mapped_" + format.name());
        boolean nested = format == KafkaValueConversionType.PARSE_JSON;
        DataType valueType =
                nested
                        ? DataTypes.ROW(
                                DataTypes.FIELD("seq", DataTypes.INT()),
                                DataTypes.FIELD(
                                        "meta",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("region", DataTypes.STRING()))))
                        : format == KafkaValueConversionType.STRING
                                ? DataTypes.STRING()
                                : DataTypes.BYTES();
        String regionExpression =
                nested
                        ? "lower(_kafka_value.meta.region)"
                        : format == KafkaValueConversionType.STRING
                                ? "lower(_kafka_value)"
                                : "lower(header('x-region'))";
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("_kafka_value", valueType)
                                        .column("dt", DataTypes.STRING().copy(false))
                                        .column("region", DataTypes.STRING().copy(false))
                                        .column("_kafka_key", DataTypes.BYTES())
                                        .column("source_key", DataTypes.BYTES().copy(false))
                                        .build())
                        .partitionedBy("dt", "region", "source_key")
                        .distributedBy(2)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE, format)
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT,
                                KafkaValueConversionLayout.NESTED)
                        .property(
                                "table.kafka.partition.dt.value",
                                "date_format(metadata.timestamp,'yyyyMMdd','UTC')")
                        .property("table.kafka.partition.region.value", regionExpression)
                        .property("table.kafka.partition.source_key.value", "_kafka_key")
                        .build();
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin();
                KafkaProducer<byte[], byte[]> producer = producer("1")) {
            admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, true).get();
            admin.createTable(path, descriptor, false).get();
            String day = "20240101";
            List<String> regions = Arrays.asList("east", "west");
            Map<String, PartitionInfo> partitions = new HashMap<>();
            List<Future<RecordMetadata>> writes = new ArrayList<>();
            for (String region : regions) {
                Map<String, String> spec = new HashMap<>();
                spec.put("dt", day);
                spec.put("region", region);
                spec.put("source_key", "01");
                partitions.put(region, createPartition(admin, path, new PartitionSpec(spec)));
            }
            for (String region : regions) {
                String rawRegion = region.toUpperCase(Locale.ROOT);
                byte[] payload;
                if (nested) {
                    payload =
                            ("{\"seq\":7,\"meta\":{\"region\":\"" + rawRegion + "\"}}")
                                    .getBytes(StandardCharsets.UTF_8);
                } else if (format == KafkaValueConversionType.STRING) {
                    payload = rawRegion.getBytes(StandardCharsets.UTF_8);
                } else {
                    payload = new byte[] {0, (byte) 0xff, 7};
                }
                ProducerRecord<byte[], byte[]> record =
                        new ProducerRecord<>(
                                path.toString(), 1, 1704067200000L, new byte[] {1}, payload);
                if (format == KafkaValueConversionType.BINARY) {
                    record.headers().add("x-region", rawRegion.getBytes(StandardCharsets.UTF_8));
                }
                writes.add(producer.send(record));
            }
            producer.flush();
            for (Future<RecordMetadata> write : writes) {
                assertThat(write.get(30, TimeUnit.SECONDS).partition()).isEqualTo(1);
            }
            for (String region : regions) {
                List<String> storedRegions =
                        read(
                                connection,
                                path,
                                partitions.get(region),
                                1,
                                1,
                                row -> {
                                    assertThat(row.getString(1).toString()).isEqualTo(day);
                                    assertThat(row.getBytes(4)).containsExactly((byte) 1);
                                    if (nested) {
                                        InternalRow value = row.getRow(0, 2);
                                        assertThat(value.getInt(0)).isEqualTo(7);
                                        assertThat(value.getRow(1, 1).getString(0).toString())
                                                .isEqualTo(region.toUpperCase(Locale.ROOT));
                                    } else if (format == KafkaValueConversionType.STRING) {
                                        assertThat(row.getString(0).toString())
                                                .isEqualTo(region.toUpperCase(Locale.ROOT));
                                    } else {
                                        assertThat(row.getBytes(0))
                                                .containsExactly((byte) 0, (byte) 0xff, (byte) 7);
                                    }
                                    return row.getString(2).toString();
                                });
                assertThat(storedRegions).containsExactly(region);
            }
        }
    }

    private static void assertCachedLeader(
            TabletServerMetadataCache cache, PhysicalTablePath target, OptionalInt leader) {
        assertThat(
                        cache.getPartitionMetadata(target)
                                .map(PartitionMetadata::getBucketMetadataList)
                                .map(buckets -> buckets.get(0).getLeaderId()))
                .contains(leader);
    }

    private static void createTable(Admin admin, TablePath path, int replication) throws Exception {
        admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("seq", DataTypes.INT())
                                                .column("dt", DataTypes.STRING())
                                                .build())
                                .partitionedBy("dt")
                                .distributedBy(1)
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, replication)
                                .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                                .build(),
                        false)
                .get();
        CLUSTER.waitUntilAllGatewayHasSameMetadata();
    }

    private static PartitionInfo createPartition(Admin admin, TablePath path, String value)
            throws Exception {
        return createPartition(
                admin, path, new PartitionSpec(Collections.singletonMap("dt", value)));
    }

    private static PartitionInfo createPartition(Admin admin, TablePath path, PartitionSpec spec)
            throws Exception {
        admin.createPartition(path, spec, false).get();
        PartitionInfo partition = admin.listPartitionInfos(path, spec).get().get(0);
        long tableId = admin.getTableInfo(path).get().getTableId();
        for (int bucket = 0; bucket < partition.getBucketCount(); bucket++) {
            CLUSTER.waitUntilAllReplicaReady(
                    new TableBucket(tableId, partition.getPartitionId(), bucket));
        }
        CLUSTER.waitUntilAllGatewayHasSameMetadata();
        return partition;
    }

    private static String json(int sequence, String partition) {
        return "{\"seq\":" + sequence + ",\"dt\":\"" + partition + "\"}";
    }

    private static PartitionProduceData input(int ingress, String... values) {
        SimpleRecord[] records =
                Arrays.stream(values)
                        .map(value -> new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)))
                        .toArray(SimpleRecord[]::new);
        return new PartitionProduceData()
                .setIndex(ingress)
                .setRecords(MemoryRecords.withRecords(Compression.NONE, records));
    }

    private static TopicProduceData topic(String name, PartitionProduceData... partitions) {
        return new TopicProduceData().setName(name).setPartitionData(Arrays.asList(partitions));
    }

    private static ProduceResponse query(Socket socket, TopicProduceData... topics)
            throws Exception {
        return (ProduceResponse)
                sendRequest(
                        socket,
                        new ProduceRequest(
                                new ProduceRequestData()
                                        .setAcks((short) 1)
                                        .setTimeoutMs(10000)
                                        .setTopicData(
                                                new ProduceRequestData.TopicProduceDataCollection(
                                                        Arrays.asList(topics).iterator())),
                                (short) 9));
    }

    private static void assertResult(
            ProduceResponse response, String topic, int ingress, Errors expected) {
        PartitionProduceResponse partition =
                response.data().responses().find(topic).partitionResponses().stream()
                        .filter(result -> result.index() == ingress)
                        .findFirst()
                        .get();
        assertThat(partition.errorCode())
                .as("%s-%s: %s", topic, ingress, partition.errorMessage())
                .isEqualTo(expected.code());
        assertThat(partition.baseOffset()).isEqualTo(-1L);
    }

    private static void sendBatch(
            KafkaProducer<byte[], byte[]> producer, String topic, String... values)
            throws Exception {
        List<Future<RecordMetadata>> writes = new ArrayList<>();
        for (String value : values) {
            writes.add(
                    producer.send(
                            new ProducerRecord<>(
                                    topic, 0, null, value.getBytes(StandardCharsets.UTF_8))));
        }
        producer.flush();
        for (Future<RecordMetadata> write : writes) {
            RecordMetadata metadata = write.get(30, TimeUnit.SECONDS);
            assertThat(metadata.hasOffset()).isFalse();
            assertThat(metadata.offset()).isEqualTo(-1L);
        }
    }

    private static List<Integer> read(
            Connection connection,
            TablePath path,
            PartitionInfo partition,
            int bucket,
            int expected)
            throws Exception {
        return read(
                connection,
                path,
                partition,
                bucket,
                expected,
                row -> {
                    assertThat(row.getString(1).toString()).isEqualTo(partition.getPartitionName());
                    return row.getInt(0);
                });
    }

    private static <T> List<T> read(
            Connection connection,
            TablePath path,
            PartitionInfo partition,
            int bucket,
            int expected,
            Function<InternalRow, T> project)
            throws Exception {
        try (Table table = connection.getTable(path);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(partition.getPartitionId(), bucket);
            List<T> rows = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (rows.size() < expected && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    assertThat(record.logOffset()).isEqualTo(rows.size());
                    rows.add(project.apply(record.getRow()));
                }
            }
            assertThat(rows).hasSize(expected);
            return rows;
        }
    }

    private static KafkaProducer<byte[], byte[]> producer(String acks) {
        ServerNode node = CLUSTER.getTabletServerNodes("KAFKA").get(0);
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, node.host() + ":" + node.port());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.ACKS_CONFIG, acks);
        config.put(ProducerConfig.RETRIES_CONFIG, 0);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 60000L);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 90000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);
        return new KafkaProducer<>(config);
    }

    private static Configuration clusterConfig() {
        Configuration config = new Configuration();
        config.set(ConfigOptions.KAFKA_ENABLED, true);
        config.set(ConfigOptions.KAFKA_DEFAULT_DATABASE, DATABASE);
        config.set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1);
        config.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1);
        // Leave room for all four alias inputs to reserve their small payloads concurrently.
        config.set(PartitionedWriteOptions.MAX_DECODED_BYTES, MemorySize.ofMebiBytes(4));
        config.set(PartitionedWriteOptions.MAX_OUTPUT_BYTES, MemorySize.ofMebiBytes(4));
        return config;
    }
}
