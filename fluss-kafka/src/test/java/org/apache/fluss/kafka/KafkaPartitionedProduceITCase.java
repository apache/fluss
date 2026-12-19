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
import org.apache.fluss.client.table.BucketCalculator;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.KafkaValueConversionLayout;
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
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
import org.apache.kafka.common.message.ProduceResponseData.TopicProduceResponse;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.SimpleRecord;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.fluss.kafka.KafkaSocketTestUtils.connect;
import static org.apache.fluss.kafka.KafkaSocketTestUtils.sendRequest;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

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

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testMixedProduceRoutesThreeIngressPartitionsAndIsolatesMissingTopic() throws Exception {
        TablePath partitioned = tableNames.tablePath(DATABASE, "partitioned");
        TablePath direct = tableNames.tablePath(DATABASE, "direct");
        TablePath missing = tableNames.tablePath(DATABASE, "missing");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, partitioned, 3);
            PartitionInfo partition = createPartition(admin, partitioned, "A");
            admin.createTable(
                            direct,
                            TableDescriptor.builder()
                                    .schema(
                                            Schema.newBuilder()
                                                    .column("seq", DataTypes.INT())
                                                    .build())
                                    .distributedBy(1)
                                    .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                                    .build(),
                            false)
                    .get();
            TableBucket directBucket =
                    new TableBucket(admin.getTableInfo(direct).get().getTableId(), 0);
            CLUSTER.waitUntilAllReplicaReady(directBucket);
            int leader = CLUSTER.waitAndGetLeader(directBucket);
            ServerNode entry =
                    CLUSTER.getTabletServerNodes("KAFKA").stream()
                            .filter(node -> node.id() == leader)
                            .findFirst()
                            .get();
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(
                                            CLUSTER.getTabletServerById(leader)
                                                    .getMetadataCache()
                                                    .getKafkaPartitionedTableInfo(partitioned))
                                    .isPresent());
            try (Socket socket = connect(entry, 15000)) {
                ProduceResponse response =
                        produce(
                                socket,
                                topicData(
                                        partitioned,
                                        partitionData(0, json(7, "A")),
                                        partitionData(1, json(8, "A")),
                                        partitionData(2, json(9, "A"))),
                                topicData(missing, partitionData(0, "{}")),
                                topicData(direct, partitionData(0, "{\"seq\":8}")));
                assertThat(response.data().responses())
                        .extracting(TopicProduceResponse::name)
                        .containsExactly(
                                partitioned.toString(), missing.toString(), direct.toString());
                assertThat(response.data().responses())
                        .flatExtracting(TopicProduceResponse::partitionResponses)
                        .extracting(
                                PartitionProduceResponse::index,
                                PartitionProduceResponse::errorCode,
                                PartitionProduceResponse::baseOffset)
                        .containsExactly(
                                tuple(0, Errors.NONE.code(), -1L),
                                tuple(1, Errors.NONE.code(), -1L),
                                tuple(2, Errors.NONE.code(), -1L),
                                tuple(0, Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), -1L),
                                tuple(0, Errors.NONE.code(), 0L));
            }
            for (int bucket = 0; bucket < 3; bucket++) {
                assertThat(
                                read(
                                        connection,
                                        partitioned,
                                        partition,
                                        bucket,
                                        1,
                                        row -> row.getInt(0)))
                        .containsExactly(7 + bucket);
            }
            assertThat(CLUSTER.waitAndGetLeaderReplica(directBucket).getLocalLogEndOffset())
                    .isEqualTo(1L);
        }
    }

    @Test
    void testBatchRoutesToDifferentPartitionLeadersAfterRescaling() throws Exception {
        TablePath path = tableNames.tablePath(DATABASE, "fanout");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, 1);
            long tableId = admin.getTableInfo(path).get().getTableId();
            PartitionInfo a = createPartition(admin, path, "A");
            admin.alterTable(
                            path,
                            Collections.singletonList(TableChange.modifyBucketCount(3)),
                            false)
                    .get();
            PartitionInfo b = createPartition(admin, path, "B");
            TableBucket aBucket = new TableBucket(tableId, a.getPartitionId(), 0);
            int aLeader = CLUSTER.waitAndGetLeader(aBucket);
            int ingress = 1;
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
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(
                                            CLUSTER.getTabletServerById(entry.id())
                                                    .getMetadataCache()
                                                    .getKafkaPartitionedTableInfo(path))
                                    .map(TableInfo::getNumBuckets)
                                    .contains(3));
            try (Socket socket = connect(entry, 15000)) {
                assertProduceResult(
                        socket,
                        path,
                        ingress,
                        Errors.NONE,
                        json(1, "A"),
                        json(2, "B"),
                        json(3, "A"));
                assertThat(read(connection, path, a, 0, 2, row -> row.getInt(0)))
                        .containsExactly(1, 3);
                assertThat(read(connection, path, b, ingress, 1, row -> row.getInt(0)))
                        .containsExactly(2);

                assertProduceResult(
                        socket,
                        path,
                        ingress,
                        Errors.INVALID_RECORD,
                        json(4, "A"),
                        "{\"dt\":null}");
                assertProduceResult(
                        socket,
                        path,
                        ingress,
                        Errors.INVALID_RECORD,
                        json(4, "A"),
                        json(5, "__historical__"));
                assertProduceResult(
                        socket,
                        path,
                        ingress,
                        Errors.UNKNOWN_TOPIC_OR_PARTITION,
                        json(4, "A"),
                        json(5, "missing"));
                assertThat(CLUSTER.waitAndGetLeaderReplica(aBucket).getLocalLogEndOffset())
                        .isEqualTo(2);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMappedPartitionAndValueReadback(boolean useFunctions) throws Exception {
        TablePath path = tableNames.tablePath(DATABASE, "mapped_parse_json");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column(
                                                "_kafka_value",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD("seq", DataTypes.INT()),
                                                        DataTypes.FIELD(
                                                                "meta",
                                                                DataTypes.ROW(
                                                                        DataTypes.FIELD(
                                                                                "region",
                                                                                DataTypes
                                                                                        .STRING())))))
                                        .column(
                                                "dt",
                                                (useFunctions
                                                                ? DataTypes.STRING()
                                                                : DataTypes.BIGINT())
                                                        .copy(false))
                                        .column("region", DataTypes.STRING().copy(false))
                                        .column("_kafka_key", DataTypes.BYTES())
                                        .column("source_key", DataTypes.BYTES().copy(false))
                                        .build())
                        .partitionedBy("dt", "region", "source_key")
                        .distributedBy(2)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE,
                                KafkaValueConversionType.PARSE_JSON)
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT,
                                KafkaValueConversionLayout.NESTED)
                        .property(
                                "table.kafka.partition.dt.value",
                                useFunctions
                                        ? "date_format(metadata.timestamp, 'yyyyMMdd')"
                                        : "metadata.timestamp")
                        .property(
                                "table.kafka.partition.region.value",
                                useFunctions
                                        ? "lower(_kafka_value.meta.region)"
                                        : "_kafka_value.meta.region")
                        .property("table.kafka.partition.source_key.value", "_kafka_key")
                        .build();
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin();
                KafkaProducer<byte[], byte[]> producer = producer()) {
            admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, true).get();
            admin.createTable(path, descriptor, false).get();
            long timestamp = 1704067200000L;
            String day = useFunctions ? "20240101" : Long.toString(timestamp);
            String rawRegion = useFunctions ? "EAST" : "east";
            Map<String, String> spec = new HashMap<>();
            spec.put("dt", day);
            spec.put("region", "east");
            spec.put("source_key", "01");
            PartitionInfo partition = createPartition(admin, path, new PartitionSpec(spec));

            byte[] value =
                    ("{\"seq\":7,\"meta\":{\"region\":\"" + rawRegion + "\"}}")
                            .getBytes(StandardCharsets.UTF_8);
            RecordMetadata metadata =
                    producer.send(
                                    new ProducerRecord<>(
                                            path.toString(), 1, timestamp, new byte[] {1}, value))
                            .get(30, TimeUnit.SECONDS);
            assertThat(metadata.hasOffset()).isFalse();
            assertThat(
                            read(
                                    connection,
                                    path,
                                    partition,
                                    1,
                                    1,
                                    row -> {
                                        if (useFunctions) {
                                            assertThat(row.getString(1).toString()).isEqualTo(day);
                                        } else {
                                            assertThat(row.getLong(1)).isEqualTo(timestamp);
                                        }
                                        assertThat(row.getString(2).toString()).isEqualTo("east");
                                        assertThat(row.getBytes(4)).containsExactly((byte) 1);
                                        InternalRow payload = row.getRow(0, 2);
                                        assertThat(payload.getRow(1, 1).getString(0).toString())
                                                .isEqualTo(rawRegion);
                                        return payload.getInt(0);
                                    }))
                    .containsExactly(7);
        }
    }

    @Test
    void testBucketKeyRoutesRecordsByBucketKeyInsteadOfIngressPartition() throws Exception {
        TablePath path = tableNames.tablePath(DATABASE, "bucket_key");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, 3, "seq");
            TableInfo tableInfo = admin.getTableInfo(path).get();
            PartitionInfo partition = createPartition(admin, path, "A");
            int[] seqForBucket = findSeqForBuckets(tableInfo, 3);
            ServerNode entry = CLUSTER.getTabletServerNodes("KAFKA").get(0);
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(
                                            CLUSTER.getTabletServerById(entry.id())
                                                    .getMetadataCache()
                                                    .getKafkaPartitionedTableInfo(path))
                                    .isPresent());
            try (Socket socket = connect(entry, 15000)) {
                // Send records for all 3 bucket-key targets through a single ingress partition 0,
                // plus another record through ingress partition 2 targeting bucket 0.
                assertProduceResult(
                        socket,
                        path,
                        0,
                        Errors.NONE,
                        json(seqForBucket[0], "A"),
                        json(seqForBucket[1], "A"),
                        json(seqForBucket[2], "A"),
                        json(seqForBucket[1], "A"));
                assertProduceResult(socket, path, 2, Errors.NONE, json(seqForBucket[0], "A"));

                // A null bucket key rejects the whole batch without appending valid sibling rows.
                assertProduceResult(
                        socket,
                        path,
                        0,
                        Errors.INVALID_RECORD,
                        json(seqForBucket[2], "A"),
                        "{\"seq\":null,\"dt\":\"A\"}");
            }
            assertThat(read(connection, path, partition, 0, 2, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[0], seqForBucket[0]);
            assertThat(read(connection, path, partition, 1, 2, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[1], seqForBucket[1]);
            assertThat(read(connection, path, partition, 2, 1, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[2]);
            TableBucket bucket2 =
                    new TableBucket(tableInfo.getTableId(), partition.getPartitionId(), 2);
            assertThat(CLUSTER.waitAndGetLeaderReplica(bucket2).getLocalLogEndOffset())
                    .isEqualTo(1L);
        }
    }

    @Test
    void testBucketKeyRoutesAcrossRescaledPartitions() throws Exception {
        TablePath path = tableNames.tablePath(DATABASE, "bucket_key_rescaled");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            createTable(admin, path, 1, "seq");
            PartitionInfo a = createPartition(admin, path, "A");
            admin.alterTable(
                            path,
                            Collections.singletonList(TableChange.modifyBucketCount(3)),
                            false)
                    .get();
            TableInfo tableInfo = admin.getTableInfo(path).get();
            PartitionInfo b = createPartition(admin, path, "B");
            int[] seqForBucket = findSeqForBuckets(tableInfo, 3);
            ServerNode entry = CLUSTER.getTabletServerNodes("KAFKA").get(0);
            retry(
                    Duration.ofSeconds(30),
                    () ->
                            assertThat(
                                            CLUSTER.getTabletServerById(entry.id())
                                                    .getMetadataCache()
                                                    .getKafkaPartitionedTableInfo(path))
                                    .map(TableInfo::getNumBuckets)
                                    .contains(3));
            try (Socket socket = connect(entry, 15000)) {
                assertProduceResult(
                        socket,
                        path,
                        0,
                        Errors.NONE,
                        json(seqForBucket[2], "A"),
                        json(seqForBucket[1], "B"),
                        json(seqForBucket[2], "B"));
            }
            assertThat(read(connection, path, a, 0, 1, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[2]);
            assertThat(read(connection, path, b, 1, 1, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[1]);
            assertThat(read(connection, path, b, 2, 1, row -> row.getInt(0)))
                    .containsExactly(seqForBucket[2]);
        }
    }

    @Test
    void testCompositeBucketKeyRouting() throws Exception {
        TablePath path = tableNames.tablePath(DATABASE, "composite_bucket_key");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("tenant", DataTypes.STRING())
                                        .column("seq", DataTypes.INT())
                                        .column("dt", DataTypes.STRING())
                                        .build())
                        .partitionedBy("dt")
                        .distributedBy(3, "tenant", "seq")
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .build();
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin();
                KafkaProducer<byte[], byte[]> producer = producer()) {
            admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, true).get();
            admin.createTable(path, descriptor, false).get();
            CLUSTER.waitUntilAllGatewayHasSameMetadata();
            TableInfo tableInfo = admin.getTableInfo(path).get();
            PartitionInfo partition = createPartition(admin, path, "A");
            BucketCalculator calculator = BucketCalculator.forAppendRow(tableInfo);
            int expectedBucket =
                    calculator.getBucketId(
                            calculator.encodeKey(
                                    GenericRow.of(
                                            BinaryString.fromString("t1"),
                                            42,
                                            BinaryString.fromString("A"))),
                            3);
            int ingressPartition = (expectedBucket + 1) % 3;
            byte[] payload =
                    "{\"tenant\":\"t1\",\"seq\":42,\"dt\":\"A\"}".getBytes(StandardCharsets.UTF_8);
            RecordMetadata metadata =
                    producer.send(
                                    new ProducerRecord<>(
                                            path.toString(), ingressPartition, null, payload))
                            .get(30, TimeUnit.SECONDS);
            assertThat(metadata.hasOffset()).isFalse();
            assertThat(
                            read(
                                    connection,
                                    path,
                                    partition,
                                    expectedBucket,
                                    1,
                                    row -> row.getString(0).toString() + ":" + row.getInt(1)))
                    .containsExactly("t1:42");
        }
    }

    private static void createTable(Admin admin, TablePath path, int buckets) throws Exception {
        createTable(admin, path, buckets, new String[0]);
    }

    private static void createTable(Admin admin, TablePath path, int buckets, String... bucketKeys)
            throws Exception {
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
                                .distributedBy(buckets, bucketKeys)
                                .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                                .build(),
                        false)
                .get();
        CLUSTER.waitUntilAllGatewayHasSameMetadata();
    }

    private static int[] findSeqForBuckets(TableInfo tableInfo, int bucketCount) {
        BucketCalculator calculator = BucketCalculator.forAppendRow(tableInfo);
        int[] seqs = new int[bucketCount];
        Arrays.fill(seqs, -1);
        int found = 0;
        for (int candidate = 0; found < bucketCount; candidate++) {
            int bucket =
                    calculator.getBucketId(
                            calculator.encodeKey(
                                    GenericRow.of(candidate, BinaryString.fromString("A"))),
                            bucketCount);
            if (seqs[bucket] == -1) {
                seqs[bucket] = candidate;
                found++;
            }
        }
        return seqs;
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
        CLUSTER.waitUntilTablePartitionReady(tableId, partition.getPartitionId());
        return partition;
    }

    private static String json(int sequence, String partition) {
        return "{\"seq\":" + sequence + ",\"dt\":\"" + partition + "\"}";
    }

    private static void assertProduceResult(
            Socket socket, TablePath path, int ingress, Errors expected, String... values)
            throws Exception {
        ProduceResponse response = produce(socket, topicData(path, partitionData(ingress, values)));
        PartitionProduceResponse result =
                response.data().responses().find(path.toString()).partitionResponses().get(0);
        assertThat(result.index()).isEqualTo(ingress);
        assertThat(result.errorCode()).as("%s", result.errorMessage()).isEqualTo(expected.code());
        assertThat(result.baseOffset()).isEqualTo(-1L);
    }

    private static TopicProduceData topicData(TablePath path, PartitionProduceData... partitions) {
        return new TopicProduceData()
                .setName(path.toString())
                .setPartitionData(Arrays.asList(partitions));
    }

    private static PartitionProduceData partitionData(int ingress, String... values) {
        SimpleRecord[] records =
                Arrays.stream(values)
                        .map(value -> new SimpleRecord(value.getBytes(StandardCharsets.UTF_8)))
                        .toArray(SimpleRecord[]::new);
        return new PartitionProduceData()
                .setIndex(ingress)
                .setRecords(MemoryRecords.withRecords(Compression.NONE, records));
    }

    private static ProduceResponse produce(Socket socket, TopicProduceData... topics)
            throws Exception {
        ProduceRequestData request =
                new ProduceRequestData().setAcks((short) 1).setTimeoutMs(10000);
        Collections.addAll(request.topicData(), topics);
        return (ProduceResponse) sendRequest(socket, new ProduceRequest(request, (short) 9));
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
                    rows.add(project.apply(record.getRow()));
                }
            }
            assertThat(rows).hasSize(expected);
            return rows;
        }
    }

    private static KafkaProducer<byte[], byte[]> producer() {
        ServerNode node = CLUSTER.getTabletServerNodes("KAFKA").get(0);
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, node.host() + ":" + node.port());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        config.put(ProducerConfig.ACKS_CONFIG, "1");
        config.put(ProducerConfig.RETRIES_CONFIG, 0);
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
        return config;
    }
}
