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

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.transcode.KafkaPartitionedLogEncoder.EncodedTarget;
import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests partition extraction, physical routing, input ordering and prepared-batch ownership. */
class KafkaPartitionedLogEncoderTest {
    private final BufferAllocator allocator = BufferAllocatorUtil.createBufferAllocator(null);
    private final LazyMemorySegmentPool memoryPool =
            LazyMemorySegmentPool.createServerBufferPool(new Configuration());
    private final KafkaPartitionedLogEncoder encoder =
            new KafkaPartitionedLogEncoder(allocator, memoryPool);

    @AfterEach
    void closeEncoder() throws Exception {
        IOUtils.closeAll(encoder, allocator, memoryPool);
    }

    @Test
    void testBatchResolutionAndActualPartitionBucketCountsPreserveOrder() throws Exception {
        TableInfo table = table(false);
        AtomicInteger resolutions = new AtomicInteger();
        List<EncodedTarget> targets =
                encoder.encode(
                        5,
                        Arrays.asList(record("a", 1, 10), record("b", 2, 20), record("a", 1, 11)),
                        table,
                        names -> {
                            resolutions.incrementAndGet();
                            assertThat(names).containsExactly("a$1", "b$2");
                            return partitions();
                        },
                        10,
                        1024 * 1024,
                        1024 * 1024);
        try {
            assertThat(resolutions).hasValue(1);
            assertThat(targets).hasSize(2);
            assertThat(targets.get(0).tableBucket()).isEqualTo(new TableBucket(42, 101L, 1));
            assertThat(targets.get(0).routingBucketCount()).isEqualTo(2);
            assertThat(targets.get(0).leaderId()).hasValue(11);
            assertThat(targets.get(1).tableBucket()).isEqualTo(new TableBucket(42, 102L, 5));
            assertThat(targets.get(1).routingBucketCount()).isEqualTo(8);
            assertThat(readIds(targets.get(0), table, 5)).containsExactly(10, 11);
            assertThat(readIds(targets.get(1), table, 5)).containsExactly(20);
            assertThat(memoryPool.availableMemory()).isLessThan(memoryPool.totalSize());
        } finally {
            targets.forEach(EncodedTarget::close);
        }
        targets.forEach(EncodedTarget::close);
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
        assertThatThrownBy(() -> targets.get(0).encodedRecords().records())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testNativeBucketKeysUseEachPhysicalPartitionsBucketCount() throws Exception {
        TableInfo table = table(true);
        KeyEncoder bucketKey =
                KeyEncoder.ofBucketKeyEncoder(table.getRowType(), table.getBucketKeys(), null);
        BucketingFunction bucketing = BucketingFunction.of(null);
        List<Record> input = new ArrayList<>();
        Map<TableBucket, List<Integer>> expected = new LinkedHashMap<>();
        for (int id = 0; id < 32; id++) {
            String day = id % 2 == 0 ? "a" : "b";
            int region = id % 2 == 0 ? 1 : 2;
            int count = id % 2 == 0 ? 2 : 8;
            long partitionId = id % 2 == 0 ? 101L : 102L;
            int bucket =
                    bucketing.bucketing(
                            bucketKey.encodeKey(
                                    GenericRow.of(BinaryString.fromString(day), region, id)),
                            count);
            input.add(record(day, region, id));
            expected.computeIfAbsent(
                            new TableBucket(42, partitionId, bucket), ignored -> new ArrayList<>())
                    .add(id);
        }
        List<EncodedTarget> targets =
                encoder.encode(
                        5, input, table, names -> partitions(), 20, 1024 * 1024, 1024 * 1024);
        try {
            assertThat(targets).hasSize(expected.size());
            for (EncodedTarget target : targets) {
                assertThat(readIds(target, table, 5))
                        .containsExactlyElementsOf(expected.remove(target.tableBucket()));
                assertThat(target.routingBucketCount())
                        .isEqualTo(target.tableBucket().getPartitionId() == 101L ? 2 : 8);
            }
            assertThat(expected).isEmpty();
        } finally {
            targets.forEach(EncodedTarget::close);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"region\":1,\"id\":2}",
                "{\"day\":null,\"region\":1,\"id\":2}",
                "{\"day\":\"a\",\"region\":\"invalid\",\"id\":2}",
                "{\"day\":\"a/b\",\"region\":1,\"id\":2}"
            })
    void testInvalidPartitionRejectsWholeInputBeforeResolution(String invalid) {
        AtomicInteger resolutions = new AtomicInteger();
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record(invalid)),
                                        table(false),
                                        names -> {
                                            resolutions.incrementAndGet();
                                            return partitions();
                                        },
                                        10,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(KafkaRecordEncodingException.class);
        assertThat(resolutions).hasValue(0);
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
    }

    @Test
    void testMissingPartitionDoesNotEncodeAnyTarget() {
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record("missing", 2, 2)),
                                        table(false),
                                        names -> partitions(),
                                        10,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(KafkaRecordEncodingException.class)
                .hasMessageContaining("does not exist");
        assertThat(allocator.getAllocatedMemory()).isZero();
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(ints = {0, -1})
    void testUnavailableActualBucketCountIsNotInferred(Integer count) {
        PartitionMetadata partition =
                new PartitionMetadata(
                        42, "a$1", 101, partitions().get("a$1").getBucketMetadataList(), count);
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Collections.singletonList(record("a", 1, 1)),
                                        table(false),
                                        names -> Collections.singletonMap("a$1", partition),
                                        10,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(LeaderNotAvailableException.class)
                .hasMessageContaining("actual bucket count");
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    @Test
    void testChangedTableIdentityIsRejected() {
        PartitionMetadata partition =
                new PartitionMetadata(99, "a$1", 101, Collections.emptyList(), 2);
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Collections.singletonList(record("a", 1, 1)),
                                        table(false),
                                        names -> Collections.singletonMap("a$1", partition),
                                        10,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(UnknownTableOrBucketException.class);
    }

    @Test
    void testAbsentLeaderRemainsAvailableForPreSubmitRefresh() throws Exception {
        PartitionMetadata partition =
                new PartitionMetadata(42, "a$1", 101, Collections.emptyList(), 2);
        List<EncodedTarget> targets =
                encoder.encode(
                        5,
                        Collections.singletonList(record("a", 1, 1)),
                        table(false),
                        names -> Collections.singletonMap("a$1", partition),
                        10,
                        1024 * 1024,
                        1024 * 1024);
        try {
            assertThat(targets.get(0).leaderId()).isEmpty();
            assertThat(targets.get(0).tableBucket()).isEqualTo(new TableBucket(42, 101L, 1));
        } finally {
            targets.forEach(EncodedTarget::close);
        }
    }

    @Test
    void testTargetLimitRejectsBeforeAllocatingArrow() {
        List<Record> records = new ArrayList<>();
        for (int id = 0; id < 32; id++) {
            records.add(record("a", 1, id));
        }
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        records,
                                        table(true),
                                        names -> partitions(),
                                        1,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("physical write targets");
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    @Test
    void testWideSchemaSmallInputIsRejectedByDecodedBudgetBeforeParsing() {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("day", DataTypes.STRING())
                        .column("region", DataTypes.INT());
        for (int column = 0; column < 200; column++) {
            schema.column("field_" + column, DataTypes.STRING());
        }
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema.build())
                        .partitionedBy("day", "region")
                        .distributedBy(2)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_WRITE_MODE, "partitioned-ingest")
                        .property(ConfigOptions.TABLE_KAFKA_INGRESS_PARTITIONS, 6)
                        .build();
        TableInfo table =
                TableInfo.of(TablePath.of("fluss", "wide"), 99, 1, descriptor, null, 1L, 1L);
        AtomicInteger resolutions = new AtomicInteger();
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Collections.singletonList(record("{")),
                                        table,
                                        names -> {
                                            resolutions.incrementAndGet();
                                            return partitions();
                                        },
                                        10,
                                        1024 * 1024,
                                        1024))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("Estimated decoded Kafka rows");
        assertThat(resolutions).hasValue(0);
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    @Test
    void testDecodedBudgetAccountsForEveryRowBeforeResolvingPartitions() {
        AtomicInteger resolutions = new AtomicInteger();
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record("a", 1, 2)),
                                        table(false),
                                        names -> {
                                            resolutions.incrementAndGet();
                                            return partitions();
                                        },
                                        10,
                                        1024 * 1024,
                                        1024))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("Estimated decoded Kafka rows");
        assertThat(resolutions).hasValue(0);
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    @Test
    void testOutputLimitReleasesEarlierAndCurrentBatches() throws Exception {
        TableInfo table = table(false);
        List<EncodedTarget> first =
                encoder.encode(
                        5,
                        Collections.singletonList(record("a", 1, 1)),
                        table,
                        names -> partitions(),
                        10,
                        1024 * 1024,
                        1024 * 1024);
        long limit = first.get(0).encodedRecords().records().sizeInBytes();
        first.forEach(EncodedTarget::close);
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record("b", 2, 2)),
                                        table,
                                        names -> partitions(),
                                        10,
                                        limit,
                                        1024 * 1024))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("output exceeds");
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
        encoder.close();
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    private static List<Integer> readIds(EncodedTarget target, TableInfo table, int kafkaPartition)
            throws Exception {
        List<Integer> result = new ArrayList<>();
        assertThat(target.encodedRecords().records().batches()).hasSize(1);
        LogRecordBatch batch = target.encodedRecords().records().batches().iterator().next();
        batch.ensureValid();
        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                table.getRowType(),
                                table.getSchemaId(),
                                new TestingSchemaGetter(
                                        new SchemaInfo(table.getSchema(), table.getSchemaId())));
                CloseableIterator<LogRecord> records = batch.records(context)) {
            while (records.hasNext()) {
                InternalRow row = records.next().getRow();
                result.add(row.getInt(2));
                assertThat(row.getRow(3, 3).getInt(2)).isEqualTo(kafkaPartition);
            }
        }
        return result;
    }

    private static Map<String, PartitionMetadata> partitions() {
        Map<String, PartitionMetadata> result = new LinkedHashMap<>();
        result.put("a$1", partition("a$1", 101, 2));
        result.put("b$2", partition("b$2", 102, 8));
        return result;
    }

    private static PartitionMetadata partition(String name, long id, int count) {
        List<BucketMetadata> buckets = new ArrayList<>();
        for (int bucket = 0; bucket < count; bucket++) {
            buckets.add(
                    new BucketMetadata(
                            bucket, bucket + 10, 0, Collections.singletonList(bucket + 10)));
        }
        return new PartitionMetadata(42, name, id, buckets, count);
    }

    private static TableInfo table(boolean keyed) {
        Schema schema =
                Schema.newBuilder()
                        .column("day", DataTypes.STRING())
                        .column("region", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column(
                                "_kafka_metadata",
                                DataTypes.ROW(
                                        DataTypes.FIELD("timestamp", DataTypes.TIMESTAMP_LTZ(3)),
                                        DataTypes.FIELD("timestamp_type", DataTypes.INT()),
                                        DataTypes.FIELD("partition", DataTypes.INT())))
                        .column("_kafka_rescue", DataTypes.STRING())
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("day", "region")
                        .distributedBy(32, keyed ? new String[] {"id"} : new String[0])
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_WRITE_MODE, "partitioned-ingest")
                        .property(ConfigOptions.TABLE_KAFKA_INGRESS_PARTITIONS, 6)
                        .build();
        return TableInfo.of(TablePath.of("fluss", "partitioned"), 42, 1, descriptor, null, 1L, 1L);
    }

    private static Record record(String day, int region, int id) {
        return record("{\"day\":\"" + day + "\",\"region\":" + region + ",\"id\":" + id + "}");
    }

    private static Record record(String json) {
        return new Record(
                Record.NO_TIMESTAMP,
                TimestampType.UNKNOWN,
                null,
                ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)),
                Collections.emptyList());
    }
}
