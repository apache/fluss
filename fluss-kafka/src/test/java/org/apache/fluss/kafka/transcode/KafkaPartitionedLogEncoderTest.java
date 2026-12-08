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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.KafkaValueConversionLayout;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.PartitionNotExistException;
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
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchResolutionAndActualPartitionBucketCountsPreserveOrder(boolean keyed)
            throws Exception {
        TableInfo table = table(keyed);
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
    void testAlteredMappingReplacesCachedFlatProjection() throws Exception {
        List<Record> records = Collections.singletonList(record("a", 1, 10));
        TableInfo table = table(false);
        encoder.encode(0, records, table, names -> partitions(), 1, 1024 * 1024, 1024 * 1024)
                .forEach(EncodedTarget::close);

        table.getProperties().setString("table.kafka.partition.day.value", "'b'");
        List<EncodedTarget> changed =
                encoder.encode(
                        0,
                        records,
                        table,
                        names -> {
                            assertThat(names).containsExactly("b$1");
                            return Collections.singletonMap("b$1", partition("b$1", 103, 2));
                        },
                        1,
                        1024 * 1024,
                        1024 * 1024);
        try {
            forEachRow(
                    changed.get(0),
                    table,
                    row -> {
                        assertThat(row.getString(0).toString()).isEqualTo("b");
                        assertThat(row.getInt(1)).isOne();
                        assertThat(row.getInt(2)).isEqualTo(10);
                        assertThat(row.getString(4).toString()).isEqualTo("{\"day\":\"a\"}");
                    });
        } finally {
            changed.forEach(EncodedTarget::close);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"region\":1,\"id\":2}",
                "{\"day\":null,\"region\":1,\"id\":2}",
                "{\"day\":\"__historical__\",\"region\":1,\"id\":2}",
                "{\"day\":\"a\",\"region\":\"invalid\",\"id\":2}",
                "{\"day\":\"a/b\",\"region\":1,\"id\":2}"
            })
    void testInvalidPartitionRejectsWholeInputBeforeResolution(String invalid) {
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record(invalid)),
                                        table(false),
                                        names -> fail("Invalid batch reached partition resolution"),
                                        10,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(KafkaRecordEncodingException.class);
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

    @ParameterizedTest
    @CsvSource({"1,1048576,physical write targets", "2,1024,Estimated decoded Kafka rows"})
    void testPreparationLimitsRejectBatchBeforeEncoding(
            int maxTargets, int maxDecodedBytes, String reason) {
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        5,
                                        Arrays.asList(record("a", 1, 1), record("b", 2, 2)),
                                        table(false),
                                        names -> partitions(),
                                        maxTargets,
                                        1024 * 1024,
                                        maxDecodedBytes))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining(reason);
        assertThat(allocator.getAllocatedMemory()).isZero();
        assertThat(memoryPool.usedPages()).isZero();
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

    private static TableInfo mappedTable(DataType targetType, String expression) {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("p", targetType.copy(false))
                                        .column("_kafka_value", DataTypes.STRING())
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(2)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE.key(), "string")
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT,
                                KafkaValueConversionLayout.NESTED)
                        .property("table.kafka.partition.p.value", expression)
                        .build();
        return TableInfo.of(TablePath.of("fluss", "mapped"), 42, 1, descriptor, null, 1L, 1L);
    }

    @Test
    void testIngestionTimeIsSharedAcrossTheBatch() throws Exception {
        TableInfo table = mappedTable(DataTypes.BIGINT(), "metadata.ingestion_time");
        List<Record> input = Collections.nCopies(100, record("any"));
        List<EncodedTarget> targets =
                encoder.encode(
                        0,
                        input,
                        table,
                        names -> {
                            assertThat(names).hasSize(1);
                            String time = names.iterator().next();
                            assertThat(Long.parseLong(time)).isPositive();
                            return Collections.singletonMap(time, partition(time, 101, 2));
                        },
                        1,
                        1024 * 1024,
                        1024 * 1024);
        try {
            assertThat(targets).hasSize(1);
            assertThat(
                            targets.get(0)
                                    .encodedRecords()
                                    .records()
                                    .batches()
                                    .iterator()
                                    .next()
                                    .getRecordCount())
                    .isEqualTo(input.size());
        } finally {
            targets.forEach(EncodedTarget::close);
        }
    }

    @Test
    void testAutoPartitionTableWritesWithIndefiniteRetentionAndExistingPartitions()
            throws Exception {
        TableInfo table = mappedTable(DataTypes.STRING(), "_kafka_value");
        table.getProperties().set(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true);
        table.getProperties().set(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, -1);
        String existing = "20200101";
        List<EncodedTarget> targets =
                encoder.encode(
                        1,
                        Collections.singletonList(record(existing)),
                        table,
                        names -> Collections.singletonMap(existing, partition(existing, 201, 4)),
                        1,
                        1024 * 1024,
                        1024 * 1024);
        try {
            assertThat(targets).extracting(EncodedTarget::partitionName).containsExactly(existing);
        } finally {
            targets.forEach(EncodedTarget::close);
        }

        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        1,
                                        Collections.singletonList(record("20190101")),
                                        table,
                                        names -> Collections.emptyMap(),
                                        1,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(PartitionNotExistException.class);
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
    }

    @ParameterizedTest
    @CsvSource({
        "0,-1,ignored,1969-12-31-23-59-59_,-1000,0",
        "6,_kafka_value,1969-12-31-23-59-59_123456789,1969-12-31-23-59-59_123456,-877,456000"
    })
    void testPreEpochPartitionNameMatchesStoredTimestamp(
            int precision, String expression, String value, String name, long millis, int nanos)
            throws Exception {
        TableInfo table = mappedTable(DataTypes.TIMESTAMP_LTZ(precision), expression);
        List<EncodedTarget> targets =
                encoder.encode(
                        0,
                        Collections.singletonList(record(value)),
                        table,
                        names -> {
                            assertThat(names).containsExactly(name);
                            return Collections.singletonMap(name, partition(name, 101, 2));
                        },
                        1,
                        1024 * 1024,
                        1024 * 1024);
        try {
            forEachRow(
                    targets.get(0),
                    table,
                    row ->
                            assertThat(row.getTimestampLtz(0, precision))
                                    .isEqualTo(TimestampLtz.fromEpochMillis(millis, nanos)));
        } finally {
            targets.forEach(EncodedTarget::close);
        }
    }

    private static List<Integer> readIds(EncodedTarget target, TableInfo table, int kafkaPartition)
            throws Exception {
        List<Integer> result = new ArrayList<>();
        forEachRow(
                target,
                table,
                row -> {
                    result.add(row.getInt(2));
                    assertThat(row.getRow(3, 3).getInt(2)).isEqualTo(kafkaPartition);
                });
        return result;
    }

    private static void forEachRow(
            EncodedTarget target, TableInfo table, Consumer<InternalRow> check) throws Exception {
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
            assertThat(records.hasNext()).isTrue();
            records.forEachRemaining(record -> check.accept(record.getRow()));
        }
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
                        .column("region", DataTypes.INT().copy(false))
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
