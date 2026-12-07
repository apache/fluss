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
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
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
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.BufferAllocatorUtil;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.PartitionUtils;

import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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
import java.util.stream.Stream;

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
    void testAlteredMappingReplacesCachedFlatProjection() throws Exception {
        List<Record> records = Collections.singletonList(record("a", 1, 10));
        TableInfo table = table(false);
        encoder.encode(0, records, table, names -> partitions(), 1, 1024 * 1024, 1024 * 1024)
                .forEach(EncodedTarget::close);

        table.getProperties().set(ConfigOptions.TABLE_KAFKA_PARTITION_MAPPING, "day='b'");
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

    @Test
    void testBucketKeysAreIgnoredForKafkaRouting() throws Exception {
        TableInfo table = table(true);
        List<Record> input = new ArrayList<>();
        Map<TableBucket, List<Integer>> expected = new LinkedHashMap<>();
        for (int id = 0; id < 32; id++) {
            String day = id % 2 == 0 ? "a" : "b";
            int region = id % 2 == 0 ? 1 : 2;
            int count = id % 2 == 0 ? 2 : 8;
            long partitionId = id % 2 == 0 ? 101L : 102L;
            int bucket = 5 % count;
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
                .isInstanceOf(PartitionNotExistException.class)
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
        List<Record> records = Arrays.asList(record("a", 1, 0), record("b", 2, 1));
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

    private static TableInfo mappedTable(String format, DataType targetType, String expression) {
        DataType valueType;
        switch (format) {
            case "parse_json":
                valueType =
                        DataTypes.ROW(
                                DataTypes.FIELD("n", DataTypes.BIGINT()),
                                DataTypes.FIELD(
                                        "meta",
                                        DataTypes.ROW(
                                                DataTypes.FIELD("flag", DataTypes.BOOLEAN()))));
                break;
            case "binary":
                valueType = DataTypes.BYTES();
                break;
            case "string":
                valueType = DataTypes.STRING();
                break;
            default:
                throw new IllegalArgumentException(format);
        }
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("p", targetType.copy(false))
                                        .column("_kafka_value", valueType)
                                        .column("_kafka_rescue", DataTypes.STRING())
                                        .build())
                        .partitionedBy("p")
                        .distributedBy(2)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_TYPE.key(), format)
                        .property(
                                ConfigOptions.TABLE_KAFKA_CONVERT_VALUE_LAYOUT,
                                KafkaValueConversionLayout.NESTED)
                        .property(ConfigOptions.TABLE_KAFKA_PARTITION_MAPPING, "p=" + expression)
                        .build();
        return TableInfo.of(TablePath.of("fluss", "mapped"), 42, 1, descriptor, null, 1L, 1L);
    }

    @ParameterizedTest
    @MethodSource("typedMappings")
    void testMappingRoutesAndStoresTypedPartitionColumn(
            String format, String expression, DataType type, Object expected) throws Exception {
        TableInfo table = mappedTable(format, type, expression);
        Record record =
                new Record(
                        86400123L,
                        TimestampType.CREATE_TIME,
                        buffer("{\"n\":7}"),
                        format.equals("parse_json")
                                ? buffer("{\"n\":7,\"meta\":{\"flag\":true}}")
                                : format.equals("binary")
                                        ? ByteBuffer.wrap(new byte[] {(byte) 0xff})
                                        : buffer(" 42 "),
                        Arrays.asList(
                                new RecordHeader("region", new byte[] {(byte) 0xff}),
                                new RecordHeader(
                                        "region", " East ".getBytes(StandardCharsets.UTF_8))));
        String partition = PartitionUtils.convertValueOfType(expected, type.getTypeRoot());
        List<EncodedTarget> targets =
                encoder.encode(
                        1,
                        Collections.singletonList(record),
                        table,
                        names -> {
                            assertThat(names).containsExactly(partition);
                            return Collections.singletonMap(
                                    partition, partition(partition, 101, 2));
                        },
                        1,
                        1024 * 1024,
                        1024 * 1024);
        try {
            assertThat(targets).hasSize(1);
            assertThat(targets.get(0).tableBucket()).isEqualTo(new TableBucket(42, 101L, 1));
            forEachRow(
                    targets.get(0),
                    table,
                    row -> {
                        assertThat(InternalRow.createFieldGetter(type, 0).getFieldOrNull(row))
                                .isEqualTo(expected);
                        switch (format) {
                            case "binary":
                                assertThat(row.getBytes(1)).containsExactly((byte) 0xff);
                                break;
                            case "string":
                                assertThat(row.getString(1).toString()).isEqualTo(" 42 ");
                                break;
                            case "parse_json":
                                InternalRow nested = row.getRow(1, 2);
                                assertThat(nested.getLong(0)).isEqualTo(7L);
                                assertThat(nested.getRow(1, 1).getBoolean(0)).isTrue();
                                break;
                            default:
                                throw new IllegalArgumentException(format);
                        }
                    });
        } finally {
            targets.forEach(EncodedTarget::close);
        }
    }

    private static Stream<Arguments> typedMappings() {
        return Stream.of(
                Arguments.of(
                        "binary",
                        "metadata.timestamp",
                        DataTypes.TIMESTAMP_LTZ(3),
                        TimestampLtz.fromEpochMillis(86400123L)),
                Arguments.of(
                        "binary",
                        "date_format(metadata.timestamp,'yyyyMMdd','UTC')",
                        DataTypes.STRING(),
                        BinaryString.fromString("19700102")),
                Arguments.of("binary", "to_date(metadata.timestamp,'UTC')", DataTypes.DATE(), 1),
                Arguments.of(
                        "binary",
                        "parse_timestamp(from_unixtime(86400,'yyyyMMdd','UTC'),'yyyyMMdd','UTC')",
                        DataTypes.BIGINT(),
                        86400000L),
                Arguments.of(
                        "binary",
                        "upper(substring(lower(trim(header('region'))),0,2))",
                        DataTypes.CHAR(2),
                        BinaryString.fromString("EA")),
                Arguments.of(
                        "binary",
                        "mod(metadata.partition,2)",
                        DataTypes.STRING(),
                        BinaryString.fromString("1")),
                Arguments.of(
                        "binary",
                        "hash_mod(key.string,13)",
                        DataTypes.BIGINT(),
                        (long) Math.floorMod("{\"n\":7}".hashCode(), 13)),
                Arguments.of(
                        "binary",
                        "key.bytes",
                        DataTypes.BYTES(),
                        "{\"n\":7}".getBytes(StandardCharsets.UTF_8)),
                Arguments.of("binary", "key.json('$.n')", DataTypes.TINYINT(), (byte) 7),
                Arguments.of("string", "trim(value.string)", DataTypes.SMALLINT(), (short) 42),
                Arguments.of(
                        "parse_json",
                        "coalesce(value.json('$.missing'),value.json('$.n'))",
                        DataTypes.INT(),
                        7),
                Arguments.of("parse_json", "value.json('$.meta.flag')", DataTypes.BOOLEAN(), true),
                Arguments.of("parse_json", "value.json('$.n')", DataTypes.FLOAT(), 7f),
                Arguments.of("parse_json", "value.json('$.n')", DataTypes.DOUBLE(), 7d),
                Arguments.of("string", "'ff01'", DataTypes.BINARY(2), new byte[] {(byte) 0xff, 1}),
                Arguments.of(
                        "string",
                        "'1970-01-02-00-00-00_123456'",
                        DataTypes.TIMESTAMP(6),
                        TimestampNtz.fromMillis(86400123L, 456000)),
                Arguments.of("string", "'01-01-01_001'", DataTypes.TIME(3), 3661001));
    }

    @Test
    void testIngestionTimeIsSharedAcrossTheBatch() throws Exception {
        TableInfo table = mappedTable("binary", DataTypes.BIGINT(), "metadata.ingestion_time");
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

    @ParameterizedTest
    @MethodSource("invalidMappings")
    void testInvalidMappingAbortsBeforeResolution(
            String format, DataType type, String expr, Record record) {
        assertRejected(mappedTable(format, type, expr), record);
    }

    private static Stream<Arguments> invalidMappings() {
        DataType str = DataTypes.STRING();
        ByteBuffer malformed = ByteBuffer.wrap(new byte[] {(byte) 0xc3});
        Record invalidUtf8 =
                new Record(
                        0L,
                        TimestampType.UNKNOWN,
                        malformed,
                        malformed,
                        Collections.singletonList(new RecordHeader("h", new byte[] {(byte) 0xc3})));
        Record lastNull =
                new Record(
                        0L,
                        TimestampType.UNKNOWN,
                        null,
                        null,
                        Arrays.asList(
                                new RecordHeader("h", new byte[] {'a'}),
                                new RecordHeader("h", null)));
        Record badJsonKey =
                new Record(
                        0L,
                        TimestampType.UNKNOWN,
                        buffer("{\"n\":1} {}"),
                        null,
                        Collections.emptyList());
        Record arrayKey =
                new Record(
                        0L,
                        TimestampType.UNKNOWN,
                        buffer("{\"a\":[1]}"),
                        null,
                        Collections.emptyList());
        return Stream.of(
                Arguments.of("binary", str, "header('h')", invalidUtf8),
                Arguments.of("binary", str, "header('h')", lastNull),
                Arguments.of("binary", str, "key.string", invalidUtf8),
                Arguments.of("binary", DataTypes.BINARY(2), "key.bytes", invalidUtf8),
                Arguments.of("binary", str, "key.json('$.n')", invalidUtf8),
                Arguments.of("binary", str, "key.json('$.n')", badJsonKey),
                Arguments.of("binary", str, "key.json('$.a')", arrayKey),
                Arguments.of("string", str, "value.string", invalidUtf8),
                Arguments.of("string", str, "value.string", record("a/b")),
                Arguments.of("string", DataTypes.INT(), "value.string", record("4294967296")),
                Arguments.of("string", DataTypes.BOOLEAN(), "value.string", record("yes")),
                Arguments.of("string", DataTypes.BYTES(), "value.string", record("xy")),
                Arguments.of("string", DataTypes.FLOAT(), "value.string", record("1e100")),
                Arguments.of(
                        "string",
                        DataTypes.TIMESTAMP_LTZ(9),
                        "metadata.timestamp",
                        new Record(
                                Long.MAX_VALUE,
                                TimestampType.CREATE_TIME,
                                null,
                                null,
                                Collections.emptyList())),
                Arguments.of("parse_json", str, "value.json('$.extra')", record("{\"extra\":{}}")),
                Arguments.of(
                        "parse_json", str, "value.json('$.extra')", record("{\"extra\":null}")),
                Arguments.of("parse_json", str, "value.json('$.extra')", record("{}")),
                Arguments.of("parse_json", str, "value.json('$.extra')", record("{")),
                Arguments.of("parse_json", str, "value.json('$.extra')", invalidUtf8),
                Arguments.of(
                        "parse_json",
                        DataTypes.TINYINT(),
                        "value.json('$.n')",
                        record("{\"n\":128}")),
                Arguments.of(
                        "parse_json",
                        DataTypes.BIGINT(),
                        "value.json('$.n')",
                        record("{\"n\":1.5}")),
                Arguments.of(
                        "string",
                        DataTypes.BIGINT(),
                        "parse_timestamp(value.string,'yyyyMMdd','UTC')",
                        record("invalid")));
    }

    @Test
    void testAutoPartitionTimeValidatedBeforeRouting() {
        TableInfo table = mappedTable("string", DataTypes.STRING(), "value.string");
        table.getProperties().set(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true);
        assertRejected(table, record("not_a_date"));
    }

    private void assertRejected(TableInfo table, Record record) {
        assertThatThrownBy(
                        () ->
                                encoder.encode(
                                        1,
                                        Collections.singletonList(record),
                                        table,
                                        names ->
                                                fail(
                                                        "Invalid records reached partition resolution"),
                                        1,
                                        1024 * 1024,
                                        1024 * 1024))
                .isInstanceOf(KafkaRecordEncodingException.class);
        assertThat(memoryPool.availableMemory()).isEqualTo(memoryPool.totalSize());
    }

    private static ByteBuffer buffer(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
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
