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

import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.TimestampType;
import org.apache.fluss.kafka.error.KafkaErrorMapper;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionExpression;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionNameConverters;

import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Tests text mappings from a Kafka source field to a typed Fluss partition column. */
class KafkaPartitionedTextTest {
    @ParameterizedTest
    @MethodSource("malformedText")
    void testMalformedTextIsAnInvalidRecord(DataType target, String value) {
        Throwable failure = catchThrowable(() -> extract(target, value));
        assertThat(failure).isInstanceOf(KafkaRecordEncodingException.class);
        assertThat(KafkaErrorMapper.failedPartition(0, failure).error())
                .isEqualTo(Errors.INVALID_RECORD);
    }

    private static Stream<Arguments> malformedText() {
        return Stream.of(
                Arguments.of(DataTypes.BYTES(), "abc"),
                Arguments.of(DataTypes.BINARY(1), "0g"),
                Arguments.of(DataTypes.DATE(), "2024-02-29-"),
                Arguments.of(DataTypes.DATE(), "2023-02-29"),
                Arguments.of(DataTypes.DATE(), "9999999-01-01"),
                Arguments.of(DataTypes.TIME(3), "24-00-00_000"),
                Arguments.of(DataTypes.TIME(3), "01-02-03-04_005"),
                Arguments.of(DataTypes.TIME(3), "01-02-03_004_"),
                Arguments.of(DataTypes.TIME(3), "01-02-03_1000"),
                Arguments.of(DataTypes.TIMESTAMP(), "2024-01-01-00-00-00-00"),
                Arguments.of(DataTypes.TIMESTAMP(), "2024-01-01__"),
                Arguments.of(DataTypes.TIMESTAMP(), "2024-01-01_+1"),
                Arguments.of(DataTypes.TIMESTAMP_LTZ(), "2024-01-01_1234567890"),
                Arguments.of(DataTypes.TIMESTAMP_LTZ(3), "292278994-08-17-07-12-55_808"),
                Arguments.of(DataTypes.FLOAT(), "1e50"),
                Arguments.of(DataTypes.DOUBLE(), "Infinity"));
    }

    @Test
    void testWholeSecondTimestampRoundTrip() {
        String value = "2026-12-14-12-30-00_";
        TimestampNtz ntz = (TimestampNtz) extract(DataTypes.TIMESTAMP(), value);
        TimestampLtz ltz = (TimestampLtz) extract(DataTypes.TIMESTAMP_LTZ(), value);
        assertThat(PartitionNameConverters.timestampToString(ntz)).isEqualTo(value);
        assertThat(PartitionNameConverters.timestampToString(ltz)).isEqualTo(value);
    }

    @Test
    void testValidTextAtFieldBoundaries() {
        assertThat(extract(DataTypes.BINARY(1), "Af")).isEqualTo(new byte[] {(byte) 0xaf});
        assertThat(extract(DataTypes.DATE(), "1970-01-01")).isEqualTo(0);
        assertThat(extract(DataTypes.TIME(3), "23-59-59_999")).isEqualTo(86_399_999);
        assertThat(extract(DataTypes.TIMESTAMP(), "1970-01-01"))
                .isEqualTo(TimestampNtz.fromMillis(0));
        assertThat(extract(DataTypes.TIMESTAMP_LTZ(9), "1970-01-01-00-00-00_123456789"))
                .isEqualTo(TimestampLtz.fromEpochMillis(123, 456789));
        assertThat(extract(DataTypes.TIMESTAMP_LTZ(3), "292278994-08-17-07-12-55_807"))
                .isEqualTo(TimestampLtz.fromEpochMillis(Long.MAX_VALUE));
    }

    @Test
    void testFunctionResultUsesPartitionTextConversion() {
        List<RecordHeader> headers =
                Arrays.asList(
                        new RecordHeader("dt", "invalid".getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("dt", "2024-02-29".getBytes(StandardCharsets.UTF_8)));
        assertThat(extract(DataTypes.DATE(), "header('dt')", "unused", headers))
                .isEqualTo(extract(DataTypes.DATE(), "2024-02-29"));
        Throwable failure =
                catchThrowable(
                        () -> extract(DataTypes.DATE(), "lower(source)", "2023-02-29", headers));
        assertThat(failure).isInstanceOf(KafkaRecordEncodingException.class);
        assertThat(KafkaErrorMapper.failedPartition(0, failure).error())
                .isEqualTo(Errors.INVALID_RECORD);
    }

    @Test
    void testMissingHeaderInNestedFunctionIsAnInvalidRecord() {
        Throwable failure =
                catchThrowable(
                        () ->
                                extract(
                                        DataTypes.STRING(),
                                        "lower(header('region'))",
                                        "unused",
                                        Collections.emptyList()));
        assertThat(failure)
                .isInstanceOf(KafkaRecordEncodingException.class)
                .hasMessageContaining("Partition expression returned null");
        assertThat(KafkaErrorMapper.failedPartition(0, failure).error())
                .isEqualTo(Errors.INVALID_RECORD);
    }

    private static Object extract(DataType target, String value) {
        return extract(target, "source", value, Collections.emptyList());
    }

    private static Object extract(
            DataType target, String mapping, String value, List<RecordHeader> headers) {
        RowType type =
                RowType.builder().field("source", DataTypes.STRING()).field("p", target).build();
        KafkaPartitionExpression expression =
                KafkaPartitionExpression.resolve(
                        mapping, "p", target, type, Collections.singletonList("p"), ZoneOffset.UTC);
        GenericRow row = GenericRow.of(BinaryString.fromString(value), null);
        Record record = new Record(0L, TimestampType.UNKNOWN, null, null, headers);
        new KafkaPartitionExtractor("p", 1, expression, target)
                .setField(row, new KafkaPartitionRecordContext(row, record, 0, 0L));
        return row.getField(1);
    }
}
