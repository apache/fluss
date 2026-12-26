/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.metadata.kafka.partition;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for Kafka partition expression resolution and evaluation. */
class KafkaPartitionExpressionTest {
    private final TestRecord record = new TestRecord();

    @Test
    void testLiteralsAndSources() {
        assertThat(eval(" 'us;w''est,=()' ", DataTypes.STRING())).isEqualTo("us;w'est,=()");
        KafkaPartitionExpression integer = resolve("-7", DataTypes.INT(), "UTC");
        assertThat(integer.type()).isEqualTo(DataTypeRoot.INTEGER);
        assertThat(integer.eval(record)).isEqualTo(-7);
        KafkaPartitionExpression bigint = resolve("2147483648", DataTypes.BIGINT(), "UTC");
        assertThat(bigint.type()).isEqualTo(DataTypeRoot.BIGINT);
        assertThat(bigint.eval(record)).isEqualTo(2147483648L);
        assertThat(eval("metadata.timestamp", DataTypes.BIGINT())).isNull();
        assertThat(eval("metadata.partition", DataTypes.INT())).isEqualTo(7);
        assertThat(eval("metadata.ingestion_time", DataTypes.BIGINT())).isEqualTo(1000L);
        assertThat(eval("lower(header('region'))", DataTypes.STRING())).isEqualTo("east");
        assertThat(eval("upper(region)", DataTypes.STRING())).isEqualTo("PÄSS");
        assertThat(eval("_kafka_key", DataTypes.BYTES())).isEqualTo(new byte[] {1, 2});

        KafkaPartitionExpression readMillis =
                resolve("event.details.millis", DataTypes.BIGINT(), "UTC");
        assertThat(readMillis.eval(record)).isEqualTo(3600000L);
        record.row().setField(1, null);
        assertThat(readMillis.eval(record)).isNull();
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '"',
            value = {
                "'unterminated | Unterminated string literal",
                "null | Unknown field 'null'",
                "- | Unexpected character '-'",
                "unknown() | Unknown Kafka partition function",
                "other_partition | Cannot reference partition column",
                "upper(event.details.millis) | Expected STRING argument",
                "header() | Wrong number of arguments",
                "header(region) | Expected a STRING literal",
                "date_format(0, 'yyyy-q-ii') | Invalid constant",
                "to_date(0,'No/Zone') | Invalid constant"
            })
    void testInvalidExpressionRejectedAtDdl(String expression, String error) {
        assertThatThrownBy(() -> resolve(expression, DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining(error);
    }

    @Test
    void testTimeFunctionsAndTimeZones() {
        assertThat(eval("date_format(event.details.millis, 'HH:mm')", DataTypes.STRING()))
                .isEqualTo("01:00");
        assertThat(eval("to_date(event.details.at, 'America/Los_Angeles')", DataTypes.DATE()))
                .isEqualTo(-1);
        assertThat(
                        resolve("from_unixtime(3600, 'HH:mm')", DataTypes.STRING(), "Asia/Shanghai")
                                .eval(record))
                .isEqualTo("09:00");
        assertThat(
                        eval(
                                "parse_timestamp('1970-01-01 08:01', 'yyyy-MM-dd HH:mm','Asia/Shanghai')",
                                DataTypes.BIGINT()))
                .isEqualTo(60000L);
        assertThat(eval("to_date(parse_timestamp('1970-01-02', 'yyyy-MM-dd'))", DataTypes.DATE()))
                .isEqualTo(1);
        assertThat(eval("date_format(metadata.timestamp, 'yyyy')", DataTypes.STRING())).isNull();
    }

    @Test
    void testPartitionTargetCoercions() {
        assertThat(eval("metadata.ingestion_time", DataTypes.TIMESTAMP_LTZ(3))).isEqualTo(1000L);
        assertThat(eval("metadata.partition", DataTypes.BIGINT())).isEqualTo(7);
        KafkaPartitionExpression header = resolve("header('region')", DataTypes.INT(), "UTC");
        assertThat(header.type()).isEqualTo(DataTypeRoot.STRING);
        assertThat(header.eval(record)).isEqualTo("EAST");
        assertThatThrownBy(() -> resolve("metadata.timestamp", DataTypes.INT(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> resolve("_kafka_key", DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
    }

    @Test
    void testEqualityOfIndependentlyResolvedExpressions() {
        String input = "date_format(metadata.timestamp, 'HH:mm')";
        KafkaPartitionExpression expression = resolve(input, DataTypes.STRING(), "UTC");
        KafkaPartitionExpression equivalent = resolve(input, DataTypes.STRING(), "UTC");
        assertThat(expression)
                .isEqualTo(equivalent)
                .hasSameHashCodeAs(equivalent)
                .isNotEqualTo(resolve(input, DataTypes.STRING(), "Asia/Shanghai"))
                .isNotEqualTo(
                        resolve(
                                "date_format(metadata.timestamp, 'yyyy')",
                                DataTypes.STRING(),
                                "UTC"));
    }

    private Object eval(String expression, DataType target) {
        return resolve(expression, target, "UTC").eval(record);
    }

    private KafkaPartitionExpression resolve(String input, DataType target, String zone) {
        TableDescriptor table =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("region", DataTypes.CHAR(4))
                                        .column(
                                                "event",
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                "details",
                                                                DataTypes.ROW(
                                                                        DataTypes.FIELD(
                                                                                "millis",
                                                                                DataTypes.BIGINT()),
                                                                        DataTypes.FIELD(
                                                                                "at",
                                                                                DataTypes
                                                                                        .TIMESTAMP_LTZ(
                                                                                                3))))))
                                        .column("_kafka_key", DataTypes.BYTES())
                                        .column("p", target)
                                        .column("other_partition", DataTypes.STRING())
                                        .build())
                        .partitionedBy("p", "other_partition")
                        .distributedBy(4)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, zone)
                        .property("table.kafka.partition.p.value", input)
                        .build();
        return KafkaTableSchema.resolve(table).partitionMappings().get("p");
    }

    private static final class TestRecord implements KafkaRecordEvalContext {
        private final GenericRow row =
                GenericRow.of(
                        BinaryString.fromString("päss"),
                        GenericRow.of(
                                GenericRow.of(3600000L, TimestampLtz.fromEpochMillis(3600000L))),
                        new byte[] {1, 2},
                        null,
                        null);

        @Override
        public GenericRow row() {
            return row;
        }

        @Override
        public Long timestamp() {
            return null;
        }

        @Override
        public long ingestionTime() {
            return 1000L;
        }

        @Override
        public int partition() {
            return 7;
        }

        @Override
        public String header(String name) {
            return "region".equals(name) ? "EAST" : null;
        }
    }
}
