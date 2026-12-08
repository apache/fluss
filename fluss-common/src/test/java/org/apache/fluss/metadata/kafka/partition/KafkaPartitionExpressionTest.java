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
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.KafkaTableSchema;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for partition expression syntax, static types, SPI discovery and compiled evaluators. */
class KafkaPartitionExpressionTest {
    private final TestRecord record = new TestRecord();

    @Test
    void testLiterals() {
        assertThat(eval(" 'us;w''est,=()' ", DataTypes.STRING())).isEqualTo("us;w'est,=()");
        assertThat(eval("'o\\'clock'", DataTypes.STRING())).isEqualTo("o'clock");
        assertThat(eval("-7", DataTypes.INT())).isEqualTo(-7);
        assertThat(eval("2147483648", DataTypes.BIGINT())).isEqualTo(2147483648L);
        assertThat(eval("null", DataTypes.STRING())).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                ";",
                "p=1",
                "1;",
                "'a';'b'",
                "(1)",
                "'ab",
                "1 2",
                "1,2",
                "@",
                "999999999999999999999",
                "lower('s',)",
                "lower(,'s')",
                "lower('s'",
                "header",
                "unknown()",
                "metadata.offset",
                "event..at",
                "event.",
                ".event"
            })
    void testMalformedOrUnknownExpression(String expression) {
        assertThatThrownBy(() -> resolve(expression, DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "value.json('$.s')",
                "key.json('$.s')",
                "value.string",
                "key.string",
                "key.bytes",
                "coalesce(null, 's')",
                "trim('s')",
                "substring('s', 0)",
                "mod(1, 2)",
                "hash_mod(1, 2)"
            })
    void testRemovedSourcesAndFunctions(String expression) {
        assertThatThrownBy(() -> resolve(expression, DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class);
    }

    @Test
    void testMetadataAndHeaderSourcesWithoutSystemColumns() {
        assertThat(eval("metadata.timestamp", DataTypes.BIGINT())).isNull();
        assertThat(eval("metadata.partition", DataTypes.INT())).isEqualTo(7);
        assertThat(eval("metadata.ingestion_time", DataTypes.BIGINT())).isEqualTo(1000L);
        assertThat(eval("header('missing')", DataTypes.STRING())).isNull();
        assertThat(eval("lower(header('region'))", DataTypes.STRING())).isEqualTo("east");
    }

    @Test
    void testColumnPathsUseDeclaredTypeAndReadCurrentRow() {
        assertThat(resolve("region", DataTypes.STRING(), "UTC").type()).isEqualTo(Type.STRING);
        assertThat(eval("upper(region)", DataTypes.STRING())).isEqualTo("PÄSS");
        assertThat(eval("_kafka_key", DataTypes.BYTES())).isEqualTo(new byte[] {1, 2});
        KafkaPartitionExpression nested =
                resolve("event.details.millis", DataTypes.BIGINT(), "UTC");
        assertThat(nested.type()).isEqualTo(Type.BIGINT);
        KafkaPartitionFunction.Evaluator readMillis = nested.compile();
        assertThat(readMillis.eval(record)).isEqualTo(3600000L);
        record.row().setField(1, GenericRow.of(new GenericRow(2)));
        assertThat(readMillis.eval(record)).isNull();
        record.row().setField(1, new GenericRow(1));
        assertThat(readMillis.eval(record)).isNull();
        record.row().setField(1, null);
        assertThat(readMillis.eval(record)).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "missing",
                "event.missing",
                "region.missing",
                "event.details",
                "p",
                "other_partition",
                "other_partition.child",
                "upper(event.details.millis)"
            })
    void testInvalidColumnPathAndStaticTypeRejectedAtDdl(String expression) {
        assertThatThrownBy(() -> resolve(expression, DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class);
    }

    @Test
    void testTimeFunctionsAndTimeZones() {
        for (String input : Arrays.asList("event.details.millis", "event.details.at")) {
            assertThat(eval("date_format(" + input + ", 'HH:mm')", DataTypes.STRING()))
                    .isEqualTo("01:00");
            assertThat(eval("to_date(" + input + ", 'America/Los_Angeles')", DataTypes.DATE()))
                    .isEqualTo(-1);
        }
        assertThat(
                        resolve("from_unixtime(3600, 'HH:mm')", DataTypes.STRING(), "Asia/Shanghai")
                                .compile()
                                .eval(record))
                .isEqualTo("09:00");
        assertThat(
                        resolve(
                                        "from_unixtime(3600, 'HH:mm', 'UTC')",
                                        DataTypes.STRING(),
                                        "Asia/Shanghai")
                                .compile()
                                .eval(record))
                .isEqualTo("01:00");
        assertThat(
                        eval(
                                "parse_timestamp('1970-01-01 08:01', 'yyyy-MM-dd HH:mm','Asia/Shanghai')",
                                DataTypes.BIGINT()))
                .isEqualTo(60000L);
        assertThat(eval("parse_timestamp('19700102','yyyyMMdd')", DataTypes.BIGINT()))
                .isEqualTo(86400000L);
        assertThat(eval("date_format(metadata.timestamp, 'yyyy')", DataTypes.STRING())).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "lower(1)",
                "upper(_kafka_key)",
                "required_header()",
                "to_date('123')",
                "date_format(0,region)",
                "date_format(0, 'yyyy-]')",
                "to_date(0,'No/Zone')",
                "header(region)",
                "parse_timestamp(1, 'yyyy')"
            })
    void testInvalidFunctionArguments(String expression) {
        assertThatThrownBy(() -> resolve(expression, DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageNotContaining("Cannot assign");
    }

    @Test
    void testPartitionTargetCoercions() {
        assertThat(eval("metadata.ingestion_time", DataTypes.TIMESTAMP_LTZ(3))).isEqualTo(1000L);
        for (DataType target :
                Arrays.asList(
                        DataTypes.INT(),
                        DataTypes.BIGINT(),
                        DataTypes.STRING(),
                        DataTypes.CHAR(4))) {
            assertThat(eval("metadata.partition", target)).isEqualTo(7);
        }
        for (DataType target :
                Arrays.asList(
                        DataTypes.CHAR(4),
                        DataTypes.STRING(),
                        DataTypes.BOOLEAN(),
                        DataTypes.BINARY(2),
                        DataTypes.BYTES(),
                        DataTypes.TINYINT(),
                        DataTypes.SMALLINT(),
                        DataTypes.INT(),
                        DataTypes.DATE(),
                        DataTypes.TIME(),
                        DataTypes.BIGINT(),
                        DataTypes.FLOAT(),
                        DataTypes.DOUBLE(),
                        DataTypes.TIMESTAMP(),
                        DataTypes.TIMESTAMP_LTZ())) {
            assertThat(eval("header('region')", target)).isEqualTo("EAST");
        }
        assertThatThrownBy(() -> resolve("metadata.timestamp", DataTypes.INT(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> resolve("_kafka_key", DataTypes.STRING(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> resolve("to_date(0)", DataTypes.INT(), "UTC"))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
    }

    @Test
    void testServiceProviderBindsAndEvaluates() {
        KafkaPartitionExpression expression =
                resolve("required_header('region')", DataTypes.STRING(), "UTC");
        assertThat(expression.type()).isEqualTo(Type.STRING);
        assertThat(expression.compile().eval(record)).isEqualTo("EAST");
    }

    @Test
    void testSmallIntegerLiteralsBindToTimestampLtz() {
        assertThat(resolve("0", DataTypes.TIMESTAMP_LTZ(3), "UTC").compile().eval(record))
                .isEqualTo(0);
        assertThat(resolve("-1", DataTypes.TIMESTAMP_LTZ(3), "UTC").compile().eval(record))
                .isEqualTo(-1);
    }

    private Object eval(String expression, DataType target) {
        return resolve(expression, target, "UTC").compile().eval(record);
    }

    @Test
    void testRejectsDuplicateSpiFunctions() {
        KafkaPartitionFunction collidesBuiltIn =
                new KafkaPartitionFunction() {
                    @Override
                    public String name() {
                        return "lower";
                    }

                    @Override
                    public BoundCall bind(
                            List<KafkaPartitionExpression> args,
                            KafkaValueConversionType valueType,
                            ZoneId defaultZone) {
                        return new BoundCall(Type.STRING, ignored -> ctx -> "");
                    }
                };
        assertThatThrownBy(
                        () ->
                                new KafkaPartitionFunctionRegistry(
                                        Collections.singletonList(collidesBuiltIn)))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Duplicate Kafka partition function 'lower'");

        KafkaPartitionFunction collidesMetadata =
                new KafkaPartitionFunction() {
                    @Override
                    public String name() {
                        return "metadata.timestamp";
                    }

                    @Override
                    public BoundCall bind(
                            List<KafkaPartitionExpression> args,
                            KafkaValueConversionType valueType,
                            ZoneId defaultZone) {
                        return new BoundCall(Type.BIGINT, ignored -> ctx -> 0L);
                    }
                };
        assertThatThrownBy(
                        () ->
                                new KafkaPartitionFunctionRegistry(
                                        Collections.singletonList(collidesMetadata)))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Duplicate Kafka partition function 'metadata.timestamp'");

        TestingPartitionFunction spi = new TestingPartitionFunction();
        assertThatThrownBy(() -> new KafkaPartitionFunctionRegistry(Arrays.asList(spi, spi)))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Duplicate Kafka partition function 'required_header'");
    }

    private KafkaPartitionExpression resolve(String input, DataType target, String zone) {
        TableDescriptor table =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("region", DataTypes.STRING())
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

    /** Test SPI provider that requires a named header. */
    public static final class TestingPartitionFunction implements KafkaPartitionFunction {
        @Override
        public String name() {
            return "required_header";
        }

        @Override
        public BoundCall bind(
                List<KafkaPartitionExpression> args,
                KafkaValueConversionType valueType,
                ZoneId defaultZone) {
            if (args.size() != 1 || !(args.get(0).literal() instanceof String)) {
                throw new InvalidTableException("required_header requires a header name.");
            }
            String name = (String) args.get(0).literal();
            return new BoundCall(
                    Type.STRING,
                    ignored ->
                            record -> {
                                String header = record.header(name);
                                if (header == null) {
                                    throw new IllegalStateException("Missing header " + name);
                                }
                                return header;
                            });
        }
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
