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

import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for partition mapping syntax, binding, SPI discovery and compiled evaluators. */
class KafkaPartitionExpressionTest {
    private final KafkaPartitionFunctionRegistry registry = new KafkaPartitionFunctionRegistry();
    private final TestRecord record = new TestRecord();

    @Test
    void testLiteralEscapingAndMultipleAssignments() {
        Map<String, KafkaPartitionExpression> mapping =
                registry.resolve(
                        " region = 'us;w''est,=()' ; hour = 'o\\'clock' ; ",
                        Arrays.asList("region", "hour"),
                        DataTypes.ROW(
                                DataTypes.FIELD("region", DataTypes.STRING()),
                                DataTypes.FIELD("hour", DataTypes.STRING())),
                        KafkaValueConversionType.BINARY,
                        ZoneId.of("UTC"));
        assertThat(mapping.keySet()).containsExactly("region", "hour");
        assertThat(mapping.get("region").compile().eval(record)).isEqualTo("us;w'est,=()");
        assertThat(mapping.get("hour").compile().eval(record)).isEqualTo("o'clock");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                ";",
                "p",
                "p=",
                "p.a=1",
                "p==1",
                "p=1; ;",
                "p=(1)",
                "p='ab",
                "p=1 p=2",
                "p=1; ;p=2",
                "p=1,2",
                "p=@",
                "p=999999999999999999999",
                "p=trim('s',)",
                "p=trim(,'s')",
                "p=trim('s'",
                "p=key.string()",
                "p=header",
                "p=unknown()",
                "p=metadata.offset",
                "p=key.string.extra"
            })
    void testMalformedOrUnknownExpression(String mapping) {
        assertThatThrownBy(
                        () ->
                                resolve(
                                        mapping,
                                        DataTypes.STRING(),
                                        KafkaValueConversionType.STRING,
                                        "UTC"))
                .isInstanceOf(InvalidTableException.class);
    }

    @Test
    void testSourcesBindToTheCurrentRecord() {
        assertThat(eval("metadata.timestamp", DataTypes.BIGINT())).isNull();
        assertThat(eval("metadata.partition", DataTypes.INT())).isEqualTo(7);
        assertThat(eval("metadata.ingestion_time", DataTypes.BIGINT())).isEqualTo(1000L);
        assertThat(eval("key.string", DataTypes.STRING())).isEqualTo("TEST");
        assertThat((byte[]) eval("key.bytes", DataTypes.BYTES())).containsExactly(1, 2);
        assertThat(eval("header('missing')", DataTypes.STRING())).isNull();
        assertThat(eval("lower(header('region'))", DataTypes.STRING())).isEqualTo("east");
        assertThat(eval("value.json('$.event.time')", DataTypes.BIGINT())).isEqualTo(3600000L);
        assertThat(eval("key.json('$.id')", DataTypes.INT())).isEqualTo(45);
        assertThat(
                        resolve(
                                        "p=value.string",
                                        DataTypes.STRING(),
                                        KafkaValueConversionType.STRING,
                                        "UTC")
                                .compile()
                                .eval(record))
                .isEqualTo(" value ");
    }

    @Test
    void testTimeFunctionsAndPrecedenceOfTimeZones() {
        assertThat(eval("date_format(value.json('$.event.time'), 'HH:mm')", DataTypes.STRING()))
                .isEqualTo("01:00");
        assertThat(
                        resolve(
                                        "p=from_unixtime(3600, 'HH:mm')",
                                        DataTypes.STRING(),
                                        KafkaValueConversionType.BINARY,
                                        "Asia/Shanghai")
                                .compile()
                                .eval(record))
                .isEqualTo("09:00");
        assertThat(
                        resolve(
                                        "p=from_unixtime(3600, 'HH:mm', 'UTC')",
                                        DataTypes.STRING(),
                                        KafkaValueConversionType.BINARY,
                                        "Asia/Shanghai")
                                .compile()
                                .eval(record))
                .isEqualTo("01:00");
        assertThat(eval("to_date(0, 'America/Los_Angeles')", DataTypes.DATE())).isEqualTo(-1);
        assertThat(
                        eval(
                                "parse_timestamp('1970-01-01 08:01', 'yyyy-MM-dd HH:mm','Asia/Shanghai')",
                                DataTypes.BIGINT()))
                .isEqualTo(60000L);
        assertThat(eval("parse_timestamp('19700102','yyyyMMdd')", DataTypes.BIGINT()))
                .isEqualTo(86400000L);
        assertThat(eval("date_format(metadata.timestamp, 'yyyy')", DataTypes.STRING())).isNull();
    }

    @Test
    void testTransformsAndNulls() {
        assertThat(eval("upper(trim(substring('abc päss ', 3)))", DataTypes.STRING()))
                .isEqualTo("PÄSS");
        assertThat(eval("substring('a😀bc',1,2)", DataTypes.STRING())).isEqualTo("😀b");
        assertThat(eval("substring('abc',9,1)", DataTypes.STRING())).isEqualTo("");
        assertThat(eval("substring('abc',1,null)", DataTypes.STRING())).isNull();
        assertThat(eval("mod(-8, 5)", DataTypes.INT())).isEqualTo(2);
        assertThat(eval("mod(4294967296, 3)", DataTypes.INT())).isEqualTo(1);
        assertThat(eval("hash_mod(key.bytes, 5)", DataTypes.INT()))
                .isEqualTo(Math.floorMod(Arrays.hashCode(new byte[] {1, 2}), 5));
        assertThat(
                        eval(
                                "coalesce(null, metadata.timestamp, value.json('$.event.time'))",
                                DataTypes.BIGINT()))
                .isEqualTo(3600000L);
        assertThat(eval("coalesce(value.json('$.absent'), 'default')", DataTypes.STRING()))
                .isEqualTo("default");
        assertThat(eval("coalesce(1,metadata.timestamp)", DataTypes.BIGINT())).isEqualTo(1L);
        assertThat(eval("coalesce('found', required_header('absent'))", DataTypes.STRING()))
                .isEqualTo("found");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "lower(1)",
                "upper(key.bytes)",
                "trim()",
                "substring('s','0')",
                "coalesce('s',1)",
                "coalesce()",
                "required_header()",
                "to_date('123')",
                "mod(1,0)",
                "hash_mod('s',metadata.partition)",
                "mod('s',3)",
                "date_format(0,key.string)",
                "date_format(0, 'yyyy-]')",
                "to_date(0,'No/Zone')",
                "value.json('a.b')",
                "value.json('$.a..b')",
                "key.json('$.a[0]')",
                "header(key.string)",
                "parse_timestamp(1, 'yyyy')"
            })
    void testInvalidFunctionArguments(String expression) {
        assertThatThrownBy(
                        () ->
                                resolve(
                                        "p=" + expression,
                                        DataTypes.STRING(),
                                        KafkaValueConversionType.PARSE_JSON,
                                        "UTC"))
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
    }

    @Test
    void testSourceRestrictionsAndTargetTypes() {
        for (KafkaValueConversionType type :
                Arrays.asList(KafkaValueConversionType.BINARY, KafkaValueConversionType.STRING)) {
            assertThatThrownBy(
                            () -> resolve("p=value.json('$.s')", DataTypes.STRING(), type, "UTC"))
                    .isInstanceOf(InvalidTableException.class)
                    .hasMessageContaining("requires parse_json");
        }
        assertThatThrownBy(() -> eval("value.string", DataTypes.STRING()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("requires string");
        assertThatThrownBy(() -> eval("metadata.timestamp", DataTypes.INT()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> eval("key.bytes", DataTypes.STRING()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> eval("to_date(0)", DataTypes.INT()))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThatThrownBy(() -> eval("value.json('$.id')", DataTypes.ARRAY(DataTypes.BIGINT())))
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Cannot assign");
        assertThat(
                        resolve(
                                        "p=metadata.partition",
                                        DataTypes.BIGINT(),
                                        KafkaValueConversionType.BINARY,
                                        "UTC")
                                .type())
                .isEqualTo(Type.INT);
    }

    @Test
    void testServiceProviderBindsAndEvaluates() {
        KafkaPartitionExpression expression =
                resolve(
                        "p=required_header('region')",
                        DataTypes.STRING(),
                        KafkaValueConversionType.BINARY,
                        "UTC");
        assertThat(expression.type()).isEqualTo(Type.STRING);
        assertThat(expression.compile().eval(record)).isEqualTo("EAST");
    }

    private Object eval(String expression, DataType target) {
        return resolve("p=" + expression, target, KafkaValueConversionType.PARSE_JSON, "UTC")
                .compile()
                .eval(record);
    }

    private KafkaPartitionExpression resolve(
            String input, DataType type, KafkaValueConversionType conversion, String zone) {
        return registry.resolve(
                        input,
                        Collections.singletonList("p"),
                        DataTypes.ROW(DataTypes.FIELD("p", type)),
                        conversion,
                        ZoneId.of(zone))
                .get("p");
    }

    /** Test SPI provider that makes eager evaluation observable. */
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
        public String valueString() {
            return " value ";
        }

        @Override
        public String keyString() {
            return "TEST";
        }

        @Override
        public byte[] keyBytes() {
            return new byte[] {1, 2};
        }

        @Override
        public Object keyJson(List<String> path) {
            return path.equals(Collections.singletonList("id")) ? 45 : null;
        }

        @Override
        public Object valueJson(List<String> path) {
            return path.equals(Arrays.asList("event", "time")) ? 3600000L : null;
        }

        @Override
        public String header(String name) {
            return "region".equals(name) ? "EAST" : null;
        }
    }
}
