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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the lenient scalar cast contract, independently of Arrow storage. */
class VariantCastsTest {
    @ParameterizedTest
    @CsvSource(
            value = {
                "0000-01-01 00:00:00 | 0000-01-01T00:00:00 | 0000-01-01T00:00:00",
                "9999-12-31 23:59:59.999999999 | 9999-12-31T23:59:59.999999999 | 9999-12-31T23:59:59.999999999",
                "+999999999-12-31 23:59:59 | NULL | NULL",
                "-999999999-01-01 00:00:00 | NULL | NULL",
                "+10000-01-01 00:00:00 | NULL | +10000-01-01T00:00:00",
                "-0001-12-31 23:59:59.999999999 | NULL | -0001-12-31T23:59:59.999999999",
                "9999-12-31 23:59:59-01:00 | NULL | +10000-01-01T00:59:59",
                "0000-01-01 00:00:00+01:00 | NULL | -0001-12-31T23:00:00",
                "+10000-01-01 00:59:59+01:00 | 9999-12-31T23:59:59 | 9999-12-31T23:59:59",
                "0000-01-01 00:00:00+14:59 | NULL | -0001-12-31T09:01:00",
                "-0001-12-31 09:00:59.999999999Z | NULL | NULL",
                "9999-12-31 23:59:59.999999999-14:59 | NULL | +10000-01-01T14:58:59.999999999",
                "+10000-01-01 14:59:00Z | NULL | NULL"
            },
            delimiter = '|',
            nullValues = "NULL")
    void testTimestampStringBoundaries(String text, String expectedNtz, String expectedLtz) {
        assertTimestampBoundaries(Variant.ofString(text), expectedNtz, expectedLtz);
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "-9223372036854775808 | NULL | NULL",
                "9223372036854775807 | NULL | NULL",
                "-62167219200000001 | NULL | -0001-12-31T23:59:59.999999",
                "-62167219200000000 | 0000-01-01T00:00:00 | 0000-01-01T00:00:00",
                "253402300799999999 | 9999-12-31T23:59:59.999999 | 9999-12-31T23:59:59.999999",
                "253402300800000000 | NULL | +10000-01-01T00:00:00",
                "-62167273140000001 | NULL | NULL",
                "-62167273140000000 | NULL | -0001-12-31T09:01:00",
                "253402354739999999 | NULL | +10000-01-01T14:58:59.999999",
                "253402354740000000 | NULL | NULL"
            },
            delimiter = '|',
            nullValues = "NULL")
    void testNativeTimestampBoundaries(long micros, String expectedNtz, String expectedLtz) {
        assertTimestampBoundaries(
                primitive(VariantUtil.encodeTimestamp(micros)), expectedNtz, expectedLtz);
        assertTimestampBoundaries(
                primitive(VariantUtil.encodeTimestampNtz(micros)), expectedNtz, expectedLtz);
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "-2147483648 | NULL",
                "2147483647 | NULL",
                "-719528 | 0000-01-01T00:00:00",
                "2932896 | 9999-12-31T00:00:00"
            },
            delimiter = '|',
            nullValues = "NULL")
    void testDateTimestampBoundaries(int epochDay, String expected) {
        assertTimestampBoundaries(primitive(VariantUtil.encodeDate(epochDay)), expected, expected);
    }

    private static void assertTimestampBoundaries(
            Variant value, String expectedNtz, String expectedLtz) {
        ChronoUnit[] units = {
            ChronoUnit.SECONDS, ChronoUnit.MILLIS, ChronoUnit.MICROS, ChronoUnit.NANOS
        };
        for (int i = 0; i < units.length; i++) {
            int precision = i * 3;
            assertThat(VariantCasts.cast(value, DataTypes.TIMESTAMP(precision)))
                    .as("TIMESTAMP(%s) from %s", precision, value)
                    .isEqualTo(
                            expectedNtz == null
                                    ? null
                                    : TimestampNtz.fromLocalDateTime(
                                            LocalDateTime.parse(expectedNtz)
                                                    .truncatedTo(units[i])));
            assertThat(VariantCasts.cast(value, DataTypes.TIMESTAMP_LTZ(precision)))
                    .as("TIMESTAMP_LTZ(%s) from %s", precision, value)
                    .isEqualTo(
                            expectedLtz == null
                                    ? null
                                    : TimestampLtz.fromInstant(
                                            // Instant#truncatedTo rounds toward zero before 1970
                                            // on Java 8 (JDK-8134928), so truncate as a local time.
                                            LocalDateTime.parse(expectedLtz)
                                                    .truncatedTo(units[i])
                                                    .toInstant(ZoneOffset.UTC)));
        }
    }

    @ParameterizedTest
    @CsvSource(
            value = {
                "1970-01-01 00:00:00.123456Z | 6 | 1970-01-01T00:00:00.123456",
                "1970-01-01T08:00:00.123456789+08:00 | 9 | 1970-01-01T00:00:00.123456789",
                "1969-12-31 16:00:00.123456-08:00 | 3 | 1970-01-01T00:00:00.123",
                "1969-12-31 23:59:59.999999Z | 0 | 1969-12-31T23:59:59",
                "2024-02-29 | 6 | 2024-02-29T00:00:00",
                "2024-02-29 12:00:00 | 6 | 2024-02-29T12:00:00",
                "2026-02-30 12:00:00 | 6 | NULL",
                "2025-02-29 12:00:00 | 6 | NULL",
                "1900-02-29 12:00:00 | 6 | NULL",
                "2000-02-29 12:00:00 | 6 | 2000-02-29T12:00:00",
                "2026-04-31 12:00:00 | 6 | NULL",
                "2026-13-01 12:00:00 | 6 | NULL",
                "2026-01-00 12:00:00 | 6 | NULL",
                "2026-01-01 24:00:00 | 6 | NULL",
                "2026-01-01 12:00:00+19:00 | 6 | NULL",
                "2026-01-01 12:00:00.1234567890 | 6 | NULL"
            },
            delimiter = '|',
            nullValues = "NULL")
    void testTimestampStrings(String text, int precision, String expected) {
        Variant value = Variant.ofString(text);
        assertThat(VariantCasts.cast(value, DataTypes.TIMESTAMP_LTZ(precision)))
                .isEqualTo(
                        expected == null
                                ? null
                                : TimestampLtz.fromInstant(Instant.parse(expected + "Z")));
        assertThat(VariantCasts.cast(value, DataTypes.TIMESTAMP(precision)))
                .isEqualTo(
                        expected == null
                                ? null
                                : TimestampNtz.fromLocalDateTime(LocalDateTime.parse(expected)));
    }

    @ParameterizedTest
    @MethodSource("timestampRoundTrips")
    void testTimestampStringRoundTrip(long micros, int precision) {
        for (boolean local : new boolean[] {false, true}) {
            Variant value =
                    primitive(
                            local
                                    ? VariantUtil.encodeTimestamp(micros)
                                    : VariantUtil.encodeTimestampNtz(micros));
            DataType target =
                    local ? DataTypes.TIMESTAMP_LTZ(precision) : DataTypes.TIMESTAMP(precision);
            String text = (String) VariantCasts.cast(value, DataTypes.STRING());
            assertThat(VariantCasts.cast(Variant.ofString(text), target))
                    .isEqualTo(VariantCasts.cast(value, target));
        }
    }

    static Stream<Arguments> timestampRoundTrips() {
        return Stream.of(0L, 123456L, -1L, -123456L)
                .flatMap(
                        value ->
                                Stream.of(0, 3, 6, 9)
                                        .map(precision -> Arguments.of(value, precision)));
    }

    static Stream<Arguments> casts() {
        return Stream.of(
                Arguments.of("null", DataTypes.STRING(), null),
                Arguments.of("{}", DataTypes.STRING(), null),
                Arguments.of("[]", DataTypes.INT(), null),
                Arguments.of("true", DataTypes.BIGINT(), 1L),
                Arguments.of("0", DataTypes.BOOLEAN(), false),
                Arguments.of("-3", DataTypes.BOOLEAN(), true),
                Arguments.of("\"true\"", DataTypes.BOOLEAN(), true),
                Arguments.of("\"invalid\"", DataTypes.BOOLEAN(), null),
                Arguments.of("128", DataTypes.TINYINT(), null),
                Arguments.of("127", DataTypes.TINYINT(), (byte) 127),
                Arguments.of("32768", DataTypes.SMALLINT(), null),
                Arguments.of("-32768", DataTypes.SMALLINT(), (short) -32768),
                Arguments.of("2147483648", DataTypes.INT(), null),
                Arguments.of("\"9223372036854775807\"", DataTypes.BIGINT(), Long.MAX_VALUE),
                Arguments.of("\"9223372036854775808\"", DataTypes.BIGINT(), null),
                Arguments.of("-12.75", DataTypes.INT(), -12),
                Arguments.of("\"12.5\"", DataTypes.INT(), null),
                Arguments.of("\"1e300\"", DataTypes.FLOAT(), null),
                Arguments.of("\"1e400\"", DataTypes.DOUBLE(), null),
                Arguments.of("\"1.25\"", DataTypes.FLOAT(), 1.25f),
                Arguments.of("1", DataTypes.DOUBLE(), 1d),
                Arguments.of(
                        "\"12.34\"",
                        DataTypes.DECIMAL(4, 2),
                        Decimal.fromBigDecimal(new BigDecimal("12.34"), 4, 2)),
                Arguments.of("\"123.45\"", DataTypes.DECIMAL(4, 2), null),
                Arguments.of("\"99.995\"", DataTypes.DECIMAL(4, 2), null),
                Arguments.of("\"0.005\"", DataTypes.DECIMAL(4, 2), decimal("0.01")),
                Arguments.of("\"0.0009\"", DataTypes.DECIMAL(4, 2), decimal("0.00")),
                Arguments.of("\"1e1\"", DataTypes.DECIMAL(4, 2), decimal("10.00")),
                // Extreme exponents must not be expanded.
                Arguments.of("\"1e99999999\"", DataTypes.DECIMAL(4, 2), null),
                Arguments.of("\"-1e-99999999\"", DataTypes.DECIMAL(4, 2), decimal("0.00")),
                Arguments.of("\"0e99999999\"", DataTypes.DECIMAL(4, 2), decimal("0.00")),
                Arguments.of("42", DataTypes.STRING(), "42"),
                Arguments.of("\"汉字\"", DataTypes.BYTES(), "汉字".getBytes(StandardCharsets.UTF_8)),
                Arguments.of("\"1970-01-02\"", DataTypes.DATE(), 1),
                Arguments.of("\"invalid\"", DataTypes.DATE(), null),
                Arguments.of("\"01:02:03.456789\"", DataTypes.TIME(), 3723000),
                Arguments.of("\"01:02:03.456789\"", DataTypes.TIME(0), 3723000),
                Arguments.of("\"01:02:03.456789\"", DataTypes.TIME(1), 3723400),
                Arguments.of("\"01:02:03.456789\"", DataTypes.TIME(2), 3723450),
                Arguments.of("\"01:02:03.456789\"", DataTypes.TIME(3), 3723456),
                Arguments.of("\"invalid\"", DataTypes.TIME(), null),
                Arguments.of(
                        "\"1970-01-01 00:00:00.123456\"",
                        DataTypes.TIMESTAMP(3),
                        TimestampNtz.fromMillis(123)),
                Arguments.of(
                        "\"1970-01-01 00:00:00.123456\"",
                        DataTypes.TIMESTAMP_LTZ(3),
                        TimestampLtz.fromEpochMillis(123)));
    }

    private static Decimal decimal(String value) {
        return Decimal.fromBigDecimal(new BigDecimal(value), 4, 2);
    }

    static Stream<Arguments> nativeCasts() {
        return Stream.of(
                Arguments.of(Variant.ofFloat(1.25f), DataTypes.DOUBLE(), 1.25d),
                Arguments.of(Variant.ofDouble(1.25d), DataTypes.FLOAT(), 1.25f),
                Arguments.of(Variant.ofDouble(Double.POSITIVE_INFINITY), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofFloat(Float.NaN), DataTypes.FLOAT(), Float.NaN),
                Arguments.of(Variant.ofDouble(Double.NaN), DataTypes.BOOLEAN(), null),
                Arguments.of(Variant.ofDouble(Double.MAX_VALUE), DataTypes.FLOAT(), null),
                Arguments.of(Variant.ofInt(42), DataTypes.BIGINT(), 42L),
                Arguments.of(
                        primitive(VariantUtil.encodeDecimal(new BigDecimal("1234567890.12"))),
                        DataTypes.STRING(),
                        "1234567890.12"),
                Arguments.of(
                        primitive(
                                VariantUtil.encodeDecimal(
                                        new BigDecimal("12345678901234567890.12"))),
                        DataTypes.BIGINT(),
                        null),
                Arguments.of(primitive(VariantUtil.encodeDate(1)), DataTypes.DATE(), 1),
                Arguments.of(
                        primitive(VariantUtil.encodeDate(1)), DataTypes.STRING(), "1970-01-02"),
                Arguments.of(
                        primitive(VariantUtil.encodeDate(1)),
                        DataTypes.TIMESTAMP(6),
                        TimestampNtz.fromMillis(86400000)),
                Arguments.of(
                        primitive(VariantUtil.encodeTimestamp(-1)),
                        DataTypes.TIMESTAMP_LTZ(3),
                        TimestampLtz.fromEpochMillis(-1)),
                Arguments.of(
                        primitive(VariantUtil.encodeTimestampNtz(-1)),
                        DataTypes.TIMESTAMP(3),
                        TimestampNtz.fromMillis(-1)),
                Arguments.of(
                        primitive(VariantUtil.encodeTimestampNtz(123456)),
                        DataTypes.STRING(),
                        "1970-01-01 00:00:00.123456"),
                Arguments.of(
                        primitive(VariantUtil.encodeTimestamp(123456)),
                        DataTypes.STRING(),
                        "1970-01-01 00:00:00.123456Z"),
                // Legal long-form short strings must cast without changing their stored encoding.
                Arguments.of(primitive(new byte[] {64, 1, 0, 0, 0, 97}), DataTypes.STRING(), "a"),
                Arguments.of(
                        primitive(new byte[] {60, 2, 0, 0, 0, 97, 98}),
                        DataTypes.BYTES(),
                        new byte[] {97, 98}),
                Arguments.of(
                        primitive(new byte[] {60, 2, 0, 0, 0, 97, 98}), DataTypes.STRING(), "ab"));
    }

    static Stream<Arguments> floatingPointToIntegers() {
        return Stream.of(
                Arguments.of(Variant.ofFloat(1.0000001e10f), DataTypes.BIGINT(), 10000001024L),
                Arguments.of(Variant.ofFloat(-1.0000001e10f), DataTypes.BIGINT(), -10000001024L),
                Arguments.of(Variant.ofFloat(0x1p63f), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofFloat(-0x1p63f), DataTypes.BIGINT(), Long.MIN_VALUE),
                Arguments.of(
                        Variant.ofFloat(Math.nextDown(0x1p63f)),
                        DataTypes.BIGINT(),
                        9223371487098961920L),
                Arguments.of(Variant.ofFloat(Math.nextDown(-0x1p63f)), DataTypes.BIGINT(), null),
                Arguments.of(
                        Variant.ofDouble(1e18 + 128), DataTypes.BIGINT(), 1000000000000000128L),
                Arguments.of(Variant.ofDouble(0x1p63), DataTypes.BIGINT(), null),
                Arguments.of(
                        Variant.ofDouble((double) Long.MIN_VALUE),
                        DataTypes.BIGINT(),
                        Long.MIN_VALUE),
                Arguments.of(
                        Variant.ofDouble(Math.nextDown(0x1p63)),
                        DataTypes.BIGINT(),
                        9223372036854774784L),
                Arguments.of(
                        Variant.ofDouble(Math.nextUp(-0x1p63)),
                        DataTypes.BIGINT(),
                        -9223372036854774784L),
                Arguments.of(Variant.ofDouble(Math.nextDown(-0x1p63)), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofFloat(12.75f), DataTypes.BIGINT(), 12L),
                Arguments.of(Variant.ofDouble(-12.75), DataTypes.BIGINT(), -12L),
                Arguments.of(Variant.ofFloat(127.9f), DataTypes.TINYINT(), (byte) 127),
                Arguments.of(Variant.ofDouble(-128.9), DataTypes.TINYINT(), (byte) -128),
                Arguments.of(Variant.ofFloat(128f), DataTypes.TINYINT(), null),
                Arguments.of(Variant.ofFloat(32767.9f), DataTypes.SMALLINT(), (short) 32767),
                Arguments.of(Variant.ofDouble(-32768.9), DataTypes.SMALLINT(), (short) -32768),
                Arguments.of(Variant.ofDouble(32768d), DataTypes.SMALLINT(), null),
                Arguments.of(Variant.ofDouble(2147483647.9), DataTypes.INT(), Integer.MAX_VALUE),
                Arguments.of(Variant.ofDouble(-2147483648.9), DataTypes.INT(), Integer.MIN_VALUE),
                Arguments.of(Variant.ofFloat(0x1p31f), DataTypes.INT(), null),
                Arguments.of(Variant.ofFloat(Float.NaN), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofDouble(Double.NaN), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofFloat(Float.POSITIVE_INFINITY), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofFloat(Float.NEGATIVE_INFINITY), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofDouble(Double.POSITIVE_INFINITY), DataTypes.BIGINT(), null),
                Arguments.of(Variant.ofDouble(Double.NEGATIVE_INFINITY), DataTypes.BIGINT(), null));
    }

    private static Variant primitive(byte[] encoded) {
        return new Variant(Variant.emptyMetadata(), encoded);
    }

    @ParameterizedTest
    @MethodSource("nativeCasts")
    void testNativeCast(Variant value, DataType target, Object expected) {
        assertThat(VariantCasts.cast(value, target)).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("floatingPointToIntegers")
    void testFloatingPointToInteger(Variant value, DataType target, Object expected) {
        assertThat(VariantCasts.cast(value, target)).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("casts")
    void testCast(String json, DataType target, Object expected) {
        assertThat(VariantCasts.cast(Variant.fromJson(json), target)).isEqualTo(expected);
    }
}
