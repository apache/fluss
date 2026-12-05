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
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.DateTimeUtils;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalTime;
import java.util.TimeZone;

import static org.apache.fluss.types.DataTypeChecks.getPrecision;
import static org.apache.fluss.types.DataTypeChecks.getScale;

/** Lenient scalar conversions for Variant field projections. */
final class VariantCasts {

    private VariantCasts() {}

    static boolean supports(DataType target) {
        switch (target.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
            case STRING:
            case BYTES:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return true;
            default:
                return false;
        }
    }

    @Nullable
    static Object cast(@Nullable Variant value, DataType target) {
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.isShortString()) {
            return cast(value.getString(), DataTypeRoot.STRING, target);
        }
        if (!value.isPrimitive()) {
            return null;
        }
        switch (value.primitiveType()) {
            case VariantUtil.PRIMITIVE_TYPE_TRUE:
            case VariantUtil.PRIMITIVE_TYPE_FALSE:
                return cast(value.getBoolean(), DataTypeRoot.BOOLEAN, target);
            case VariantUtil.PRIMITIVE_TYPE_INT8:
            case VariantUtil.PRIMITIVE_TYPE_INT16:
            case VariantUtil.PRIMITIVE_TYPE_INT32:
            case VariantUtil.PRIMITIVE_TYPE_INT64:
                return cast(value.getLong(), DataTypeRoot.BIGINT, target);
            case VariantUtil.PRIMITIVE_TYPE_FLOAT:
                return cast(value.getFloat(), DataTypeRoot.FLOAT, target);
            case VariantUtil.PRIMITIVE_TYPE_DOUBLE:
                return cast(value.getDouble(), DataTypeRoot.DOUBLE, target);
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL4:
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL8:
            case VariantUtil.PRIMITIVE_TYPE_DECIMAL16:
                return cast(value.getDecimal(), DataTypeRoot.DECIMAL, target);
            case VariantUtil.PRIMITIVE_TYPE_STRING:
                return cast(value.getString(), DataTypeRoot.STRING, target);
            case VariantUtil.PRIMITIVE_TYPE_BINARY:
                return cast(value.getBinary(), DataTypeRoot.BYTES, target);
            case VariantUtil.PRIMITIVE_TYPE_DATE:
                return cast(value.getDate(), DataTypeRoot.DATE, target);
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP:
                return cast(
                        value.getTimestamp(), DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE, target);
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP_NTZ:
                return cast(
                        value.getTimestampNtz(), DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE, target);
            default:
                return null;
        }
    }

    @Nullable
    private static Object cast(Object value, DataTypeRoot source, DataType target) {
        try {
            if (source == target.getTypeRoot()
                    && (source == DataTypeRoot.BOOLEAN
                            || source == DataTypeRoot.BIGINT
                            || source == DataTypeRoot.FLOAT
                            || source == DataTypeRoot.DOUBLE
                            || source == DataTypeRoot.STRING)) {
                return value;
            }
            switch (target.getTypeRoot()) {
                case STRING:
                    return stringValue(value, source);
                case BOOLEAN:
                    if (value instanceof Boolean) {
                        return value;
                    }
                    if (source == DataTypeRoot.STRING) {
                        String text = ((String) value).trim();
                        return "true".equalsIgnoreCase(text)
                                ? Boolean.TRUE
                                : "false".equalsIgnoreCase(text) ? Boolean.FALSE : null;
                    }
                    return isNumeric(source) ? numeric(value).signum() != 0 : null;
                case TINYINT:
                case SMALLINT:
                case INTEGER:
                case BIGINT:
                    if (!canCastNumber(source)) {
                        return null;
                    }
                    long integral;
                    if (value instanceof Float || value instanceof Double) {
                        double floating = ((Number) value).doubleValue();
                        // Long.MAX_VALUE rounds to 2^63 as a double, so the upper bound is
                        // exclusive.
                        if (!Double.isFinite(floating)
                                || floating < -0x1p63
                                || floating >= 0x1p63) {
                            return null;
                        }
                        integral = (long) floating;
                    } else {
                        integral =
                                value instanceof String
                                        ? Long.parseLong(((String) value).trim())
                                        : value instanceof Byte
                                                        || value instanceof Short
                                                        || value instanceof Integer
                                                        || value instanceof Long
                                                ? ((Number) value).longValue()
                                                : numeric(value)
                                                        .setScale(0, RoundingMode.DOWN)
                                                        .longValueExact();
                    }
                    switch (target.getTypeRoot()) {
                        case TINYINT:
                            return integral < Byte.MIN_VALUE || integral > Byte.MAX_VALUE
                                    ? null
                                    : (byte) integral;
                        case SMALLINT:
                            return integral < Short.MIN_VALUE || integral > Short.MAX_VALUE
                                    ? null
                                    : (short) integral;
                        case INTEGER:
                            return integral < Integer.MIN_VALUE || integral > Integer.MAX_VALUE
                                    ? null
                                    : (int) integral;
                        default:
                            return integral;
                    }
                case FLOAT:
                case DOUBLE:
                    if (!canCastNumber(source)) {
                        return null;
                    }
                    double doubleValue =
                            value instanceof Boolean
                                    ? ((Boolean) value ? 1d : 0d)
                                    : value instanceof Number
                                            ? ((Number) value).doubleValue()
                                            : Double.parseDouble(((String) value).trim());
                    if (!Double.isFinite(doubleValue)
                            && !(value instanceof Double || value instanceof Float)) {
                        return null;
                    }
                    if (target.getTypeRoot() == DataTypeRoot.DOUBLE) {
                        return doubleValue;
                    }
                    float floatValue = (float) doubleValue;
                    return Double.isFinite(doubleValue) && !Float.isFinite(floatValue)
                            ? null
                            : floatValue;
                case DECIMAL:
                    return canCastNumber(source)
                            ? Decimal.fromBigDecimal(
                                    numeric(value), getPrecision(target), getScale(target))
                            : null;
                case BYTES:
                    return value instanceof byte[]
                            ? value
                            : value instanceof String
                                    ? ((String) value).getBytes(StandardCharsets.UTF_8)
                                    : null;
                case DATE:
                    return source == DataTypeRoot.DATE
                            ? value
                            : value instanceof String
                                    ? DateTimeUtils.parseDate((String) value)
                                    : null;
                case TIME_WITHOUT_TIME_ZONE:
                    if (!(value instanceof String)) {
                        return null;
                    }
                    int millis = (int) (LocalTime.parse((String) value).toNanoOfDay() / 1_000_000);
                    int unit = (int) Math.pow(10, Math.max(0, 3 - getPrecision(target)));
                    return millis / unit * unit;
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                    return timestamp(value, source, target);
                default:
                    return null;
            }
        } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
            return null;
        }
    }

    private static boolean isNumeric(DataTypeRoot source) {
        switch (source) {
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
                return true;
            default:
                return false;
        }
    }

    private static boolean canCastNumber(DataTypeRoot source) {
        return isNumeric(source) || source == DataTypeRoot.BOOLEAN || source == DataTypeRoot.STRING;
    }

    private static BigDecimal numeric(Object value) {
        if (value instanceof BigDecimal) {
            return (BigDecimal) value;
        }
        if (value instanceof Boolean) {
            return (Boolean) value ? BigDecimal.ONE : BigDecimal.ZERO;
        }
        return new BigDecimal(value.toString().trim());
    }

    private static String stringValue(Object value, DataTypeRoot source) {
        switch (source) {
            case DATE:
                return DateTimeUtils.formatDate((Integer) value);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return DateTimeUtils.formatTimestampNtz(TimestampNtz.fromMicros((Long) value), 6);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                long micros = (Long) value;
                return DateTimeUtils.formatTimestampLtz(
                        TimestampLtz.fromEpochMillis(
                                Math.floorDiv(micros, 1000L),
                                (int) Math.floorMod(micros, 1000L) * 1000),
                        6);
            case BYTES:
                return new String((byte[]) value, StandardCharsets.UTF_8);
            default:
                return value instanceof BigDecimal
                        ? ((BigDecimal) value).toPlainString()
                        : value.toString();
        }
    }

    @Nullable
    private static Object timestamp(Object value, DataTypeRoot source, DataType target) {
        int precision = getPrecision(target);
        boolean local = target.getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
        if (value instanceof String) {
            return local
                    ? DateTimeUtils.parseTimestampData(
                            (String) value, precision, TimeZone.getTimeZone("UTC"))
                    : DateTimeUtils.parseTimestampData((String) value, precision);
        }
        long micros;
        if (source == DataTypeRoot.DATE) {
            micros = Math.multiplyExact(((Number) value).longValue(), 86_400_000_000L);
        } else if (source == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                || source == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE) {
            micros = (Long) value;
        } else {
            return null;
        }
        if (precision < 6) {
            long unit = (long) Math.pow(10, 6 - precision);
            micros = Math.multiplyExact(Math.floorDiv(micros, unit), unit);
        }
        return local
                ? TimestampLtz.fromEpochMillis(
                        Math.floorDiv(micros, 1000L), (int) Math.floorMod(micros, 1000L) * 1000)
                : TimestampNtz.fromMicros(micros);
    }
}
