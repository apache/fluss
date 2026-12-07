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

import org.apache.fluss.metadata.kafka.partition.KafkaPartitionExpression;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Evaluator;
import org.apache.fluss.metadata.kafka.partition.KafkaRecordEvalContext;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.concurrent.ThreadSafe;

import java.math.BigDecimal;
import java.util.function.Function;

import static org.apache.fluss.utils.DateTimeUtils.timestampToMicros;
import static org.apache.fluss.utils.DateTimeUtils.timestampToNanos;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A compiled mapping from a Kafka record to one typed physical partition column. */
@ThreadSafe
final class KafkaPartitionExtractor {
    private final String column;
    private final int position;
    private final Evaluator evaluator;
    private final Function<Object, Object> convert;

    KafkaPartitionExtractor(
            String column, int position, KafkaPartitionExpression expression, DataType target) {
        this.column = column;
        this.position = position;
        this.evaluator = expression.compile();
        this.convert = converter(target);
    }

    void setField(GenericRow row, KafkaRecordEvalContext context) {
        try {
            Object value =
                    checkNotNull(evaluator.eval(context), "Partition expression returned null.");
            row.setField(position, convert.apply(value));
        } catch (RuntimeException e) {
            throw new KafkaRecordEncodingException(
                    "Invalid Kafka partition column '" + column + "': " + e.getMessage(), e);
        }
    }

    private static Function<Object, Object> converter(DataType target) {
        DataTypeRoot root = target.getTypeRoot();
        switch (root) {
            case BINARY:
            case BYTES:
                int width = root == DataTypeRoot.BINARY ? DataTypeChecks.getLength(target) : -1;
                return value -> {
                    byte[] bytes =
                            value instanceof byte[]
                                    ? (byte[]) value
                                    : (byte[])
                                            PartitionUtils.parseValueOfType((String) value, root);
                    checkArgument(
                            width < 0 || bytes.length == width,
                            "Incorrect byte length for %s.",
                            target);
                    return bytes;
                };
            case TINYINT:
                return value ->
                        value instanceof Number
                                ? decimal(value).byteValueExact()
                                : parse(value, root);
            case SMALLINT:
                return value ->
                        value instanceof Number
                                ? decimal(value).shortValueExact()
                                : parse(value, root);
            case INTEGER:
                return value -> {
                    if (value instanceof Integer) {
                        return value;
                    }
                    return value instanceof Number
                            ? decimal(value).intValueExact()
                            : parse(value, root);
                };
            case BIGINT:
                return value -> {
                    if (value instanceof Integer || value instanceof Long) {
                        return ((Number) value).longValue();
                    }
                    return value instanceof Number
                            ? decimal(value).longValueExact()
                            : parse(value, root);
                };
            case DATE:
                return value -> value instanceof Integer ? value : parse(value, root);
            case TIME_WITHOUT_TIME_ZONE:
                int millisPerUnit =
                        (int) Math.pow(10, Math.max(0, 3 - DataTypeChecks.getPrecision(target)));
                return value -> {
                    int time = (Integer) parse(value, root);
                    return time - time % millisPerUnit;
                };
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return timestampConverter(root, DataTypeChecks.getPrecision(target));
            case FLOAT:
            case DOUBLE:
                return value -> {
                    Number number = (Number) parse(value, root);
                    checkArgument(
                            Double.isFinite(number.doubleValue())
                                    || "Inf".equals(value)
                                    || "-Inf".equals(value)
                                    || "NaN".equals(value),
                            "Non-finite or overflowing %s.",
                            target);
                    return number;
                };
            default:
                return value -> parse(value, root);
        }
    }

    private static Object parse(Object value, DataTypeRoot root) {
        return PartitionUtils.parseValueOfType(value.toString(), root);
    }

    private static BigDecimal decimal(Object number) {
        return number instanceof BigDecimal
                ? (BigDecimal) number
                : new BigDecimal(number.toString());
    }

    private static Function<Object, Object> timestampConverter(DataTypeRoot root, int precision) {
        int nanosPerUnit = (int) Math.pow(10, 9 - precision);
        return value -> {
            long millis;
            int nanos;
            if (root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE) {
                TimestampNtz timestamp = (TimestampNtz) parse(value, root);
                millis = timestamp.getMillisecond();
                nanos = timestamp.getNanoOfMillisecond();
            } else if (value instanceof Number) {
                millis = value instanceof Long ? (Long) value : decimal(value).longValueExact();
                nanos = 0;
            } else {
                TimestampLtz timestamp = (TimestampLtz) parse(value, root);
                millis = timestamp.getEpochMillisecond();
                nanos = timestamp.getNanoOfMillisecond();
            }
            // Route by the same precision that the physical Arrow column will retain.
            int fraction = (int) Math.floorMod(millis, 1000L) * 1_000_000 + nanos;
            int normalized = fraction - fraction % nanosPerUnit;
            millis = Math.subtractExact(millis, (fraction / 1_000_000) - (normalized / 1_000_000));
            nanos = normalized % 1_000_000;
            if (precision > 6) {
                timestampToNanos(millis, nanos);
            } else if (precision > 3) {
                timestampToMicros(millis, nanos);
            }
            return root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                    ? TimestampNtz.fromMillis(millis, nanos)
                    : TimestampLtz.fromEpochMillis(millis, nanos);
        };
    }
}
