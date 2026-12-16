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

import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.types.DataTypeRoot;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;

/** Validates built-in calls and binds their constant arguments at schema resolution time. */
final class BuiltInPartitionFunctions {
    private BuiltInPartitionFunctions() {}

    static KafkaPartitionExpression bind(
            String name, List<KafkaPartitionExpression> args, ZoneId defaultZone) {
        DataTypeRoot resultType;
        Function<Object, Object> transform;
        try {
            switch (name) {
                case "header":
                    requireArity(name, args, 1, 1);
                    String header = stringLiteral(args.get(0));
                    return new KafkaPartitionExpression(
                            name,
                            args,
                            DataTypeRoot.STRING,
                            defaultZone,
                            record -> record.header(header));
                case "date_format":
                    requireArity(name, args, 2, 3);
                    requireTimestamp(args.get(0));
                    DateTimeFormatter dateFormat = formatter(args, defaultZone);
                    resultType = DataTypeRoot.STRING;
                    transform = value -> dateFormat.format(instant(value));
                    break;
                case "from_unixtime":
                    requireArity(name, args, 2, 3);
                    requireType(args.get(0), DataTypeRoot.BIGINT);
                    DateTimeFormatter unixFormat = formatter(args, defaultZone);
                    resultType = DataTypeRoot.STRING;
                    transform =
                            value ->
                                    unixFormat.format(
                                            Instant.ofEpochSecond(((Number) value).longValue()));
                    break;
                case "to_date":
                    requireArity(name, args, 1, 2);
                    requireTimestamp(args.get(0));
                    ZoneId zone = zone(args, 1, defaultZone);
                    resultType = DataTypeRoot.DATE;
                    transform =
                            value ->
                                    Math.toIntExact(
                                            instant(value).atZone(zone).toLocalDate().toEpochDay());
                    break;
                case "parse_timestamp":
                    requireArity(name, args, 2, 3);
                    requireType(args.get(0), DataTypeRoot.STRING);
                    DateTimeFormatter parser = formatter(args, defaultZone);
                    resultType = DataTypeRoot.BIGINT;
                    transform = value -> parseTimestamp((String) value, parser);
                    break;
                case "lower":
                case "upper":
                    requireArity(name, args, 1, 1);
                    requireType(args.get(0), DataTypeRoot.STRING);
                    resultType = DataTypeRoot.STRING;
                    transform =
                            "lower".equals(name)
                                    ? value -> ((String) value).toLowerCase(Locale.ROOT)
                                    : value -> ((String) value).toUpperCase(Locale.ROOT);
                    break;
                default:
                    throw new InvalidTableException(
                            "Unknown Kafka partition function '" + name + "'.");
            }
        } catch (DateTimeException | IllegalArgumentException e) {
            throw new InvalidTableException(
                    "Invalid constant in " + name + ": " + e.getMessage(), e);
        }

        KafkaPartitionExpression input = args.get(0);
        return new KafkaPartitionExpression(
                name,
                args,
                resultType,
                defaultZone,
                record -> {
                    Object value = input.eval(record);
                    return value == null ? null : transform.apply(value);
                });
    }

    private static long parseTimestamp(String value, DateTimeFormatter parser) {
        TemporalAccessor parsed = parser.parse(value);
        if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
            return Instant.from(parsed).toEpochMilli();
        }
        return LocalDate.from(parsed).atStartOfDay(parser.getZone()).toInstant().toEpochMilli();
    }

    private static DateTimeFormatter formatter(
            List<KafkaPartitionExpression> args, ZoneId defaultZone) {
        return DateTimeFormatter.ofPattern(stringLiteral(args.get(1)), Locale.ROOT)
                .withZone(zone(args, 2, defaultZone));
    }

    private static ZoneId zone(
            List<KafkaPartitionExpression> args, int position, ZoneId defaultZone) {
        return args.size() == position ? defaultZone : ZoneId.of(stringLiteral(args.get(position)));
    }

    private static Instant instant(Object value) {
        return value instanceof TimestampLtz
                ? ((TimestampLtz) value).toInstant()
                : Instant.ofEpochMilli(((Number) value).longValue());
    }

    private static String stringLiteral(KafkaPartitionExpression arg) {
        if (!(arg.literal() instanceof String)) {
            throw invalid("Expected a STRING literal");
        }
        return (String) arg.literal();
    }

    private static void requireArity(
            String name, List<KafkaPartitionExpression> args, int min, int max) {
        if (args.size() < min || args.size() > max) {
            throw invalid("Wrong number of arguments to " + name + " (got " + args.size() + ")");
        }
    }

    private static void requireTimestamp(KafkaPartitionExpression arg) {
        if (arg.type() != DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
            requireType(arg, DataTypeRoot.BIGINT);
        }
    }

    private static void requireType(KafkaPartitionExpression arg, DataTypeRoot expected) {
        DataTypeRoot type = arg.type();
        if (type != expected
                && !(expected == DataTypeRoot.STRING && type == DataTypeRoot.CHAR)
                && !(expected == DataTypeRoot.BIGINT && type == DataTypeRoot.INTEGER)) {
            throw invalid("Expected " + expected + " argument, found " + type);
        }
    }

    private static InvalidTableException invalid(String message) {
        return new InvalidTableException(message + " in Kafka partition expression.");
    }
}
