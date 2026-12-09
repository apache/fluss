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
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.BoundCall;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;
import org.apache.fluss.row.TimestampLtz;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;
import java.util.function.Function;

/** Built-in binders validate once and capture constants in the compiled call. */
final class BuiltInPartitionFunctions implements KafkaPartitionFunction {
    private final String name;
    private final int minArgs;
    private final int maxArgs;
    private final Binder binder;

    private BuiltInPartitionFunctions(String name, int minArgs, int maxArgs, Binder binder) {
        this.name = name;
        this.minArgs = minArgs;
        this.maxArgs = maxArgs;
        this.binder = binder;
    }

    static void register(Consumer<KafkaPartitionFunction> registry) {
        registry.accept(
                new BuiltInPartitionFunctions(
                        "header",
                        1,
                        1,
                        (args, type, zone) -> {
                            String name = stringLiteral(args.get(0));
                            return new BoundCall(
                                    Type.STRING, ignored -> record -> record.header(name));
                        }));

        registry.accept(
                new BuiltInPartitionFunctions(
                        "date_format", 2, 3, (args, type, zone) -> format(args, zone, false)));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "from_unixtime", 2, 3, (args, type, zone) -> format(args, zone, true)));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "to_date",
                        1,
                        2,
                        (args, type, zone) -> {
                            requireTimestamp(args.get(0));
                            ZoneId tz = zone(args, 1, zone);
                            return unary(
                                    Type.DATE,
                                    value ->
                                            Math.toIntExact(
                                                    instant(value)
                                                            .atZone(tz)
                                                            .toLocalDate()
                                                            .toEpochDay()));
                        }));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "parse_timestamp",
                        2,
                        3,
                        (args, type, zone) -> {
                            requireType(args.get(0), Type.STRING);
                            DateTimeFormatter format = formatter(args, zone);
                            return unary(
                                    Type.BIGINT,
                                    value -> {
                                        TemporalAccessor parsed = format.parse((String) value);
                                        if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
                                            return Instant.from(parsed).toEpochMilli();
                                        }
                                        return LocalDate.from(parsed)
                                                .atStartOfDay(format.getZone())
                                                .toInstant()
                                                .toEpochMilli();
                                    });
                        }));

        registry.accept(stringFunction("lower", s -> s.toLowerCase(Locale.ROOT)));
        registry.accept(stringFunction("upper", s -> s.toUpperCase(Locale.ROOT)));
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public BoundCall bind(
            List<KafkaPartitionExpression> args,
            KafkaValueConversionType valueType,
            ZoneId defaultZone) {
        if (args.size() < minArgs || args.size() > maxArgs) {
            throw invalid("Wrong number of arguments to " + name + " (got " + args.size() + ")");
        }
        try {
            return binder.bind(args, valueType, defaultZone);
        } catch (DateTimeException | IllegalArgumentException e) {
            throw new InvalidTableException(
                    "Invalid constant in " + name + ": " + e.getMessage(), e);
        }
    }

    private static BuiltInPartitionFunctions stringFunction(
            String name, Function<String, String> transform) {
        return new BuiltInPartitionFunctions(
                name,
                1,
                1,
                (args, type, zone) -> {
                    requireType(args.get(0), Type.STRING);
                    return unary(Type.STRING, v -> transform.apply((String) v));
                });
    }

    private static BoundCall unary(Type result, Function<Object, Object> transform) {
        return new BoundCall(
                result,
                args ->
                        record -> {
                            Object value = args.get(0).eval(record);
                            return value == null ? null : transform.apply(value);
                        });
    }

    private static BoundCall format(
            List<KafkaPartitionExpression> args, ZoneId zone, boolean seconds) {
        if (seconds) {
            requireType(args.get(0), Type.BIGINT);
        } else {
            requireTimestamp(args.get(0));
        }
        DateTimeFormatter format = formatter(args, zone);
        return unary(
                Type.STRING,
                v ->
                        format.format(
                                seconds
                                        ? Instant.ofEpochSecond(((Number) v).longValue())
                                        : instant(v)));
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

    private static void requireTimestamp(KafkaPartitionExpression arg) {
        if (arg.type() != Type.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
            requireType(arg, Type.BIGINT);
        }
    }

    private static void requireType(KafkaPartitionExpression arg, Type expected) {
        Type type = arg.type();
        if (type != expected
                && type != Type.NULL
                && !(expected == Type.STRING && type == Type.CHAR)
                && !(expected == Type.BIGINT && type == Type.INT)) {
            throw invalid("Expected " + expected + " argument, found " + type);
        }
    }

    private static InvalidTableException invalid(String message) {
        return new InvalidTableException(message + " in Kafka partition expression.");
    }

    @FunctionalInterface
    private interface Binder {
        BoundCall bind(
                List<KafkaPartitionExpression> args,
                KafkaValueConversionType valueType,
                ZoneId zone);
    }
}
