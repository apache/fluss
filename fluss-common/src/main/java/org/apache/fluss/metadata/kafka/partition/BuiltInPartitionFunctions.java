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
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Evaluator;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;

import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Built-in binders validate once and capture constants in the compiled call. */
final class BuiltInPartitionFunctions implements KafkaPartitionFunction {
    private static final Pattern JSON_FIELD = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_]*");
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
                        "value.json",
                        1,
                        1,
                        (args, type, zone) -> {
                            if (type != KafkaValueConversionType.PARSE_JSON) {
                                throw invalid("value.json requires parse_json value conversion");
                            }
                            List<String> path = jsonPath(args.get(0));
                            return new BoundCall(
                                    Type.JSON, ignored -> record -> record.valueJson(path));
                        }));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "key.json",
                        1,
                        1,
                        (args, type, zone) -> {
                            List<String> path = jsonPath(args.get(0));
                            return new BoundCall(
                                    Type.JSON, ignored -> record -> record.keyJson(path));
                        }));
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
                            requireType(args.get(0), Type.BIGINT);
                            ZoneId tz = zone(args, 1, zone);
                            return unary(
                                    Type.DATE,
                                    value ->
                                            Math.toIntExact(
                                                    Instant.ofEpochMilli(integer(value))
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

        registry.accept(
                new BuiltInPartitionFunctions(
                        "coalesce", 2, Integer.MAX_VALUE, (args, type, zone) -> coalesce(args)));
        registry.accept(stringFunction("lower", s -> s.toLowerCase(Locale.ROOT)));
        registry.accept(stringFunction("upper", s -> s.toUpperCase(Locale.ROOT)));
        registry.accept(stringFunction("trim", String::trim));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "substring", 2, 3, (args, type, zone) -> substring(args)));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "mod",
                        2,
                        2,
                        (args, type, zone) -> {
                            requireType(args.get(0), Type.BIGINT);
                            int divisor = divisor(args.get(1));
                            return unary(
                                    Type.INT, v -> (int) Math.floorMod(integer(v), (long) divisor));
                        }));
        registry.accept(
                new BuiltInPartitionFunctions(
                        "hash_mod",
                        2,
                        2,
                        (args, type, zone) -> {
                            int divisor = divisor(args.get(1));
                            return unary(
                                    Type.INT,
                                    v ->
                                            Math.floorMod(
                                                    v instanceof byte[]
                                                            ? Arrays.hashCode((byte[]) v)
                                                            : v.hashCode(),
                                                    divisor));
                        }));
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
        requireType(args.get(0), Type.BIGINT);
        DateTimeFormatter format = formatter(args, zone);
        return unary(
                Type.STRING,
                v ->
                        format.format(
                                seconds
                                        ? Instant.ofEpochSecond(integer(v))
                                        : Instant.ofEpochMilli(integer(v))));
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

    private static BoundCall substring(List<KafkaPartitionExpression> args) {
        requireType(args.get(0), Type.STRING);
        for (int i = 1; i < args.size(); i++) {
            requireType(args.get(i), Type.INT);
        }
        return new BoundCall(
                Type.STRING,
                compiled ->
                        record -> {
                            String s = (String) compiled.get(0).eval(record);
                            Object start = compiled.get(1).eval(record);
                            Object length =
                                    compiled.size() == 3
                                            ? compiled.get(2).eval(record)
                                            : Integer.MAX_VALUE;
                            if (s == null || start == null || length == null) {
                                return null;
                            }
                            int count = s.codePointCount(0, s.length());
                            int from = Math.min(count, Math.toIntExact(integer(start)));
                            int len = Math.min(count - from, Math.toIntExact(integer(length)));
                            int offset = s.offsetByCodePoints(0, from);
                            return s.substring(offset, s.offsetByCodePoints(offset, len));
                        });
    }

    private static BoundCall coalesce(List<KafkaPartitionExpression> args) {
        Type common = Type.NULL;
        for (KafkaPartitionExpression arg : args) {
            Type next = arg.type();
            if (next == Type.NULL || common == next) {
                continue;
            }
            if (common == Type.NULL || common == Type.JSON) {
                common = next;
            } else if (next != Type.JSON) {
                if ((common == Type.INT && next == Type.BIGINT)
                        || (common == Type.BIGINT && next == Type.INT)) {
                    common = Type.BIGINT;
                } else {
                    throw invalid("Incompatible coalesce types " + common + " and " + next);
                }
            }
        }
        Type result = common;
        return new BoundCall(
                result,
                compiled ->
                        record -> {
                            for (Evaluator evaluator : compiled) {
                                Object value = evaluator.eval(record);
                                if (value != null) {
                                    return asType(value, result);
                                }
                            }
                            return null;
                        });
    }

    private static Object asType(Object value, Type type) {
        switch (type) {
            case BIGINT:
                return integer(value);
            case INT:
            case DATE:
                return Math.toIntExact(integer(value));
            case STRING:
                return (String) value;
            case BYTES:
                return (byte[]) value;
            default:
                return value;
        }
    }

    private static long integer(Object value) {
        if (value instanceof Long
                || value instanceof Integer
                || value instanceof Short
                || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof Number) {
            return new BigDecimal(value.toString()).longValueExact();
        }
        throw new IllegalArgumentException("Expected an integral Kafka partition value.");
    }

    private static List<String> jsonPath(KafkaPartitionExpression arg) {
        String path = stringLiteral(arg);
        String[] fields = path.split("\\.", -1);
        if (fields.length < 2 || !fields[0].equals("$")) {
            throw invalid("Invalid JSON path '" + path + "', expected $.field or $.field.subfield");
        }
        List<String> names = Arrays.asList(fields).subList(1, fields.length);
        for (String name : names) {
            if (!JSON_FIELD.matcher(name).matches()) {
                throw invalid(
                        "Invalid JSON path '" + path + "', expected a field name after each dot");
            }
        }
        return Collections.unmodifiableList(names);
    }

    private static int divisor(KafkaPartitionExpression arg) {
        if (!(arg.literal() instanceof Integer) || (int) arg.literal() == 0) {
            throw invalid("Expected a non-zero INT literal divisor");
        }
        return (int) arg.literal();
    }

    private static String stringLiteral(KafkaPartitionExpression arg) {
        if (!(arg.literal() instanceof String)) {
            throw invalid("Expected a STRING literal");
        }
        return (String) arg.literal();
    }

    private static void requireType(KafkaPartitionExpression arg, Type expected) {
        Type type = arg.type();
        if (type != expected
                && type != Type.NULL
                && type != Type.JSON
                && !(expected == Type.BIGINT && type == Type.INT)) {
            throw invalid("Expected " + expected + " argument, found " + type);
        }
    }

    private static InvalidTableException invalid(String message) {
        return new InvalidTableException(message + " in table.kafka.partition.mapping.");
    }

    @FunctionalInterface
    private interface Binder {
        BoundCall bind(
                List<KafkaPartitionExpression> args,
                KafkaValueConversionType valueType,
                ZoneId zone);
    }
}
