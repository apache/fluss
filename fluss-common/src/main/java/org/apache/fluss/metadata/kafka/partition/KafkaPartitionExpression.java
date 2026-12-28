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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.ZoneId;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** A validated Kafka partition expression that can be shared across records and write plans. */
@Internal
@ThreadSafe
public final class KafkaPartitionExpression {
    /** Assignment to apply before enforcing the target's width or temporal precision. */
    public enum ConversionKind {
        /** Use the source's internal value directly. */
        IDENTITY,
        /** Parse the source's text using the target's partition format. */
        PARTITION_TEXT,
        /** Widen a signed 32-bit integer to a signed 64-bit integer. */
        INTEGER_TO_BIGINT,
        /** Interpret an integer value as an instant in epoch milliseconds. */
        EPOCH_MILLIS_TO_TIMESTAMP_LTZ
    }

    private final @Nullable String name;
    private final @Nullable Object literal;
    private final List<KafkaPartitionExpression> args;
    private final DataTypeRoot type;
    private final @Nullable ZoneId defaultZone;
    private final Function<KafkaRecordEvalContext, Object> evaluator;

    KafkaPartitionExpression(
            String name,
            List<KafkaPartitionExpression> args,
            DataTypeRoot type,
            ZoneId defaultZone,
            Function<KafkaRecordEvalContext, Object> evaluator) {
        this.name = name;
        this.literal = null;
        this.args = args;
        this.type = type;
        this.defaultZone = defaultZone;
        this.evaluator = evaluator;
    }

    KafkaPartitionExpression(Object literal, DataTypeRoot type) {
        this.name = null;
        this.literal = literal;
        this.args = Collections.emptyList();
        this.type = type;
        this.defaultZone = null;
        this.evaluator = record -> literal;
    }

    /** Binds a mapping to its sources and validates the assignment to the partition column. */
    public static KafkaPartitionExpression resolve(
            String expression,
            String column,
            DataType targetType,
            RowType rowType,
            List<String> partitionKeys,
            ZoneId defaultZone) {
        if (expression == null) {
            throw new InvalidTableException(
                    "Expected a Kafka partition expression for column '" + column + "'.");
        }
        KafkaPartitionExpression result =
                new PartitionMappingParser(expression, rowType, partitionKeys, defaultZone).parse();
        result.conversion(column, targetType);
        return result;
    }

    /** Resolves the explicit partition mappings in declaration order. */
    public static Map<String, KafkaPartitionExpression> resolveAll(
            Map<String, String> mappings,
            List<String> partitionKeys,
            RowType rowType,
            ZoneId defaultZone) {
        Map<String, KafkaPartitionExpression> result = new LinkedHashMap<>();
        for (Map.Entry<String, String> mapping : mappings.entrySet()) {
            String column = mapping.getKey();
            int position = rowType.getFieldIndex(column);
            if (position < 0 || !partitionKeys.contains(column)) {
                throw new InvalidTableException("Unknown partition column '" + column + "'.");
            }
            result.put(
                    column,
                    resolve(
                            mapping.getValue(),
                            column,
                            rowType.getTypeAt(position),
                            rowType,
                            partitionKeys,
                            defaultZone));
        }
        return Collections.unmodifiableMap(result);
    }

    /** Returns the inferred result type, independently of nullability. */
    public DataTypeRoot type() {
        return type;
    }

    /** Evaluates the expression before target conversion, returning null for missing inputs. */
    @Nullable
    public Object eval(KafkaRecordEvalContext record) {
        return evaluator.apply(record);
    }

    /** Resolves the assignment from this expression's result to a partition column. */
    public ConversionKind conversion(String column, DataType target) {
        DataTypeRoot root = target.getTypeRoot();
        if (PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(root)) {
            ConversionKind kind = assignment(type, root);
            if (kind != null) {
                return kind;
            }
        }
        throw new InvalidTableException(
                "Cannot assign Kafka partition expression of type "
                        + type
                        + " to column '"
                        + column
                        + "' of type "
                        + target
                        + ".");
    }

    /** Compares the bound expression structure independently of evaluator identity. */
    @Override
    public boolean equals(Object other) {
        if (!(other instanceof KafkaPartitionExpression)) {
            return false;
        }
        KafkaPartitionExpression that = (KafkaPartitionExpression) other;
        return Objects.equals(name, that.name)
                && Objects.equals(literal, that.literal)
                && args.equals(that.args)
                && type == that.type
                && Objects.equals(defaultZone, that.defaultZone);
    }

    /** Returns the hash of the bound expression structure. */
    @Override
    public int hashCode() {
        return Objects.hash(name, literal, args, type, defaultZone);
    }

    @Nullable
    Object literal() {
        return literal;
    }

    private static @Nullable ConversionKind assignment(DataTypeRoot source, DataTypeRoot target) {
        switch (source) {
            case CHAR:
            case STRING:
                // Convert Java strings from evaluators to the target's internal representation.
                return ConversionKind.PARTITION_TEXT;
            case BINARY:
            case BYTES:
                return target == DataTypeRoot.BYTES || target == DataTypeRoot.BINARY
                        ? ConversionKind.IDENTITY
                        : null;
            case INTEGER:
                if (target == DataTypeRoot.BIGINT) {
                    return ConversionKind.INTEGER_TO_BIGINT;
                }
                if (target == DataTypeRoot.STRING || target == DataTypeRoot.CHAR) {
                    return ConversionKind.PARTITION_TEXT;
                }
                // fall through
            case BIGINT:
                if (target == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                    return ConversionKind.EPOCH_MILLIS_TO_TIMESTAMP_LTZ;
                }
                break;
            default:
                break;
        }
        return source == target ? ConversionKind.IDENTITY : null;
    }
}
