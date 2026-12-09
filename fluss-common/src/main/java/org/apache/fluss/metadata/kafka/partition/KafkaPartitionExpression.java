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
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.BoundCall;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Evaluator;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/** A validated partition expression. Safe to retain and compile once per write plan. */
@Internal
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
    private final BoundCall call;
    private final @Nullable ZoneId defaultZone;

    KafkaPartitionExpression(
            String name, List<KafkaPartitionExpression> args, BoundCall call, ZoneId defaultZone) {
        this.name = name;
        this.literal = null;
        this.args = args;
        this.call = call;
        this.defaultZone = defaultZone;
    }

    KafkaPartitionExpression(@Nullable Object literal, Type type) {
        this.name = null;
        this.literal = literal;
        this.args = Collections.emptyList();
        this.call = new BoundCall(type, ignored -> record -> literal);
        this.defaultZone = null;
    }

    /** Returns the inferred result type, independently of nullability. */
    public Type type() {
        return call.type;
    }

    /** Returns whether the argument was a literal, including the null literal. */
    public boolean isLiteral() {
        return name == null;
    }

    /** Returns the literal value, or null for a non-literal or the null literal. */
    @Nullable
    public Object literal() {
        return literal;
    }

    /** Compiles this tree into a record evaluator. No parsing or reflection occurs per record. */
    public Evaluator compile() {
        return call.compile(
                args.stream().map(KafkaPartitionExpression::compile).collect(Collectors.toList()));
    }

    /** Resolves the assignment from this expression's result to a partition column. */
    public ConversionKind conversion(String column, DataType target) {
        DataTypeRoot root = target.getTypeRoot();
        if (PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(root)) {
            ConversionKind kind = assignment(type(), root);
            if (kind != null) {
                return kind;
            }
        }
        throw new InvalidTableException(
                "Cannot assign Kafka partition expression of type "
                        + type()
                        + " to column '"
                        + column
                        + "' of type "
                        + target
                        + ".");
    }

    private static @Nullable ConversionKind assignment(Type source, DataTypeRoot target) {
        switch (source) {
            case NULL:
                return ConversionKind.IDENTITY;
            case CHAR:
            case STRING:
                // Convert Java strings from evaluators to the target's internal representation.
                return ConversionKind.PARTITION_TEXT;
            case BINARY:
            case BYTES:
                return target == DataTypeRoot.BYTES || target == DataTypeRoot.BINARY
                        ? ConversionKind.IDENTITY
                        : null;
            case INT:
                if (target == DataTypeRoot.INTEGER) {
                    return ConversionKind.IDENTITY;
                }
                if (target == DataTypeRoot.BIGINT) {
                    return ConversionKind.INTEGER_TO_BIGINT;
                }
                if (target == DataTypeRoot.STRING || target == DataTypeRoot.CHAR) {
                    return ConversionKind.PARTITION_TEXT;
                }
                // fall through
            case BIGINT:
                if (target == DataTypeRoot.BIGINT) {
                    return ConversionKind.IDENTITY;
                }
                return target == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                        ? ConversionKind.EPOCH_MILLIS_TO_TIMESTAMP_LTZ
                        : null;
            default:
                return source.name().equals(target.name()) ? ConversionKind.IDENTITY : null;
        }
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof KafkaPartitionExpression)) {
            return false;
        }
        KafkaPartitionExpression that = (KafkaPartitionExpression) other;
        return Objects.equals(name, that.name)
                && Objects.equals(literal, that.literal)
                && args.equals(that.args)
                && type() == that.type()
                && Objects.equals(defaultZone, that.defaultZone);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, literal, args, type(), defaultZone);
    }
}
