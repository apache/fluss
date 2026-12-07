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
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.BoundCall;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Evaluator;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionFunction.Type;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** Resolves mappings against built-in and service-loaded partition functions at DDL time. */
@Internal
public final class KafkaPartitionFunctionRegistry {
    private final Map<String, KafkaPartitionFunction> functions = new HashMap<>();

    /** Loads providers visible to the current thread's context class loader. */
    public KafkaPartitionFunctionRegistry() {
        BuiltInPartitionFunctions.register(this::register);
        for (KafkaPartitionFunction function : ServiceLoader.load(KafkaPartitionFunction.class)) {
            register(function);
        }
    }

    private void register(KafkaPartitionFunction function) {
        if (functions.putIfAbsent(function.name(), function) != null
                || source(function.name()) != null) {
            throw new InvalidTableException(
                    "Duplicate Kafka partition function '" + function.name() + "'.");
        }
    }

    /** Parses and type-checks explicit mappings. Column names retain their declared case. */
    public Map<String, KafkaPartitionExpression> resolve(
            String mapping,
            List<String> partitionKeys,
            RowType rowType,
            KafkaValueConversionType valueType,
            ZoneId defaultZone) {
        Map<String, KafkaPartitionExpression> expressions =
                new PartitionMappingParser(mapping, this, valueType, defaultZone).parse();
        expressions.forEach(
                (column, expr) -> {
                    int position = rowType.getFieldIndex(column);
                    if (!partitionKeys.contains(column) || position < 0) {
                        throw new InvalidTableException(
                                "Kafka partition mapping references non-partition column '"
                                        + column
                                        + "'.");
                    }
                    if (!expr.supports(rowType.getTypeAt(position))) {
                        throw new InvalidTableException(
                                "Cannot assign Kafka partition expression of type "
                                        + expr.type()
                                        + " to column '"
                                        + column
                                        + "' of type "
                                        + rowType.getTypeAt(position)
                                        + ".");
                    }
                });
        return Collections.unmodifiableMap(expressions);
    }

    KafkaPartitionExpression bind(
            String name,
            List<KafkaPartitionExpression> args,
            boolean hasParentheses,
            KafkaValueConversionType valueType,
            ZoneId defaultZone) {
        BoundCall call;
        if (hasParentheses) {
            KafkaPartitionFunction function = functions.get(name);
            if (function == null) {
                throw new InvalidTableException("Unknown Kafka partition function '" + name + "'.");
            }
            call = function.bind(args, valueType, defaultZone);
        } else {
            call = source(name);
            if (call == null) {
                throw new InvalidTableException("Unknown Kafka partition source '" + name + "'.");
            }
            if ("value.string".equals(name) && valueType != KafkaValueConversionType.STRING) {
                throw new InvalidTableException("value.string requires string value conversion.");
            }
        }
        return new KafkaPartitionExpression(name, args, call, defaultZone);
    }

    @Nullable
    private static BoundCall source(String name) {
        switch (name) {
            case "metadata.timestamp":
                return source(Type.BIGINT, KafkaRecordEvalContext::timestamp);
            case "metadata.partition":
                return source(Type.INT, KafkaRecordEvalContext::partition);
            case "metadata.ingestion_time":
                return source(Type.BIGINT, KafkaRecordEvalContext::ingestionTime);
            case "value.string":
                return source(Type.STRING, KafkaRecordEvalContext::valueString);
            case "key.string":
                return source(Type.STRING, KafkaRecordEvalContext::keyString);
            case "key.bytes":
                return source(Type.BYTES, KafkaRecordEvalContext::keyBytes);
            default:
                return null;
        }
    }

    private static BoundCall source(Type type, Evaluator evaluator) {
        return new BoundCall(type, ignored -> evaluator);
    }
}
