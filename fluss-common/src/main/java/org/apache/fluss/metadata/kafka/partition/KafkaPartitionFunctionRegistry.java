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
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** Resolves mappings against built-in and service-loaded partition functions at DDL time. */
@Internal
public final class KafkaPartitionFunctionRegistry {
    private final Map<String, KafkaPartitionFunction> functions = new HashMap<>();

    /** Loads providers visible to the current thread's context class loader. */
    public KafkaPartitionFunctionRegistry() {
        this(ServiceLoader.load(KafkaPartitionFunction.class));
    }

    KafkaPartitionFunctionRegistry(Iterable<KafkaPartitionFunction> providers) {
        BuiltInPartitionFunctions.register(this::register);
        for (KafkaPartitionFunction function : providers) {
            register(function);
        }
    }

    private void register(KafkaPartitionFunction function) {
        if (functions.putIfAbsent(function.name(), function) != null
                || metadataSource(function.name()) != null) {
            throw new InvalidTableException(
                    "Duplicate Kafka partition function '" + function.name() + "'.");
        }
    }

    /** Binds each partition column's expression to its target type and source fields. */
    public Map<String, KafkaPartitionExpression> resolve(
            Map<String, String> mappings,
            List<String> partitionKeys,
            RowType rowType,
            KafkaValueConversionType valueType,
            ZoneId defaultZone) {
        Map<String, KafkaPartitionExpression> result = new LinkedHashMap<>();
        mappings.forEach(
                (column, mapping) -> {
                    int position = rowType.getFieldIndex(column);
                    if (position < 0 || !partitionKeys.contains(column)) {
                        throw new InvalidTableException(
                                "Unknown partition column '" + column + "'.");
                    }
                    KafkaPartitionExpression expression =
                            new PartitionMappingParser(
                                            mapping,
                                            this,
                                            valueType,
                                            defaultZone,
                                            rowType,
                                            partitionKeys)
                                    .parse();
                    if (!expression.supports(rowType.getTypeAt(position))) {
                        throw new InvalidTableException(
                                "Cannot assign Kafka partition expression of type "
                                        + expression.type()
                                        + " to column '"
                                        + column
                                        + "' of type "
                                        + rowType.getTypeAt(position)
                                        + ".");
                    }
                    result.put(column, expression);
                });
        return Collections.unmodifiableMap(result);
    }

    KafkaPartitionExpression bind(
            String name,
            List<KafkaPartitionExpression> args,
            KafkaValueConversionType valueType,
            ZoneId defaultZone) {
        KafkaPartitionFunction function = functions.get(name);
        if (function == null) {
            throw new InvalidTableException("Unknown Kafka partition function '" + name + "'.");
        }
        return new KafkaPartitionExpression(
                name, args, function.bind(args, valueType, defaultZone), defaultZone);
    }

    KafkaPartitionExpression bindSource(
            List<String> path, RowType rowType, List<String> partitionKeys, ZoneId zone) {
        String name = String.join(".", path);
        BoundCall source = metadataSource(name);
        if (source == null) {
            if (partitionKeys.contains(path.get(0))) {
                throw new InvalidTableException(
                        "Cannot reference partition column '"
                                + path.get(0)
                                + "' in a partition expression.");
            }
            InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[path.size()];
            DataType type = rowType;
            for (int i = 0; i < path.size(); i++) {
                if (!(type instanceof RowType)) {
                    throw new InvalidTableException(
                            "Expected ROW before '" + path.get(i) + "' in " + name + ".");
                }
                RowType parent = (RowType) type;
                int index = parent.getFieldIndex(path.get(i));
                if (index < 0) {
                    throw new InvalidTableException(
                            "Unknown field '" + path.get(i) + "' in " + name + ".");
                }
                type = parent.getTypeAt(index);
                getters[i] = InternalRow.createFieldGetter(type, index);
            }
            Type leaf = Type.forColumn(type);
            source =
                    source(
                            leaf,
                            record -> {
                                Object value = record.row();
                                for (InternalRow.FieldGetter getter : getters) {
                                    if (value == null) {
                                        return null;
                                    }
                                    value = getter.getFieldOrNull((InternalRow) value);
                                }
                                return value instanceof BinaryString ? value.toString() : value;
                            });
        }
        return new KafkaPartitionExpression(name, Collections.emptyList(), source, zone);
    }

    @Nullable
    private static BoundCall metadataSource(String name) {
        switch (name) {
            case "metadata.timestamp":
                return source(Type.BIGINT, KafkaRecordEvalContext::timestamp);
            case "metadata.partition":
                return source(Type.INT, KafkaRecordEvalContext::partition);
            case "metadata.ingestion_time":
                return source(Type.BIGINT, KafkaRecordEvalContext::ingestionTime);
            default:
                return null;
        }
    }

    private static BoundCall source(Type type, Evaluator evaluator) {
        return new BoundCall(type, ignored -> evaluator);
    }
}
