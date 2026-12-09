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
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.Nullable;

import java.util.List;
import java.util.function.Function;

/** A scalar field bound to a Kafka record or an assembled table row at schema resolution time. */
final class KafkaPartitionSource {
    final String name;
    final DataTypeRoot type;
    private final Function<KafkaRecordEvalContext, Object> reader;

    private KafkaPartitionSource(
            String name, DataTypeRoot type, Function<KafkaRecordEvalContext, Object> reader) {
        this.name = name;
        this.type = type;
        this.reader = reader;
    }

    @Nullable
    static KafkaPartitionSource metadataSource(String name) {
        switch (name) {
            case "metadata.timestamp":
                return new KafkaPartitionSource(
                        name, DataTypeRoot.BIGINT, KafkaRecordEvalContext::timestamp);
            case "metadata.partition":
                return new KafkaPartitionSource(
                        name, DataTypeRoot.INTEGER, KafkaRecordEvalContext::partition);
            case "metadata.ingestion_time":
                return new KafkaPartitionSource(
                        name, DataTypeRoot.BIGINT, KafkaRecordEvalContext::ingestionTime);
            default:
                return null;
        }
    }

    static KafkaPartitionSource bind(
            List<String> fields, RowType rowType, List<String> partitionKeys) {
        String name = String.join(".", fields);
        KafkaPartitionSource metadata = metadataSource(name);
        if (metadata != null) {
            return metadata;
        }
        if (partitionKeys.contains(fields.get(0))) {
            throw new InvalidTableException(
                    "Cannot reference partition column '"
                            + fields.get(0)
                            + "' in a partition mapping.");
        }
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[fields.size()];
        DataType type = rowType;
        for (int i = 0; i < fields.size(); i++) {
            if (!(type instanceof RowType)) {
                throw new InvalidTableException(
                        "Expected ROW before '" + fields.get(i) + "' in " + name + ".");
            }
            RowType parent = (RowType) type;
            int index = parent.getFieldIndex(fields.get(i));
            if (index < 0) {
                throw new InvalidTableException(
                        "Unknown field '" + fields.get(i) + "' in " + name + ".");
            }
            type = parent.getTypeAt(index);
            getters[i] = InternalRow.createFieldGetter(type, index);
        }
        if (!PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(type.getTypeRoot())) {
            throw new InvalidTableException(
                    "Unsupported Kafka partition source type " + type + ".");
        }
        return new KafkaPartitionSource(
                name,
                type.getTypeRoot(),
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

    /** Reads this source from the current record, returning null for an absent field. */
    @Nullable
    Object read(KafkaRecordEvalContext record) {
        return reader.apply(record);
    }
}
