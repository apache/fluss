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

import java.time.ZoneId;
import java.util.Collections;
import java.util.List;

/** Binds Kafka metadata and scalar field paths in the assembled table row. */
final class KafkaPartitionSource {
    private KafkaPartitionSource() {}

    static KafkaPartitionExpression bind(
            List<String> fields, RowType rowType, List<String> partitionKeys, ZoneId defaultZone) {
        String name = String.join(".", fields);
        switch (name) {
            case "metadata.timestamp":
                return new KafkaPartitionExpression(
                        name,
                        Collections.emptyList(),
                        DataTypeRoot.BIGINT,
                        defaultZone,
                        KafkaRecordEvalContext::timestamp);
            case "metadata.partition":
                return new KafkaPartitionExpression(
                        name,
                        Collections.emptyList(),
                        DataTypeRoot.INTEGER,
                        defaultZone,
                        KafkaRecordEvalContext::partition);
            case "metadata.ingestion_time":
                return new KafkaPartitionExpression(
                        name,
                        Collections.emptyList(),
                        DataTypeRoot.BIGINT,
                        defaultZone,
                        KafkaRecordEvalContext::ingestionTime);
            default:
                break;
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
        return new KafkaPartitionExpression(
                name,
                Collections.emptyList(),
                type.getTypeRoot(),
                defaultZone,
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
}
