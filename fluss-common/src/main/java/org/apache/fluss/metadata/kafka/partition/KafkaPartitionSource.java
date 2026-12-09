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
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.regex.Pattern;

/** A scalar field bound to a Kafka record or an assembled table row at schema resolution time. */
@Internal
public final class KafkaPartitionSource {
    private static final String IDENTIFIER = "[\\p{L}_][\\p{L}\\p{Nd}_]*";
    private static final Pattern FIELD_PATH =
            Pattern.compile(IDENTIFIER + "(?:\\s*\\.\\s*" + IDENTIFIER + ")*");

    private final String name;
    private final DataTypeRoot type;
    private final Function<KafkaRecordEvalContext, Object> reader;

    private KafkaPartitionSource(
            String name, DataTypeRoot type, Function<KafkaRecordEvalContext, Object> reader) {
        this.name = name;
        this.type = type;
        this.reader = reader;
    }

    /** Resolves a field reference and checks that it can populate the target partition column. */
    public static KafkaPartitionSource resolve(
            String reference, RowType rowType, List<String> partitionKeys, String column) {
        String path = reference.trim();
        if (!FIELD_PATH.matcher(path).matches()) {
            throw new InvalidTableException(
                    "Expected a Kafka partition field reference, found '" + reference + "'.");
        }
        String[] fields = path.split("\\s*\\.\\s*");
        KafkaPartitionSource source = bind(fields, rowType, partitionKeys);
        DataType target = rowType.getTypeAt(rowType.getFieldIndex(column));
        if (!supports(source.type, target)) {
            throw new InvalidTableException(
                    "Cannot assign Kafka partition source '"
                            + source.name
                            + "' of type "
                            + source.type
                            + " to column '"
                            + column
                            + "' of type "
                            + target
                            + ".");
        }
        return source;
    }

    private static KafkaPartitionSource bind(
            String[] fields, RowType rowType, List<String> partitionKeys) {
        String name = String.join(".", fields);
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
                break;
        }
        if (partitionKeys.contains(fields[0])) {
            throw new InvalidTableException(
                    "Cannot reference partition column '"
                            + fields[0]
                            + "' in a partition mapping.");
        }
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[fields.length];
        DataType type = rowType;
        for (int i = 0; i < fields.length; i++) {
            if (!(type instanceof RowType)) {
                throw new InvalidTableException(
                        "Expected ROW before '" + fields[i] + "' in " + name + ".");
            }
            RowType parent = (RowType) type;
            int index = parent.getFieldIndex(fields[i]);
            if (index < 0) {
                throw new InvalidTableException(
                        "Unknown field '" + fields[i] + "' in " + name + ".");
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

    private static boolean supports(DataTypeRoot source, DataType target) {
        DataTypeRoot root = target.getTypeRoot();
        switch (source) {
            case CHAR:
            case STRING:
                return PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(root);
            case BINARY:
            case BYTES:
                return root == DataTypeRoot.BYTES || root == DataTypeRoot.BINARY;
            case INTEGER:
                return root == DataTypeRoot.INTEGER
                        || root == DataTypeRoot.BIGINT
                        || root == DataTypeRoot.STRING
                        || root == DataTypeRoot.CHAR
                        || root == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
            case BIGINT:
                return root == DataTypeRoot.BIGINT
                        || root == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE;
            default:
                return root == source;
        }
    }

    /** Reads this source from the current record, returning null for an absent field. */
    @Nullable
    public Object read(KafkaRecordEvalContext record) {
        return reader.apply(record);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof KafkaPartitionSource)) {
            return false;
        }
        KafkaPartitionSource that = (KafkaPartitionSource) other;
        return name.equals(that.name) && type == that.type;
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type);
    }
}
