/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionSource;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionSource.ConversionKind;
import org.apache.fluss.metadata.kafka.partition.KafkaPartitionSource.SourceKind;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.function.Function;

import static org.apache.fluss.utils.DateTimeUtils.timestampToMicros;
import static org.apache.fluss.utils.DateTimeUtils.timestampToNanos;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A compiled mapping from a Kafka record to one typed physical partition column. */
@ThreadSafe
final class KafkaPartitionExtractor {
    private final String column;
    private final int position;
    private final SourceKind sourceKind;
    private final InternalRow.FieldGetter[] getters;
    private final Function<Object, Object> convert;

    KafkaPartitionExtractor(
            String column, int position, KafkaPartitionSource source, RowType rowType) {
        this.column = column;
        this.position = position;
        this.sourceKind = source.kind();
        int[] indices = source.fieldIndices();
        this.getters = new InternalRow.FieldGetter[indices.length];
        DataType type = rowType;
        for (int i = 0; i < indices.length; i++) {
            type = ((RowType) type).getTypeAt(indices[i]);
            getters[i] = InternalRow.createFieldGetter(type, indices[i]);
        }
        this.convert = converter(source.conversion(), rowType.getTypeAt(position));
    }

    void setField(GenericRow row, Record record, int kafkaPartitionId, long ingestionTime) {
        try {
            Object value =
                    checkNotNull(
                            read(row, record, kafkaPartitionId, ingestionTime),
                            "Partition source returned null.");
            row.setField(position, convert.apply(value));
        } catch (RuntimeException e) {
            throw new KafkaRecordEncodingException(
                    "Invalid Kafka partition column '" + column + "': " + e.getMessage(), e);
        }
    }

    private @Nullable Object read(
            GenericRow row, Record record, int kafkaPartitionId, long ingestionTime) {
        switch (sourceKind) {
            case METADATA_TIMESTAMP:
                return record.hasTimestamp() ? record.timestamp() : null;
            case METADATA_PARTITION:
                return kafkaPartitionId;
            case METADATA_INGESTION_TIME:
                return ingestionTime;
            case ROW_FIELD:
                Object value = row;
                for (InternalRow.FieldGetter getter : getters) {
                    if (value == null) {
                        return null;
                    }
                    value = getter.getFieldOrNull((InternalRow) value);
                }
                return value;
            default:
                throw new IllegalArgumentException(
                        "Unsupported Kafka partition source: " + sourceKind);
        }
    }

    private static Function<Object, Object> converter(ConversionKind kind, DataType target) {
        DataTypeRoot root = target.getTypeRoot();
        Function<Object, Object> assign;
        switch (kind) {
            case IDENTITY:
                assign = Function.identity();
                break;
            case INTEGER_TO_BIGINT:
                assign = value -> ((Integer) value).longValue();
                break;
            case EPOCH_MILLIS_TO_TIMESTAMP_LTZ:
                assign = value -> TimestampLtz.fromEpochMillis(((Number) value).longValue());
                break;
            case PARTITION_TEXT:
                assign = value -> parseText(value.toString(), root);
                break;
            default:
                throw new IllegalArgumentException(
                        "Unsupported Kafka partition conversion: " + kind);
        }

        switch (root) {
            case BINARY:
                int width = DataTypeChecks.getLength(target);
                return assign.andThen(
                        value -> {
                            checkArgument(
                                    ((byte[]) value).length == width,
                                    "Incorrect byte length for %s.",
                                    target);
                            return value;
                        });
            case TIME_WITHOUT_TIME_ZONE:
                int millisPerUnit =
                        (int) Math.pow(10, Math.max(0, 3 - DataTypeChecks.getPrecision(target)));
                return assign.andThen(
                        value -> {
                            int time = (Integer) value;
                            return time - time % millisPerUnit;
                        });
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return assign.andThen(
                        timestampConverter(root, DataTypeChecks.getPrecision(target)));
            default:
                return assign;
        }
    }

    private static Object parseText(String value, DataTypeRoot root) {
        Object parsed = PartitionUtils.parseValueOfType(value, root);
        if (root == DataTypeRoot.FLOAT || root == DataTypeRoot.DOUBLE) {
            checkArgument(
                    Double.isFinite(((Number) parsed).doubleValue())
                            || "Inf".equals(value)
                            || "-Inf".equals(value)
                            || "NaN".equals(value),
                    "Non-finite or overflowing %s.",
                    root);
        }
        return parsed;
    }

    private static Function<Object, Object> timestampConverter(DataTypeRoot root, int precision) {
        int nanosPerUnit = (int) Math.pow(10, 9 - precision);
        return value -> {
            long millis;
            int nanos;
            if (root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE) {
                TimestampNtz timestamp = (TimestampNtz) value;
                millis = timestamp.getMillisecond();
                nanos = timestamp.getNanoOfMillisecond();
            } else {
                TimestampLtz timestamp = (TimestampLtz) value;
                millis = timestamp.getEpochMillisecond();
                nanos = timestamp.getNanoOfMillisecond();
            }
            // Route by the same precision that the physical Arrow column will retain.
            int fraction = (int) Math.floorMod(millis, 1000L) * 1_000_000 + nanos;
            int normalized = fraction - fraction % nanosPerUnit;
            millis = Math.subtractExact(millis, (fraction / 1_000_000) - (normalized / 1_000_000));
            nanos = normalized % 1_000_000;
            if (precision > 6) {
                timestampToNanos(millis, nanos);
            } else if (precision > 3) {
                timestampToMicros(millis, nanos);
            }
            return root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                    ? TimestampNtz.fromMillis(millis, nanos)
                    : TimestampLtz.fromEpochMillis(millis, nanos);
        };
    }
}
