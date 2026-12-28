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

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/** A scalar field bound to a Kafka record or an assembled table row at schema resolution time. */
@Internal
public final class KafkaPartitionSource {
    private static final String IDENTIFIER = "[\\p{L}_][\\p{L}\\p{Nd}_]*";
    private static final Pattern FIELD_PATH =
            Pattern.compile(IDENTIFIER + "(?:\\s*\\.\\s*" + IDENTIFIER + ")*");

    /** Location of the scalar value in the Kafka record or the assembled table row. */
    public enum SourceKind {
        /** Record timestamp in epoch milliseconds, when present. */
        METADATA_TIMESTAMP,
        /** Logical Kafka partition addressed by the producer. */
        METADATA_PARTITION,
        /** Ingress broker time in epoch milliseconds for this batch. */
        METADATA_INGESTION_TIME,
        /** Field selected by index from the assembled row. */
        ROW_FIELD
    }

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

    private final String fieldPath;
    private final SourceKind kind;
    private final int[] fieldIndices;
    private final DataTypeRoot sourceType;
    private final ConversionKind conversion;

    private KafkaPartitionSource(
            String fieldPath,
            SourceKind kind,
            int[] fieldIndices,
            DataTypeRoot sourceType,
            ConversionKind conversion) {
        this.fieldPath = fieldPath;
        this.kind = kind;
        this.fieldIndices = fieldIndices;
        this.sourceType = sourceType;
        this.conversion = conversion;
    }

    /** Resolves a field reference and checks that it can populate the target partition column. */
    public static KafkaPartitionSource resolve(
            @Nullable String reference,
            RowType rowType,
            List<String> partitionKeys,
            String column) {
        if (reference == null || !FIELD_PATH.matcher(reference.trim()).matches()) {
            throw new InvalidTableException(
                    "Expected a Kafka partition field reference, found '" + reference + "'.");
        }
        String[] fields = reference.trim().split("\\s*\\.\\s*");
        String path = String.join(".", fields);
        SourceKind kind;
        DataTypeRoot source;
        int[] indices = new int[0];
        switch (path) {
            case "metadata.timestamp":
                kind = SourceKind.METADATA_TIMESTAMP;
                source = DataTypeRoot.BIGINT;
                break;
            case "metadata.partition":
                kind = SourceKind.METADATA_PARTITION;
                source = DataTypeRoot.INTEGER;
                break;
            case "metadata.ingestion_time":
                kind = SourceKind.METADATA_INGESTION_TIME;
                source = DataTypeRoot.BIGINT;
                break;
            default:
                kind = SourceKind.ROW_FIELD;
                indices = new int[fields.length];
                source = resolveRowField(path, fields, rowType, partitionKeys, indices);
        }
        DataType target = rowType.getTypeAt(rowType.getFieldIndex(column));
        ConversionKind conversion = assignment(source, target.getTypeRoot());
        if (conversion == null) {
            throw new InvalidTableException(
                    "Cannot assign Kafka partition source '"
                            + path
                            + "' of type "
                            + source
                            + " to column '"
                            + column
                            + "' of type "
                            + target
                            + ".");
        }
        return new KafkaPartitionSource(path, kind, indices, source, conversion);
    }

    private static DataTypeRoot resolveRowField(
            String name,
            String[] fields,
            RowType rowType,
            List<String> partitionKeys,
            int[] indices) {
        if (partitionKeys.contains(fields[0])) {
            throw new InvalidTableException(
                    "Cannot reference partition column '"
                            + fields[0]
                            + "' in a partition mapping.");
        }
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
            indices[i] = index;
        }
        if (!PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(type.getTypeRoot())) {
            throw new InvalidTableException(
                    "Unsupported Kafka partition source type " + type + ".");
        }
        return type.getTypeRoot();
    }

    private static @Nullable ConversionKind assignment(DataTypeRoot source, DataTypeRoot target) {
        if (source == target) {
            return ConversionKind.IDENTITY;
        }
        switch (source) {
            case CHAR:
            case STRING:
                return PartitionUtils.PARTITION_KEY_SUPPORTED_TYPES.contains(target)
                        ? ConversionKind.PARTITION_TEXT
                        : null;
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
                // Both integer widths can supply epoch milliseconds. BIGINT never narrows.
                // fall through
            case BIGINT:
                return target == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                        ? ConversionKind.EPOCH_MILLIS_TO_TIMESTAMP_LTZ
                        : null;
            default:
                return null;
        }
    }

    /** Returns the location to read from the record. */
    public SourceKind kind() {
        return kind;
    }

    /** Returns the resolved dotted field or metadata reference. */
    public String fieldPath() {
        return fieldPath;
    }

    /** Returns the scalar source type before assignment to the partition column. */
    public DataTypeRoot sourceType() {
        return sourceType;
    }

    /** Returns the physical field positions from the table row to the source scalar. */
    public int[] fieldIndices() {
        return fieldIndices.clone();
    }

    /** Returns the validated assignment to the partition column. */
    public ConversionKind conversion() {
        return conversion;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof KafkaPartitionSource)) {
            return false;
        }
        KafkaPartitionSource that = (KafkaPartitionSource) other;
        return fieldPath.equals(that.fieldPath)
                && kind == that.kind
                && sourceType == that.sourceType
                && Arrays.equals(fieldIndices, that.fieldIndices)
                && conversion == that.conversion;
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldPath, kind, Arrays.hashCode(fieldIndices), sourceType, conversion);
    }
}
