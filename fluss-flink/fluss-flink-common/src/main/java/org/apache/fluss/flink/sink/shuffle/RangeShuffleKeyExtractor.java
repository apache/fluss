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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.row.BinarySegmentUtils;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.BigDecSerializer;
import org.apache.flink.api.common.typeutils.base.BooleanSerializer;
import org.apache.flink.api.common.typeutils.base.ByteSerializer;
import org.apache.flink.api.common.typeutils.base.DoubleSerializer;
import org.apache.flink.api.common.typeutils.base.FloatSerializer;
import org.apache.flink.api.common.typeutils.base.InstantSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LocalDateTimeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.ShortSerializer;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.api.java.typeutils.runtime.RowSerializer;
import org.apache.flink.types.Row;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Extracts typed range keys in ascending lexicographic order, with nulls first. */
@Internal
public final class RangeShuffleKeyExtractor implements ShuffleKeyExtractor<Row>, Comparator<Row> {
    private static final long serialVersionUID = 1L;

    private final int partitionColumnCount;
    private final DataType[] types;
    private final int[] indexes;
    private transient InternalRow.FieldGetter[] getters;

    private RangeShuffleKeyExtractor(
            RowType rowType, List<String> columns, int partitionColumnCount) {
        this.partitionColumnCount = partitionColumnCount;
        this.types = new DataType[columns.size()];
        this.indexes = new int[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            int index = rowType.getFieldIndex(columns.get(i));
            checkArgument(index >= 0, "Unknown range distribution column '%s'.", columns.get(i));
            indexes[i] = index;
            types[i] = rowType.getTypeAt(index);
            // Validate types during planning, before submitting the job.
            fieldSerializer(types[i]);
        }
    }

    /**
     * Resolves partition prefixes and optional explicit columns. Without explicit columns, uses
     * table statistics columns only in {@link StatisticsColumnsConfig.Mode#SPECIFIED} mode, or just
     * partition columns when statistics are disabled. ALL mode requires explicit columns.
     */
    public static RangeShuffleKeyExtractor create(
            RowType rowType,
            List<String> partitionColumns,
            StatisticsColumnsConfig statisticsColumns,
            @Nullable String explicitColumns) {
        return new RangeShuffleKeyExtractor(
                rowType,
                resolveColumns(partitionColumns, statisticsColumns, explicitColumns),
                partitionColumns.size());
    }

    static List<String> resolveColumns(
            List<String> partitionColumns,
            StatisticsColumnsConfig statisticsColumns,
            @Nullable String explicitColumns) {
        Set<String> keys = new LinkedHashSet<>(partitionColumns);
        if (explicitColumns != null) {
            Set<String> specified = new HashSet<>();
            for (String column : explicitColumns.split(",", -1)) {
                String name = column.trim();
                checkArgument(
                        !name.isEmpty(),
                        "sink.range-distribution.columns must contain non-empty column names.");
                checkArgument(
                        specified.add(name), "Duplicate range distribution column '%s'.", name);
                keys.add(name);
            }
        } else {
            checkArgument(
                    statisticsColumns.getMode() != StatisticsColumnsConfig.Mode.ALL,
                    "ADAPTIVE_RANGE requires explicit sink.range-distribution.columns "
                            + "when table.statistics.columns is '*' (ALL mode).");
            if (statisticsColumns.getMode() == StatisticsColumnsConfig.Mode.SPECIFIED) {
                keys.addAll(statisticsColumns.getColumns());
            }
        }
        checkArgument(
                !keys.isEmpty(),
                "ADAPTIVE_RANGE requires partition columns, table.statistics.columns, "
                        + "or explicit sink.range-distribution.columns.");
        return new ArrayList<>(keys);
    }

    @Override
    public Row getKey(InternalRow row) {
        if (getters == null) {
            getters = new InternalRow.FieldGetter[types.length];
            for (int i = 0; i < types.length; i++) {
                getters[i] = InternalRow.createFieldGetter(types[i], indexes[i]);
            }
        }
        Row key = new Row(types.length);
        for (int i = 0; i < types.length; i++) {
            Object value = getters[i].getFieldOrNull(row);
            if (value instanceof BinaryString) {
                // Preserve UTF-8 ordering and detach from reusable row memory.
                BinaryString string = (BinaryString) value;
                value =
                        BinarySegmentUtils.copyToBytes(
                                string.getSegments(), string.getOffset(), string.getSizeInBytes());
            } else if (value instanceof byte[]) {
                value = ((byte[]) value).clone();
            } else if (value instanceof Decimal) {
                value = ((Decimal) value).toBigDecimal();
            } else if (value instanceof TimestampNtz) {
                value = ((TimestampNtz) value).toLocalDateTime();
            } else if (value instanceof TimestampLtz) {
                value = ((TimestampLtz) value).toInstant();
            }
            key.setField(i, value);
        }
        return key;
    }

    @Override
    public TypeSerializer<Row> createSerializer() {
        TypeSerializer<?>[] serializers = new TypeSerializer<?>[types.length];
        for (int i = 0; i < types.length; i++) {
            serializers[i] = fieldSerializer(types[i]);
        }
        return new RowSerializer(serializers);
    }

    @Override
    public Comparator<Row> comparator() {
        return this;
    }

    @Override
    public int compare(Row left, Row right) {
        return compare(left, right, types.length);
    }

    @Override
    public boolean samePartition(Row left, Row right) {
        return compare(left, right, partitionColumnCount) == 0;
    }

    @SuppressWarnings("unchecked")
    private int compare(Row left, Row right, int fieldCount) {
        for (int i = 0; i < fieldCount; i++) {
            Object a = left.getField(i);
            Object b = right.getField(i);
            if (a == null || b == null) {
                if (a != b) {
                    return a == null ? -1 : 1;
                }
            } else {
                int result;
                if (a instanceof byte[]) {
                    result = compareBytes((byte[]) a, (byte[]) b);
                } else {
                    result = ((Comparable<Object>) a).compareTo(b);
                }
                if (result != 0) {
                    return result;
                }
            }
        }
        return 0;
    }

    private static int compareBytes(byte[] left, byte[] right) {
        for (int i = 0; i < Math.min(left.length, right.length); i++) {
            int result = Integer.compare(left[i] & 0xff, right[i] & 0xff);
            if (result != 0) {
                return result;
            }
        }
        return Integer.compare(left.length, right.length);
    }

    private static TypeSerializer<?> fieldSerializer(DataType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
                return BooleanSerializer.INSTANCE;
            case TINYINT:
                return ByteSerializer.INSTANCE;
            case SMALLINT:
                return ShortSerializer.INSTANCE;
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                return IntSerializer.INSTANCE;
            case BIGINT:
                return LongSerializer.INSTANCE;
            case FLOAT:
                return FloatSerializer.INSTANCE;
            case DOUBLE:
                return DoubleSerializer.INSTANCE;
            case CHAR:
            case STRING:
            case BINARY:
            case BYTES:
                return BytePrimitiveArraySerializer.INSTANCE;
            case DECIMAL:
                return BigDecSerializer.INSTANCE;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return LocalDateTimeSerializer.INSTANCE;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return InstantSerializer.INSTANCE;
            default:
                throw new IllegalArgumentException(
                        "Unsupported ADAPTIVE_RANGE column type: "
                                + type.asSummaryString()
                                + ". Use scalar columns with a defined ordering.");
        }
    }
}
