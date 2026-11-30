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

package org.apache.fluss.flink.sink.serializer;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.flink.row.FlinkAsFlussRow;
import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.PaddingRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.types.BinaryType;
import org.apache.fluss.types.CharType;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.types.Tuple2;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryFormat;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

/**
 * Default implementation of RowDataConverter for RowData.
 *
 * <p>Schema Evolution Handling:
 *
 * <p>There are three schema in sink case.
 *
 * <ul>
 *   <li>(1) Consumed Row Schema (RowData): the schema of RowData consumed, currently, Flink doesn't
 *       provide API to fetch it, but we can get the row arity from RowData.getArity().
 *   <li>(2) Plan Row Schema ({@link InitializationContext#getInputRowSchema()}): the compiled input
 *       row schema of the sink, but the schema is fetched from catalog, so it is not the consumed
 *       row schema. This is updated when job is re-compiled.
 *   <li>(3) Table Latest Row Schema ({@link InitializationContext#getRowSchema()}): the latest
 *       schema of the sink table, which is fetched at open() during runtime, so it will be updated
 *       when Flink job restarts.
 * </ul>
 *
 * <p>We always want to use latest schema to write data, so we need to add conversions from consumed
 * Flink RowData.
 *
 * <ul>
 *   <li>The {@link #converter} is used to wrap Flink {@link RowData} into Fluss {@link InternalRow}
 *       without any schema transformation.
 *   <li>The {@link #outputPadding} is used to pad nulls for new columns when new columns are added.
 *       This may happen when table is added new columns after Flink SQL job restored from
 *       CompiledPlan that the Consumed Row Schema is old but the Plan Row Schema is new, so the
 *       Consumed Row Schema has less fields than Plan Row Schema.
 *   <li>The {@link #outputProjection} is used to re-arrange the fields according to latest schema
 *       if Plan Row Schema is not match Table Latest Row Schema. This may happen when table is
 *       added new columns after the Flink job compiled and before job restarts.
 * </ul>
 */
public class RowDataSerializationSchema implements FlussSerializationSchema<RowData> {
    private static final long serialVersionUID = 1L;

    /**
     * Whether the schema operates in append-only mode. If true, only INSERT operations are
     * supported.
     */
    private final boolean isAppendOnly;

    /** Whether to ignore DELETE and UPDATE_BEFORE operations. */
    private final boolean ignoreDelete;

    private final boolean retractEnabled;

    /**
     * The converter used to transform Flink {@link RowData} to Fluss {@link InternalRow}.
     * Initialized in {@link #open(InitializationContext)}.
     */
    private transient FlinkAsFlussRow converter;

    /**
     * The padding row for output, used when the input row has fewer fields than the target schema.
     * This may happen when table is added new columns between Flink job restarts.
     */
    private transient PaddingRow outputPadding;

    /**
     * The projected row for output, used when schema evolution occurs, because we want to write
     * rows using new schema (e.g., fill null for new columns). This may happen when table is *
     * added new columns after the Flink job compiled and before job restarts.
     */
    @Nullable private transient ProjectedRow outputProjection;

    @Nullable private transient int[] inputIndexes;
    private transient int lastInputArity = -1;
    @Nullable private transient int[] presentInputColumns;

    /**
     * Estimator for calculating the size of RowData instances. Maybe null if there is no need to
     * calculate size.
     */
    @Nullable private transient RowDataSizeEstimator sizeEstimator;

    /**
     * Constructs a new {@code RowDataSerializationSchema} from a {@link SinkOperationMode}.
     *
     * @param mode the sink operation mode encapsulating all boolean flags
     */
    @Internal
    public RowDataSerializationSchema(SinkOperationMode mode) {
        this.isAppendOnly = mode.isAppendOnly();
        this.ignoreDelete = mode.isIgnoreDelete();
        this.retractEnabled = mode.retractEnabled();
    }

    /** Creates a serializer with the existing append/upsert and ignore-delete behavior. */
    public RowDataSerializationSchema(boolean isAppendOnly, boolean ignoreDelete) {
        this(
                isAppendOnly
                        ? SinkOperationMode.appendOnly(ignoreDelete)
                        : SinkOperationMode.upsert(ignoreDelete));
    }

    /**
     * Initializes the schema and its internal converter.
     *
     * @param context the initialization context
     * @throws Exception if initialization fails
     */
    @Override
    public void open(InitializationContext context) throws Exception {
        this.converter = new FlinkAsFlussRow();
        this.lastInputArity = -1;
        List<String> targetFieldNames = context.getRowSchema().getFieldNames();
        List<String> inputFieldNames = context.getInputRowSchema().getFieldNames();
        this.outputPadding = new PaddingRow(inputFieldNames.size());
        if (targetFieldNames.size() != inputFieldNames.size()) {
            inputIndexes = new int[targetFieldNames.size()];
            for (int i = 0; i < inputIndexes.length; i++) {
                inputIndexes[i] = inputFieldNames.indexOf(targetFieldNames.get(i));
            }
            outputProjection = ProjectedRow.from(inputIndexes);
        } else {
            inputIndexes = null;
            outputProjection = null;
        }
        if (context.isStatisticEnabled()) {
            this.sizeEstimator = new RowDataSizeEstimator(context.getRowSchema());
        }
    }

    /**
     * Serializes a Flink {@link RowData} into a Fluss {@link RowWithOp} containing an {@link
     * InternalRow} and the corresponding {@link OperationType}.
     *
     * @param value the Flink row to serialize
     * @return the serialized row, with {@link OperationType#IGNORE} for filtered records
     * @throws Exception if serialization fails
     */
    @Override
    public RowWithOp serialize(RowData value) throws Exception {
        if (converter == null) {
            throw new IllegalStateException(
                    "Converter not initialized. The open() method must be called before serializing records.");
        }
        InternalRow row = converter.replace(value);
        OperationType opType = toOperationType(value.getRowKind());
        Long estimatedSizeInBytes = null;
        if (sizeEstimator != null) {
            estimatedSizeInBytes = sizeEstimator.estimateSize(value);
        }
        // handling schema evolution for changes before job compilation
        int inputArity = value.getArity();
        if (inputArity < outputPadding.getFieldCount()) {
            row = outputPadding.replaceRow(row);
        }
        // handling schema evolution for changes after job compilation
        if (outputProjection != null) {
            row = outputProjection.replaceRow(row);
        }
        return toRowWithOp(row, opType, estimatedSizeInBytes, inputArity);
    }

    /** Creates an internal SQL serializer that preserves input field presence for retracts. */
    @Internal
    public static RowDataSerializationSchema forSqlUpsert(SinkOperationMode mode) {
        return mode.retractEnabled()
                ? new SqlUpsertSerializationSchema(mode)
                : new RowDataSerializationSchema(mode);
    }

    RowWithOp toRowWithOp(
            InternalRow row, OperationType opType, @Nullable Long estimatedSize, int inputArity) {
        return new RowWithOp(row, opType, estimatedSize);
    }

    /** Returns the columns present in an unbound SQL input after schema alignment. */
    @Nullable
    final int[] presentRetractColumns(int arity) {
        if (lastInputArity != arity) {
            lastInputArity = arity;
            if (inputIndexes == null) {
                presentInputColumns =
                        arity >= outputPadding.getFieldCount()
                                ? null
                                : IntStream.range(0, arity).toArray();
                return presentInputColumns;
            }
            List<Integer> present = new ArrayList<>();
            for (int i = 0; i < inputIndexes.length; i++) {
                if (inputIndexes[i] >= 0 && inputIndexes[i] < arity) {
                    present.add(i);
                }
            }
            presentInputColumns =
                    present.size() == inputIndexes.length
                            ? null
                            : present.stream().mapToInt(Integer::intValue).toArray();
        }
        return presentInputColumns;
    }

    private static final class SqlUpsertSerializationSchema extends RowDataSerializationSchema {
        private static final long serialVersionUID = 1L;

        private SqlUpsertSerializationSchema(SinkOperationMode mode) {
            super(mode);
        }

        @Override
        RowWithOp toRowWithOp(
                InternalRow row,
                OperationType opType,
                @Nullable Long estimatedSize,
                int inputArity) {
            if (opType == OperationType.RETRACT) {
                int[] presentInputColumns = presentRetractColumns(inputArity);
                if (presentInputColumns != null) {
                    return new SqlRetractRow(row, estimatedSize, presentInputColumns);
                }
            }
            return super.toRowWithOp(row, opType, estimatedSize, inputArity);
        }
    }

    /** A SQL retract whose input omits fields from the current table schema. */
    @Internal
    public static final class SqlRetractRow extends RowWithOp {
        private final int[] presentInputColumns;

        private SqlRetractRow(
                InternalRow row, @Nullable Long estimatedSize, int[] presentInputColumns) {
            super(row, OperationType.RETRACT, estimatedSize);
            this.presentInputColumns = presentInputColumns;
        }

        /** Returns the table column positions represented by the SQL input. */
        public int[] getPresentInputColumns() {
            return presentInputColumns;
        }
    }

    /**
     * Maps a Flink {@link RowKind} to a Fluss {@link OperationType}, considering the schema's
     * configuration.
     *
     * @param rowKind the Flink row kind
     * @return the corresponding operation type
     * @throws UnsupportedOperationException if the row kind is not supported in the current mode
     */
    private OperationType toOperationType(RowKind rowKind) {
        if (ignoreDelete) {
            if (rowKind == RowKind.DELETE || rowKind == RowKind.UPDATE_BEFORE) {
                return OperationType.IGNORE;
            }
        }

        if (isAppendOnly) {
            return OperationType.APPEND;
        } else {
            switch (rowKind) {
                case INSERT:
                case UPDATE_AFTER:
                    return OperationType.UPSERT;
                case UPDATE_BEFORE:
                case DELETE:
                    return retractEnabled ? OperationType.RETRACT : OperationType.DELETE;
                default:
                    throw new UnsupportedOperationException("Unsupported row kind: " + rowKind);
            }
        }
    }

    /** Estimator for the size of RowData instances based on their schema and row. */
    private static class RowDataSizeEstimator {
        private final RowType rowType;
        private final long fixedSizeInBytes;
        private final int[] variableSizeFields;

        RowDataSizeEstimator(RowType rowType) {
            this.rowType = rowType;
            Tuple2<Long, int[]> result = calculateFixedSizeAndVariableColumnIndex(rowType);
            this.fixedSizeInBytes = result.f0;
            this.variableSizeFields = result.f1;
        }

        long estimateSize(RowData value) {
            if (value instanceof BinaryFormat) {
                return ((BinaryFormat) value).getSizeInBytes();
            }

            long size = fixedSizeInBytes;
            for (int i : variableSizeFields) {
                DataField field = rowType.getFields().get(i);
                DataTypeRoot typeRoot = field.getType().getTypeRoot();
                // handle schema evolution where field may not exist, and null values
                if (value.getArity() <= i || value.isNullAt(i)) {
                    continue;
                }
                switch (typeRoot) {
                    case STRING:
                        StringData stringData = value.getString(i);
                        if (stringData instanceof BinaryStringData) {
                            size += ((BinaryStringData) stringData).getSizeInBytes();
                        } else {
                            size += stringData.toBytes().length;
                        }
                        break;
                    case BYTES:
                        size += value.getBinary(i).length;
                        break;
                }
            }
            return size;
        }

        private static Tuple2<Long, int[]> calculateFixedSizeAndVariableColumnIndex(
                RowType rowType) {
            long fixedSizeInBytes = 0;
            List<Integer> variableSizeFields = new ArrayList<>();
            for (int i = 0; i < rowType.getFieldCount(); i++) {
                DataField field = rowType.getFields().get(i);
                DataTypeRoot typeRoot = field.getType().getTypeRoot();
                switch (typeRoot) {
                    case CHAR:
                        fixedSizeInBytes += ((CharType) (field.getType())).getLength();
                        break;
                    case BINARY:
                        fixedSizeInBytes += ((BinaryType) (field.getType())).getLength();
                        break;
                    case DECIMAL:
                        fixedSizeInBytes += ((DecimalType) (field.getType())).getPrecision();
                        break;
                    case BOOLEAN:
                    case TINYINT:
                        fixedSizeInBytes += 1;
                        break;
                    case SMALLINT:
                        fixedSizeInBytes += 2;
                        break;
                    case INTEGER:
                    case FLOAT:
                    case DATE:
                    case TIME_WITHOUT_TIME_ZONE:
                        fixedSizeInBytes += 4;
                        break;
                    case BIGINT:
                    case DOUBLE:
                    case TIMESTAMP_WITHOUT_TIME_ZONE:
                    case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                        fixedSizeInBytes += 8;
                        break;
                    case STRING:
                    case BYTES:
                        variableSizeFields.add(i);
                        break;
                }
            }

            int[] variableColumnIndexes = new int[variableSizeFields.size()];
            for (int i = 0; i < variableSizeFields.size(); i++) {
                variableColumnIndexes[i] = variableSizeFields.get(i);
            }

            return Tuple2.of(fixedSizeInBytes, variableColumnIndexes);
        }
    }
}
