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

package org.apache.fluss.types;

import java.util.Arrays;
import java.util.List;

/**
 * Utilities for checking {@link DataType} and avoiding a lot of type casting and repetitive work.
 */
public final class DataTypeChecks {
    private static final List<DataTypeRoot> INTEGER_TYPES =
            Arrays.asList(
                    DataTypeRoot.TINYINT,
                    DataTypeRoot.SMALLINT,
                    DataTypeRoot.INTEGER,
                    DataTypeRoot.BIGINT);

    private static final LengthExtractor LENGTH_EXTRACTOR = new LengthExtractor();

    private static final PrecisionExtractor PRECISION_EXTRACTOR = new PrecisionExtractor();

    private static final ScaleExtractor SCALE_EXTRACTOR = new ScaleExtractor();

    private static final FieldCountExtractor FIELD_COUNT_EXTRACTOR = new FieldCountExtractor();

    private static final FieldTypesExtractor FIELD_TYPES_EXTRACTOR = new FieldTypesExtractor();

    public static int getLength(DataType dataType) {
        return dataType.accept(LENGTH_EXTRACTOR);
    }

    /** Returns the precision of all types that define a precision implicitly or explicitly. */
    public static int getPrecision(DataType dataType) {
        return dataType.accept(PRECISION_EXTRACTOR);
    }

    /** Returns the scale of all types that define a scale implicitly or explicitly. */
    public static int getScale(DataType dataType) {
        return dataType.accept(SCALE_EXTRACTOR);
    }

    /** Returns the field count of row and structured types. Other types return 1. */
    public static int getFieldCount(DataType dataType) {
        return dataType.accept(FIELD_COUNT_EXTRACTOR);
    }

    /** Returns the field types of row and structured types. */
    public static List<DataType> getFieldTypes(DataType dataType) {
        return dataType.accept(FIELD_TYPES_EXTRACTOR);
    }

    /** Checks whether two data types are equal including field ids for row types. */
    public static boolean equalsWithFieldId(DataType original, DataType that) {
        return that.accept(new DataTypeEqualsWithFieldId(original));
    }

    /** Returns whether schema evolution can widen a value without changing its nullability. */
    public static boolean canWiden(DataType from, DataType to) {
        if (from.isNullable() != to.isNullable()) {
            return false;
        }
        int rank = INTEGER_TYPES.indexOf(from.getTypeRoot());
        if (rank >= 0) {
            return INTEGER_TYPES.indexOf(to.getTypeRoot()) > rank;
        }
        if (from instanceof DecimalType && to instanceof DecimalType) {
            DecimalType source = (DecimalType) from;
            DecimalType target = (DecimalType) to;
            return source.getScale() == target.getScale()
                    && source.getPrecision() < target.getPrecision();
        }
        return from.getTypeRoot() == DataTypeRoot.FLOAT && to.getTypeRoot() == DataTypeRoot.DOUBLE;
    }

    /**
     * Checks whether two data types are equal, ignoring row field descriptions and ids.
     *
     * <p>Row fields are compared by name and type in the same order. The comparison applies
     * recursively to rows, arrays, and maps, preserving nullability and type parameters such as
     * precision, scale, and length.
     */
    public static boolean equalsIgnoreFieldDescriptionsAndIds(DataType original, DataType that) {
        if (original.isNullable() != that.isNullable()) {
            return false;
        }
        return that.accept(new DataTypeEqualsIgnoreFieldDescriptionsAndIds(original));
    }

    /**
     * Check if the given data type is supported for statistics collection. Uses a whitelist
     * approach to ensure only types with meaningful statistical properties are included.
     *
     * @param dataType the data type to check
     * @return true if the data type is supported for statistics, false otherwise
     */
    public static boolean isSupportedStatisticsType(DataType dataType) {
        return dataType.isAnyOf(
                DataTypeRoot.BOOLEAN,
                DataTypeRoot.TINYINT,
                DataTypeRoot.SMALLINT,
                DataTypeRoot.INTEGER,
                DataTypeRoot.BIGINT,
                DataTypeRoot.FLOAT,
                DataTypeRoot.DOUBLE,
                DataTypeRoot.STRING,
                DataTypeRoot.CHAR,
                DataTypeRoot.DECIMAL,
                DataTypeRoot.DATE,
                DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
                DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
                DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    }

    private DataTypeChecks() {
        // no instantiation
    }

    // --------------------------------------------------------------------------------------------
    /** Extracts an attribute of data types that define that attribute. */
    private static class Extractor<T> extends DataTypeDefaultVisitor<T> {
        @Override
        protected T defaultMethod(DataType dataType) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid use of extractor %s. Called on data type: %s",
                            this.getClass().getSimpleName(), dataType));
        }
    }

    private static class LengthExtractor extends Extractor<Integer> {
        @Override
        public Integer visit(CharType charType) {
            return charType.getLength();
        }

        @Override
        public Integer visit(BinaryType binaryType) {
            return binaryType.getLength();
        }
    }

    private static class PrecisionExtractor extends Extractor<Integer> {
        @Override
        public Integer visit(DecimalType decimalType) {
            return decimalType.getPrecision();
        }

        @Override
        public Integer visit(TimeType timeType) {
            return timeType.getPrecision();
        }

        @Override
        public Integer visit(TimestampType timestampType) {
            return timestampType.getPrecision();
        }

        @Override
        public Integer visit(LocalZonedTimestampType localZonedTimestampType) {
            return localZonedTimestampType.getPrecision();
        }
    }

    private static class ScaleExtractor extends Extractor<Integer> {

        @Override
        public Integer visit(DecimalType decimalType) {
            return decimalType.getScale();
        }

        @Override
        public Integer visit(TinyIntType tinyIntType) {
            return 0;
        }

        @Override
        public Integer visit(SmallIntType smallIntType) {
            return 0;
        }

        @Override
        public Integer visit(IntType intType) {
            return 0;
        }

        @Override
        public Integer visit(BigIntType bigIntType) {
            return 0;
        }
    }

    private static class FieldCountExtractor extends Extractor<Integer> {

        @Override
        public Integer visit(RowType rowType) {
            return rowType.getFieldCount();
        }

        @Override
        protected Integer defaultMethod(DataType dataType) {
            return 1;
        }
    }

    private static class FieldTypesExtractor extends Extractor<List<DataType>> {

        @Override
        public List<DataType> visit(RowType rowType) {
            return rowType.getFieldTypes();
        }
    }

    private static class DataTypeEqualsWithFieldId extends DataTypeDefaultVisitor<Boolean> {
        private final DataType original;

        private DataTypeEqualsWithFieldId(DataType original) {
            this.original = original;
        }

        @Override
        public Boolean visit(RowType that) {
            if (!original.equals(that)) {
                return false;
            }

            // compare field ids.
            List<DataField> originalFields = ((RowType) original).getFields();
            List<DataField> thatFields = that.getFields();
            for (int i = 0; i < that.getFieldCount(); i++) {
                DataField originalField = originalFields.get(i);
                DataField thatField = thatFields.get(i);
                if (originalField.getFieldId() != thatField.getFieldId()
                        || !equalsWithFieldId(originalField.getType(), thatField.getType())) {
                    return false;
                }
            }

            return true;
        }

        @Override
        protected Boolean defaultMethod(DataType that) {
            return original.equals(that);
        }
    }

    private static class DataTypeEqualsIgnoreFieldDescriptionsAndIds
            extends DataTypeDefaultVisitor<Boolean> {
        private final DataType original;

        private DataTypeEqualsIgnoreFieldDescriptionsAndIds(DataType original) {
            this.original = original;
        }

        @Override
        public Boolean visit(RowType that) {
            if (!(original instanceof RowType)) {
                return false;
            }
            List<DataField> originalFields = ((RowType) original).getFields();
            List<DataField> thatFields = that.getFields();
            if (originalFields.size() != thatFields.size()) {
                return false;
            }
            for (int i = 0; i < originalFields.size(); i++) {
                DataField originalField = originalFields.get(i);
                DataField thatField = thatFields.get(i);
                if (!originalField.getName().equals(thatField.getName())
                        || !equalsIgnoreFieldDescriptionsAndIds(
                                originalField.getType(), thatField.getType())) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public Boolean visit(ArrayType that) {
            if (!(original instanceof ArrayType)) {
                return false;
            }
            return equalsIgnoreFieldDescriptionsAndIds(
                    ((ArrayType) original).getElementType(), that.getElementType());
        }

        @Override
        public Boolean visit(MapType that) {
            if (!(original instanceof MapType)) {
                return false;
            }
            MapType originalMap = (MapType) original;
            return equalsIgnoreFieldDescriptionsAndIds(originalMap.getKeyType(), that.getKeyType())
                    && equalsIgnoreFieldDescriptionsAndIds(
                            originalMap.getValueType(), that.getValueType());
        }

        @Override
        protected Boolean defaultMethod(DataType that) {
            return original.equals(that);
        }
    }
}
