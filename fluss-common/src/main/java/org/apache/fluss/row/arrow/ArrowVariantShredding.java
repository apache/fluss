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

package org.apache.fluss.row.arrow;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BigIntVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.BitVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.DateDayVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.FieldVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.Float4Vector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.Float8Vector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.IntVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.SmallIntVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.TimeStampVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.TinyIntVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarCharVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.DateUnit;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.TimeUnit;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Field;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.LocalZonedTimestampType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.TimestampType;
import org.apache.fluss.types.VariantType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.ArrowUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Physical schema and scalar codecs for top-level Variant object shredding.
 *
 * <p>The storage uses the Arrow parquet-variant convention: metadata and residual value, plus a
 * nullable typed_value struct whose required field structs each contain binary value and
 * typed_value children. Two null children mean missing; JSON null is a non-null binary value.
 *
 * <p>Primitive types match exactly, including integer widths. A different primitive encoding uses
 * binary fallback rather than coercion. This also preserves NaN payloads that the Variant scalar
 * encoder would otherwise canonicalize.
 */
@Internal
public final class ArrowVariantShredding {
    private ArrowVariantShredding() {}

    /**
     * Builds a physical schema from explicit internal layouts without changing the logical type.
     */
    public static Schema toArrowSchema(RowType rowType, Map<String, ShreddingSchema> layouts) {
        List<Field> fields = new ArrayList<>(ArrowUtils.toArrowSchema(rowType).getFields());
        Set<String> remaining = new HashSet<>(layouts.keySet());
        for (int i = 0; i < fields.size(); i++) {
            Field original = fields.get(i);
            ShreddingSchema layout = layouts.get(original.getName());
            if (layout == null) {
                continue;
            }
            remaining.remove(original.getName());
            checkArgument(
                    rowType.getTypeAt(i) instanceof VariantType,
                    "Shredding requires a top-level VARIANT column: %s",
                    original.getName());
            checkArgument(
                    layout.getVariantColumnName().equals(original.getName()),
                    "Shredding layout column does not match %s",
                    original.getName());
            if (layout.getFields().isEmpty()) {
                continue;
            }
            List<Field> selections = new ArrayList<>();
            for (ShreddedField selected : layout.getFields()) {
                selections.add(
                        new Field(
                                selected.getFieldName(),
                                FieldType.notNullable(ArrowType.Struct.INSTANCE),
                                Arrays.asList(
                                        Field.nullable("value", ArrowType.Binary.INSTANCE),
                                        typedField(selected.getShreddedType()))));
            }
            List<Field> children = new ArrayList<>(original.getChildren());
            children.add(
                    new Field(
                            "typed_value",
                            FieldType.nullable(ArrowType.Struct.INSTANCE),
                            selections));
            fields.set(i, new Field(original.getName(), original.getFieldType(), children));
        }
        checkArgument(remaining.isEmpty(), "Unknown shredding columns: %s", remaining);
        return new Schema(fields);
    }

    private static Field typedField(DataType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case STRING:
            case DATE:
                return ArrowUtils.toArrowSchema(
                                DataTypes.ROW(DataTypes.FIELD("typed_value", type.copy(true))))
                        .getFields()
                        .get(0);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                checkArgument(
                        ((TimestampType) type).getPrecision() == 6,
                        "Variant shredding requires microsecond timestamps.");
                return Field.nullable(
                        "typed_value", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null));
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                checkArgument(
                        ((LocalZonedTimestampType) type).getPrecision() == 6,
                        "Variant shredding requires microsecond timestamps.");
                return Field.nullable(
                        "typed_value", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"));
            default:
                throw new IllegalArgumentException("Unsupported Variant shredded type: " + type);
        }
    }

    /** Validates an embedded physical schema against its write-time logical table schema. */
    public static void validateSchema(RowType logicalType, Schema physicalSchema) {
        List<Field> expected = ArrowUtils.toArrowSchema(logicalType).getFields();
        List<Field> actual = physicalSchema.getFields();
        checkArgument(
                actual.size() == expected.size(),
                "Arrow physical field count does not match logical schema.");
        for (int i = 0; i < expected.size(); i++) {
            Field field = actual.get(i);
            if (logicalType.getTypeAt(i) instanceof VariantType) {
                checkArgument(
                        field.getName().equals(expected.get(i).getName())
                                && field.getFieldType().equals(expected.get(i).getFieldType()),
                        "Invalid Variant physical field: %s",
                        field.getName());
                validateVariantField(field);
            } else {
                checkArgument(
                        field.equals(expected.get(i)),
                        "Unexpected physical schema for column %s",
                        field.getName());
            }
        }
    }

    /** Checks the supported canonical storage shape, including named children and scalar types. */
    public static void validateVariantField(Field field) {
        Field metadata = child(field, "metadata");
        Field residual = child(field, "value");
        Field typed = child(field, "typed_value");
        checkArgument(
                isBinaryField(metadata, false) && isBinaryField(residual, true),
                "Invalid Variant metadata/value fields.");
        checkArgument(
                field.getChildren().size() == (typed == null ? 2 : 3),
                "Unexpected Variant storage children.");
        if (typed == null) {
            return;
        }
        checkArgument(
                typed.isNullable() && typed.getType().equals(ArrowType.Struct.INSTANCE),
                "Variant typed_value must be a struct.");
        Set<String> names = new HashSet<>();
        for (Field selected : typed.getChildren()) {
            checkArgument(
                    names.add(selected.getName())
                            && !selected.isNullable()
                            && selected.getType().equals(ArrowType.Struct.INSTANCE),
                    "Invalid shredded field: %s",
                    selected.getName());
            Field fallback = child(selected, "value");
            Field scalar = child(selected, "typed_value");
            checkArgument(
                    selected.getChildren().size() == 2
                            && isBinaryField(fallback, true)
                            && scalar != null
                            && scalar.getDictionary() == null
                            && scalar.isNullable()
                            && scalar.getChildren().isEmpty(),
                    "Invalid shredded field children: %s",
                    selected.getName());
            primitiveType(scalar.getType());
        }
    }

    private static boolean isBinaryField(Field field, boolean nullable) {
        return field != null
                && field.getType().equals(ArrowType.Binary.INSTANCE)
                && field.isNullable() == nullable
                && field.getDictionary() == null
                && field.getChildren().isEmpty();
    }

    private static Field child(Field parent, String name) {
        Field result = null;
        for (Field child : parent.getChildren()) {
            if (name.equals(child.getName())) {
                checkArgument(result == null, "Duplicate Arrow child: %s", name);
                result = child;
            }
        }
        return result;
    }

    private static int primitiveType(ArrowType type) {
        if (type instanceof ArrowType.Bool) {
            return VariantUtil.PRIMITIVE_TYPE_TRUE;
        } else if (type instanceof ArrowType.Int) {
            ArrowType.Int integer = (ArrowType.Int) type;
            checkArgument(
                    integer.getIsSigned(), "Unsigned Variant shredded integers are unsupported.");
            switch (integer.getBitWidth()) {
                case 8:
                    return VariantUtil.PRIMITIVE_TYPE_INT8;
                case 16:
                    return VariantUtil.PRIMITIVE_TYPE_INT16;
                case 32:
                    return VariantUtil.PRIMITIVE_TYPE_INT32;
                case 64:
                    return VariantUtil.PRIMITIVE_TYPE_INT64;
                default:
                    break;
            }
        } else if (type instanceof ArrowType.FloatingPoint
                && ((ArrowType.FloatingPoint) type).getPrecision()
                        == FloatingPointPrecision.SINGLE) {
            return VariantUtil.PRIMITIVE_TYPE_FLOAT;
        } else if (type instanceof ArrowType.FloatingPoint
                && ((ArrowType.FloatingPoint) type).getPrecision()
                        == FloatingPointPrecision.DOUBLE) {
            return VariantUtil.PRIMITIVE_TYPE_DOUBLE;
        } else if (type instanceof ArrowType.Utf8) {
            return VariantUtil.PRIMITIVE_TYPE_STRING;
        } else if (type instanceof ArrowType.Date
                && ((ArrowType.Date) type).getUnit() == DateUnit.DAY) {
            return VariantUtil.PRIMITIVE_TYPE_DATE;
        } else if (type instanceof ArrowType.Timestamp) {
            ArrowType.Timestamp timestamp = (ArrowType.Timestamp) type;
            checkArgument(
                    timestamp.getUnit() == TimeUnit.MICROSECOND,
                    "Variant shredding requires microsecond timestamps.");
            checkArgument(
                    timestamp.getTimezone() == null || "UTC".equals(timestamp.getTimezone()),
                    "Variant shredded timestamp timezone must be UTC or absent.");
            return timestamp.getTimezone() == null
                    ? VariantUtil.PRIMITIVE_TYPE_TIMESTAMP_NTZ
                    : VariantUtil.PRIMITIVE_TYPE_TIMESTAMP;
        }
        throw new IllegalArgumentException("Unsupported Variant shredded Arrow type: " + type);
    }

    /**
     * Writes a matching primitive without coercion; returns false when binary fallback is needed.
     */
    public static boolean writeTyped(FieldVector vector, int row, byte[] value, int offset) {
        int target = primitiveType(vector.getField().getType());
        int basic = VariantUtil.basicType(value, offset);
        int actual =
                basic == VariantUtil.BASIC_TYPE_SHORT_STRING
                        ? VariantUtil.PRIMITIVE_TYPE_STRING
                        : basic == VariantUtil.BASIC_TYPE_PRIMITIVE
                                ? VariantUtil.primitiveTypeId(value, offset)
                                : -1;
        if (target == VariantUtil.PRIMITIVE_TYPE_TRUE
                && actual == VariantUtil.PRIMITIVE_TYPE_FALSE) {
            actual = target;
        }
        if (actual != target) {
            return false;
        }
        switch (target) {
            case VariantUtil.PRIMITIVE_TYPE_TRUE:
                ((BitVector) vector).setSafe(row, VariantUtil.getBoolean(value, offset) ? 1 : 0);
                break;
            case VariantUtil.PRIMITIVE_TYPE_INT8:
                ((TinyIntVector) vector).setSafe(row, VariantUtil.getByte(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_INT16:
                ((SmallIntVector) vector).setSafe(row, VariantUtil.getShort(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_INT32:
                ((IntVector) vector).setSafe(row, VariantUtil.getInt(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_INT64:
                ((BigIntVector) vector).setSafe(row, VariantUtil.getLong(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_FLOAT:
                float floatValue = VariantUtil.getFloat(value, offset);
                if (Float.isNaN(floatValue)) {
                    return false;
                }
                ((Float4Vector) vector).setSafe(row, floatValue);
                break;
            case VariantUtil.PRIMITIVE_TYPE_DOUBLE:
                double doubleValue = VariantUtil.getDouble(value, offset);
                if (Double.isNaN(doubleValue)) {
                    return false;
                }
                ((Float8Vector) vector).setSafe(row, doubleValue);
                break;
            case VariantUtil.PRIMITIVE_TYPE_STRING:
                int header = basic == VariantUtil.BASIC_TYPE_SHORT_STRING ? 1 : 5;
                int length = VariantUtil.valueSize(value, offset) - header;
                if (basic == VariantUtil.BASIC_TYPE_PRIMITIVE && length <= 63) {
                    // encodeString would choose ShortString and change the original bytes.
                    return false;
                }
                ((VarCharVector) vector).setSafe(row, value, offset + header, length);
                break;
            case VariantUtil.PRIMITIVE_TYPE_DATE:
                ((DateDayVector) vector).setSafe(row, VariantUtil.getDate(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP:
                ((TimeStampVector) vector).setSafe(row, VariantUtil.getTimestamp(value, offset));
                break;
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP_NTZ:
                ((TimeStampVector) vector).setSafe(row, VariantUtil.getTimestampNtz(value, offset));
                break;
            default:
                throw new IllegalStateException("Unknown shredded primitive.");
        }
        return true;
    }

    /**
     * Reconstructs a non-null typed child using the primitive type specified by its Arrow field.
     */
    public static byte[] readTyped(FieldVector vector, int row) {
        switch (primitiveType(vector.getField().getType())) {
            case VariantUtil.PRIMITIVE_TYPE_TRUE:
                return VariantUtil.encodeBoolean(((BitVector) vector).get(row) != 0);
            case VariantUtil.PRIMITIVE_TYPE_INT8:
                return VariantUtil.encodeByte(((TinyIntVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_INT16:
                return VariantUtil.encodeShort(((SmallIntVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_INT32:
                return VariantUtil.encodeInt(((IntVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_INT64:
                return VariantUtil.encodeLong(((BigIntVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_FLOAT:
                return VariantUtil.encodeFloat(((Float4Vector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_DOUBLE:
                return VariantUtil.encodeDouble(((Float8Vector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_STRING:
                return VariantUtil.encodeString(((VarCharVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_DATE:
                return VariantUtil.encodeDate(((DateDayVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP:
                return VariantUtil.encodeTimestamp(((TimeStampVector) vector).get(row));
            case VariantUtil.PRIMITIVE_TYPE_TIMESTAMP_NTZ:
                return VariantUtil.encodeTimestampNtz(((TimeStampVector) vector).get(row));
            default:
                throw new IllegalStateException("Unknown shredded primitive.");
        }
    }
}
