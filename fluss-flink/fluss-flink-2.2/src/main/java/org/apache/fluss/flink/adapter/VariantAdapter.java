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

package org.apache.fluss.flink.adapter;

import org.apache.fluss.flink.utils.VariantFieldOrder;
import org.apache.fluss.types.variant.Variant;

import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.AtomicDataType;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.VariantType;
import org.apache.flink.types.variant.BinaryVariant;

/** Version-specific access to Flink's native VARIANT type. */
public final class VariantAdapter {
    private VariantAdapter() {}

    /** Returns whether the logical type is a native Variant supported by this connector. */
    public static boolean isVariant(LogicalType logicalType) {
        return logicalType.getTypeRoot() == LogicalTypeRoot.VARIANT;
    }

    /** Returns the native Flink type, preserving nullability. */
    public static DataType flinkType(boolean nullable) {
        return new AtomicDataType(new VariantType(nullable));
    }

    /** Converts a native Flink value, preserving SQL NULL. */
    public static Variant toFluss(Object value) {
        if (value == null) {
            return null;
        }
        BinaryVariant binary = (BinaryVariant) value;
        return VariantFieldOrder.toFluss(new Variant(binary.getMetadata(), binary.getValue()));
    }

    /** Reads a native Variant field from a Flink row. */
    public static Variant getVariant(RowData row, int pos) {
        return row.isNullAt(pos) ? null : toFluss(row.getVariant(pos));
    }

    /** Reads a native Variant element from a Flink array. */
    public static Variant getVariant(ArrayData array, int pos) {
        return array.isNullAt(pos) ? null : toFluss(array.getVariant(pos));
    }

    /** Converts a Fluss value to Flink's native representation. */
    public static Object toFlink(Variant value) {
        return value == null
                ? null
                : new BinaryVariant(VariantFieldOrder.toFlink(value), value.metadata());
    }
}
