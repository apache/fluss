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

import org.apache.fluss.types.variant.Variant;

import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;

/** Version-specific access to Flink's native VARIANT type. */
public final class VariantAdapter {
    private VariantAdapter() {}

    /** Returns whether the logical type is a native Variant supported by this connector. */
    public static boolean isVariant(LogicalType logicalType) {
        return false;
    }

    /** Returns the native Flink type, preserving nullability. */
    public static DataType flinkType(boolean nullable) {
        throw unsupported();
    }

    /** Converts a native Flink value, preserving SQL NULL. */
    public static Variant toFluss(Object value) {
        throw unsupported();
    }

    /** Reads a native Variant field from a Flink row. */
    public static Variant getVariant(RowData row, int pos) {
        throw unsupported();
    }

    /** Reads a native Variant element from a Flink array. */
    public static Variant getVariant(ArrayData array, int pos) {
        throw unsupported();
    }

    /** Converts a Fluss value to Flink's native representation. */
    public static Object toFlink(Variant value) {
        throw unsupported();
    }

    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException(
                "VARIANT requires the Flink 2.2 or 2.3 connector.");
    }
}
