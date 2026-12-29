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

package org.apache.fluss.lake.delta.utils;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.ArrayList;
import java.util.List;

/** Utilities for comparing Delta Lake schemas. */
public final class DeltaSchemas {

    private DeltaSchemas() {}

    /** Returns the schema without column comments, which other engines may change. */
    public static StructType withoutComments(StructType schema) {
        List<StructField> fields = new ArrayList<>();
        for (StructField field : schema.fields()) {
            fields.add(withoutComments(field));
        }
        return new StructType(fields);
    }

    private static StructField withoutComments(StructField field) {
        FieldMetadata metadata =
                FieldMetadata.builder().fromMetadata(field.getMetadata()).remove("comment").build();
        return field.withDataType(withoutComments(field.getDataType())).withNewMetadata(metadata);
    }

    private static DataType withoutComments(DataType type) {
        if (type instanceof StructType) {
            return withoutComments((StructType) type);
        }
        if (type instanceof ArrayType) {
            ArrayType array = (ArrayType) type;
            return new ArrayType(withoutComments(array.getElementField()));
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return new MapType(
                    withoutComments(map.getKeyField()), withoutComments(map.getValueField()));
        }
        return type;
    }
}
