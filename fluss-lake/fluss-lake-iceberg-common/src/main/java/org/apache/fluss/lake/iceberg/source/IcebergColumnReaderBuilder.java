/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.parquet.TypeWithSchemaVisitor;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Creates the readers for the columns of a Parquet file. The result is null for anything that
 * neither Fluss nor Iceberg writes, such as INT96 timestamps or columns without a field id.
 */
final class IcebergColumnReaderBuilder extends TypeWithSchemaVisitor<IcebergColumnReader> {

    private final MessageType fileSchema;
    private final Map<Integer, ?> constants;

    private IcebergColumnReaderBuilder(MessageType fileSchema, Map<Integer, ?> constants) {
        this.fileSchema = fileSchema;
        this.constants = constants;
    }

    static @Nullable IcebergColumnReader.Struct create(
            Schema schema, MessageType fileSchema, Map<Integer, ?> constants) {
        return (IcebergColumnReader.Struct)
                visit(
                        schema.asStruct(),
                        fileSchema,
                        new IcebergColumnReaderBuilder(fileSchema, constants));
    }

    @Override
    public @Nullable IcebergColumnReader message(
            Types.StructType expected, MessageType file, List<IcebergColumnReader> readers) {
        IcebergColumnReader[] fields = fields(expected, file, readers);
        return fields == null ? null : new IcebergColumnReader.Struct(fields, levels());
    }

    @Override
    public @Nullable IcebergColumnReader struct(
            @Nullable Types.StructType expected,
            GroupType struct,
            List<IcebergColumnReader> readers) {
        IcebergColumnReader[] fields = expected == null ? null : fields(expected, struct, readers);
        // without any field from the file there are no levels that tell which structs are null
        return fields == null || Arrays.stream(fields).allMatch(field -> field.leaf() == null)
                ? null
                : new IcebergColumnReader.Struct(fields, levels());
    }

    private @Nullable IcebergColumnReader[] fields(
            Types.StructType expected, GroupType struct, List<IcebergColumnReader> readers) {
        IcebergColumnReader[] fields =
                expected.fields().stream()
                        .map(field -> field(field, struct, readers))
                        .toArray(IcebergColumnReader[]::new);
        return Arrays.stream(fields).anyMatch(Objects::isNull) ? null : fields;
    }

    private @Nullable IcebergColumnReader field(
            Types.NestedField field, GroupType struct, List<IcebergColumnReader> readers) {
        if (field.fieldId() == MetadataColumns.ROW_POSITION.fieldId()) {
            return new IcebergColumnReader.Positions();
        }
        if (constants.containsKey(field.fieldId())) {
            return constant(field, constants.get(field.fieldId()));
        }
        for (int i = 0; i < readers.size(); i++) {
            Type.ID id = struct.getType(i).getId();
            if (id != null && id.intValue() == field.fieldId()) {
                return readers.get(i);
            }
        }
        return field.isOptional() || field.initialDefault() != null
                ? constant(field, field.initialDefault())
                : null;
    }

    private static @Nullable IcebergColumnReader constant(
            Types.NestedField field, @Nullable Object value) {
        return IcebergColumn.constant(field.type(), value, 0) == null
                ? null
                : size -> IcebergColumn.constant(field.type(), value, size);
    }

    @Override
    public @Nullable IcebergColumnReader list(
            @Nullable Types.ListType expected,
            GroupType list,
            @Nullable IcebergColumnReader element) {
        return repeated(element);
    }

    @Override
    public @Nullable IcebergColumnReader map(
            @Nullable Types.MapType expected,
            GroupType map,
            @Nullable IcebergColumnReader key,
            @Nullable IcebergColumnReader value) {
        return repeated(key, value);
    }

    private @Nullable IcebergColumnReader repeated(IcebergColumnReader... elements) {
        // the lists of old writers have no repeated group around their elements
        return Arrays.stream(elements).anyMatch(Objects::isNull) || !isRepeated(currentPath())
                ? null
                : new IcebergColumnReader.Repeated(elements, levels());
    }

    @Override
    public @Nullable IcebergColumnReader variant(
            Types.VariantType expected, GroupType variant, @Nullable IcebergColumnReader result) {
        return null;
    }

    @Override
    public @Nullable IcebergColumnReader primitive(
            @Nullable PrimitiveType expected, org.apache.parquet.schema.PrimitiveType primitive) {
        return expected == null || !PrimitiveColumnReader.supports(expected, primitive)
                ? null
                : new PrimitiveColumnReader(
                        expected, fileSchema.getColumnDescription(currentPath()), levels());
    }

    private IcebergColumnReader.Levels levels() {
        String[] path = currentPath();
        int outerDefinition = 0;
        for (int length = 1; length < path.length; length++) {
            String[] outer = Arrays.copyOf(path, length);
            if (isRepeated(outer)) {
                outerDefinition = fileSchema.getMaxDefinitionLevel(outer);
            }
        }
        return new IcebergColumnReader.Levels(
                fileSchema.getMaxRepetitionLevel(path),
                fileSchema.getMaxDefinitionLevel(path),
                outerDefinition);
    }

    private boolean isRepeated(String[] path) {
        return fileSchema.getType(path).isRepetition(Type.Repetition.REPEATED);
    }
}
