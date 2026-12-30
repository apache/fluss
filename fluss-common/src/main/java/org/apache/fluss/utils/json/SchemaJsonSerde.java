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

package org.apache.fluss.utils.json;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Json serializer and deserializer for {@link Schema}. */
@Internal
public class SchemaJsonSerde implements JsonSerializer<Schema>, JsonDeserializer<Schema> {

    public static final SchemaJsonSerde INSTANCE = new SchemaJsonSerde();

    private static final String COLUMNS_NAME = "columns";
    private static final String PRIMARY_KEY_NAME = "primary_key";
    private static final String AUTO_INCREMENT_COLUMN_NAME = "auto_increment_column";
    private static final String SEQUENCE_GROUPS_NAME = "sequence_groups";
    private static final String SEQUENCE_GROUP_NAME = "name";
    private static final String REMOVE_RECORD_ON_DELETE = "remove_record_on_delete";
    private static final String SEQUENCE_COLUMN_NAMES = "sequence_column_names";
    private static final String PROTECTED_COLUMN_NAMES = "protected_column_names";
    private static final String ALL_COLUMNS = "all_columns";
    private static final String VERSION_KEY = "version";
    private static final String HIGHEST_FIELD_ID = "highest_field_id";
    private static final String INDEXES = "indexes";
    private static final String INDEX_NAME = "index_name";
    private static final String INDEX_TYPE = "index_type";
    private static final String COLUMN_NAMES = "column_names";
    private static final String VISIBILITY = "visibility";
    private static final String BUCKET_COUNT = "bucket_count";
    private static final int VERSION = 1;

    @Override
    public void serialize(Schema schema, JsonGenerator generator) throws IOException {
        generator.writeStartObject();

        // serialize data version.
        generator.writeNumberField(VERSION_KEY, VERSION);

        // serialize columns name.
        generator.writeArrayFieldStart(COLUMNS_NAME);
        for (Schema.Column column : schema.getColumns()) {
            ColumnJsonSerde.INSTANCE.serialize(column, generator);
        }
        generator.writeEndArray();

        Optional<Schema.PrimaryKey> primaryKey = schema.getPrimaryKey();
        if (primaryKey.isPresent()) {
            generator.writeArrayFieldStart(PRIMARY_KEY_NAME);
            for (String columnName : primaryKey.get().getColumnNames()) {
                generator.writeString(columnName);
            }
            generator.writeEndArray();
        }
        List<String> autoIncrementColumnNames = schema.getAutoIncrementColumnNames();
        if (!autoIncrementColumnNames.isEmpty()) {
            generator.writeArrayFieldStart(AUTO_INCREMENT_COLUMN_NAME);
            for (String columnName : autoIncrementColumnNames) {
                generator.writeString(columnName);
            }
            generator.writeEndArray();
        }

        if (!schema.getIndexes().isEmpty()) {
            generator.writeArrayFieldStart(INDEXES);
            for (Schema.Index index : schema.getIndexes()) {
                generator.writeStartObject();
                generator.writeStringField(INDEX_NAME, index.getIndexName());
                generator.writeStringField(INDEX_TYPE, index.getIndexType().name());
                generator.writeArrayFieldStart(COLUMN_NAMES);
                for (String columnName : index.getColumnNames()) {
                    generator.writeString(columnName);
                }
                generator.writeEndArray();
                generator.writeStringField(VISIBILITY, index.getVisibility().name());
                if (index.getBucketCount() != null) {
                    generator.writeNumberField(BUCKET_COUNT, index.getBucketCount());
                }
                generator.writeEndObject();
            }
            generator.writeEndArray();
        }

        List<Schema.SequenceGroup> sequenceGroups = schema.getSequenceGroups();
        if (!sequenceGroups.isEmpty()) {
            generator.writeArrayFieldStart(SEQUENCE_GROUPS_NAME);
            for (Schema.SequenceGroup group : sequenceGroups) {
                generator.writeStartObject();
                generator.writeStringField(SEQUENCE_GROUP_NAME, group.getName());
                generator.writeArrayFieldStart(SEQUENCE_COLUMN_NAMES);
                for (String column : group.getSequenceColumnNames()) {
                    generator.writeString(column);
                }
                generator.writeEndArray();
                if (group.isAllColumns()) {
                    generator.writeBooleanField(ALL_COLUMNS, true);
                } else {
                    generator.writeArrayFieldStart(PROTECTED_COLUMN_NAMES);
                    for (String column : group.getProtectedColumnNames()) {
                        generator.writeString(column);
                    }
                    generator.writeEndArray();
                }
                if (group.isRemoveRecordOnDelete()) {
                    generator.writeBooleanField(REMOVE_RECORD_ON_DELETE, true);
                }
                generator.writeEndObject();
            }
            generator.writeEndArray();
        }

        generator.writeNumberField(HIGHEST_FIELD_ID, schema.getHighestFieldId());

        generator.writeEndObject();
    }

    @Override
    public Schema deserialize(JsonNode node) {
        Iterator<JsonNode> columnJsons = node.get(COLUMNS_NAME).elements();
        List<Schema.Column> columns = new ArrayList<>();
        while (columnJsons.hasNext()) {
            columns.add(ColumnJsonSerde.INSTANCE.deserialize(columnJsons.next()));
        }
        Schema.Builder builder = Schema.newBuilder().fromColumns(columns);

        if (node.has(PRIMARY_KEY_NAME)) {
            Iterator<JsonNode> primaryKeyJsons = node.get(PRIMARY_KEY_NAME).elements();
            List<String> primaryKeys = new ArrayList<>();
            while (primaryKeyJsons.hasNext()) {
                primaryKeys.add(primaryKeyJsons.next().asText());
            }
            builder.primaryKey(primaryKeys);
        }

        if (node.has(AUTO_INCREMENT_COLUMN_NAME)) {
            Iterator<JsonNode> autoIncrementColumnJsons =
                    node.get(AUTO_INCREMENT_COLUMN_NAME).elements();
            while (autoIncrementColumnJsons.hasNext()) {
                builder.enableAutoIncrement(autoIncrementColumnJsons.next().asText());
            }
        }

        if (node.has(SEQUENCE_GROUPS_NAME)) {
            JsonNode groups = node.get(SEQUENCE_GROUPS_NAME);
            checkArgument(groups.isArray(), "'%s' must be an array.", SEQUENCE_GROUPS_NAME);
            for (JsonNode group : groups) {
                checkArgument(
                        group.isObject(),
                        "Each element of '%s' must be an object.",
                        SEQUENCE_GROUPS_NAME);
                JsonNode name = group.get(SEQUENCE_GROUP_NAME);
                checkArgument(
                        name != null && name.isTextual(),
                        "Sequence group '%s' must be a string.",
                        SEQUENCE_GROUP_NAME);
                JsonNode remove = group.get(REMOVE_RECORD_ON_DELETE);
                checkArgument(
                        remove == null || remove.isBoolean(),
                        "'%s' must be a boolean.",
                        REMOVE_RECORD_ON_DELETE);
                JsonNode all = group.get(ALL_COLUMNS);
                checkArgument(
                        all == null || all.isBoolean(), "'%s' must be a boolean.", ALL_COLUMNS);
                Schema.SequenceGroup.Builder sequenceGroup =
                        Schema.SequenceGroup.builder(name.textValue())
                                .sequenceBy(readColumnNames(group, SEQUENCE_COLUMN_NAMES))
                                .removeRecordOnDelete(remove != null && remove.booleanValue());
                if (all != null && all.booleanValue()) {
                    checkArgument(
                            !group.has(PROTECTED_COLUMN_NAMES),
                            "'%s' must not be set when '%s' is true.",
                            PROTECTED_COLUMN_NAMES,
                            ALL_COLUMNS);
                    sequenceGroup.allColumns();
                } else {
                    sequenceGroup.columns(readColumnNames(group, PROTECTED_COLUMN_NAMES));
                }
                builder.sequenceGroup(sequenceGroup.build());
            }
        }

        if (node.has(HIGHEST_FIELD_ID)) {
            builder.highestFieldId(node.get(HIGHEST_FIELD_ID).asInt());
        }

        if (node.has(INDEXES)) {
            for (JsonNode index : node.get(INDEXES)) {
                List<String> columnNames = new ArrayList<>();
                for (JsonNode column : index.get(COLUMN_NAMES)) {
                    columnNames.add(column.asText());
                }
                builder.index(
                        index.get(INDEX_NAME).asText(),
                        IndexType.valueOf(index.get(INDEX_TYPE).asText()),
                        columnNames,
                        IndexVisibility.valueOf(index.get(VISIBILITY).asText()),
                        index.has(BUCKET_COUNT) ? index.get(BUCKET_COUNT).asInt() : null);
            }
        }
        return builder.build();
    }

    private static List<String> readColumnNames(JsonNode group, String field) {
        JsonNode array = group.get(field);
        checkArgument(
                array != null && array.isArray(),
                "Each sequence group must contain an array named '%s'.",
                field);
        List<String> names = new ArrayList<>(array.size());
        for (JsonNode column : array) {
            checkArgument(column.isTextual(), "Each element of '%s' must be a string.", field);
            names.add(column.asText());
        }
        return names;
    }
}
