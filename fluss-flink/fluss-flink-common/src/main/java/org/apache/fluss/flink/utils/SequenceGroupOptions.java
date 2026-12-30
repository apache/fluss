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

package org.apache.fluss.flink.utils;

import org.apache.fluss.config.FlussConfigUtils;
import org.apache.fluss.metadata.Schema;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_OPTION_PREFIX;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Converts between Flink table options and Fluss sequence groups. */
final class SequenceGroupOptions {
    private static final String SEQUENCE_BY = "sequence-by";
    private static final String COLUMNS = "columns";
    private static final String REMOVE_RECORD_ON_DELETE = "remove-record-on-delete";

    private SequenceGroupOptions() {}

    static List<Schema.SequenceGroup> parse(Map<String, String> options) {
        Map<String, Map<String, String>> declarations = new TreeMap<>();
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (!FlussConfigUtils.isSequenceGroupOption(key)) {
                continue;
            }
            String suffix = key.substring(SEQUENCE_GROUP_OPTION_PREFIX.length());
            int dot = suffix.indexOf('.');
            checkArgument(
                    dot > 0, "Invalid option '%s': expected sequence-group.<name>.<option>.", key);
            String name = suffix.substring(0, dot);
            String field = suffix.substring(dot + 1);
            checkArgument(
                    SEQUENCE_BY.equals(field)
                            || COLUMNS.equals(field)
                            || REMOVE_RECORD_ON_DELETE.equals(field),
                    "Unsupported sequence group option '%s'.",
                    key);
            declarations
                    .computeIfAbsent(name, ignored -> new HashMap<>())
                    .put(field, entry.getValue());
        }
        List<Schema.SequenceGroup> groups = new ArrayList<>();
        for (Map.Entry<String, Map<String, String>> entry : declarations.entrySet()) {
            String name = entry.getKey();
            String prefix = SEQUENCE_GROUP_OPTION_PREFIX + name + ".";
            Map<String, String> fields = entry.getValue();
            String remove = fields.getOrDefault(REMOVE_RECORD_ON_DELETE, "false");
            checkArgument(
                    "true".equalsIgnoreCase(remove) || "false".equalsIgnoreCase(remove),
                    "Invalid option '%s': expected true or false.",
                    prefix + REMOVE_RECORD_ON_DELETE);
            Schema.SequenceGroup.Builder builder =
                    Schema.SequenceGroup.builder(name)
                            .sequenceBy(splitColumns(fields.get(SEQUENCE_BY), prefix + SEQUENCE_BY))
                            .removeRecordOnDelete(Boolean.parseBoolean(remove));
            String columns = fields.get(COLUMNS);
            if (columns != null && "*".equals(columns.trim())) {
                builder.allColumns();
            } else {
                List<String> names = splitColumns(columns, prefix + COLUMNS);
                checkArgument(
                        !names.contains("*"),
                        "Invalid option '%s': '*' cannot be combined with explicit column names.",
                        prefix + COLUMNS);
                builder.columns(names);
            }
            groups.add(builder.build());
        }
        return groups;
    }

    static void addToSchema(Map<String, String> options, Schema.Builder builder) {
        for (Schema.SequenceGroup group : parse(options)) {
            builder.sequenceGroup(group);
        }
    }

    static void write(Schema schema, Map<String, String> options) {
        options.keySet().removeIf(FlussConfigUtils::isSequenceGroupOption);
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            String prefix = SEQUENCE_GROUP_OPTION_PREFIX + group.getName() + ".";
            options.put(
                    prefix + SEQUENCE_BY,
                    formatGroupColumns(group.getSequenceColumnNames(), false));
            options.put(
                    prefix + COLUMNS,
                    group.isAllColumns()
                            ? "*"
                            : formatGroupColumns(group.getProtectedColumnNames(), true));
            if (group.isRemoveRecordOnDelete()) {
                options.put(prefix + REMOVE_RECORD_ON_DELETE, "true");
            }
        }
    }

    private static String formatGroupColumns(List<String> columns, boolean forbidWildcard) {
        for (String column : columns) {
            checkArgument(
                    !column.isEmpty()
                            && !(forbidWildcard && column.equals("*"))
                            && !column.contains(",")
                            && column.equals(column.trim()),
                    "Column '%s' cannot be represented in a Flink sequence group option.",
                    column);
        }
        return String.join(",", columns);
    }

    private static List<String> splitColumns(String value, String key) {
        checkArgument(value != null, "Missing required option '%s'.", key);
        List<String> columns = new ArrayList<>();
        for (String column : value.split(",", -1)) {
            String trimmed = column.trim();
            checkArgument(
                    !trimmed.isEmpty(),
                    "Invalid option '%s': column names must not be empty.",
                    key);
            columns.add(trimmed);
        }
        return columns;
    }
}
