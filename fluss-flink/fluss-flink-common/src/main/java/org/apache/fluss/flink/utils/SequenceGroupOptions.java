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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_OPTION_PREFIX;
import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_OPTION_SUFFIX;
import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_REMOVE_ON_DELETE_SUFFIX;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Converts between Flink table options and Fluss sequence groups. */
final class SequenceGroupOptions {
    private SequenceGroupOptions() {}

    static List<Schema.SequenceGroup> parse(Map<String, String> options) {
        List<Map.Entry<String, String>> declarations = new ArrayList<>();
        Map<List<String>, Boolean> removalPolicies = new HashMap<>();
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (!key.startsWith(SEQUENCE_GROUP_OPTION_PREFIX)) {
                continue;
            }
            if (hasSuffix(key, SEQUENCE_GROUP_REMOVE_ON_DELETE_SUFFIX)) {
                String value = entry.getValue();
                checkArgument(
                        "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value),
                        "Invalid option '%s': expected true or false.",
                        key);
                List<String> columns = sequenceColumns(key, SEQUENCE_GROUP_REMOVE_ON_DELETE_SUFFIX);
                checkArgument(
                        removalPolicies.put(columns, Boolean.parseBoolean(value)) == null,
                        "Duplicate delete policy for sequence columns %s.",
                        columns);
            } else if (hasSuffix(key, SEQUENCE_GROUP_OPTION_SUFFIX)) {
                declarations.add(entry);
            }
        }
        List<Schema.SequenceGroup> groups = new ArrayList<>();
        for (Map.Entry<String, String> entry : declarations) {
            String key = entry.getKey();
            List<String> columns = sequenceColumns(key, SEQUENCE_GROUP_OPTION_SUFFIX);
            groups.add(
                    new Schema.SequenceGroup(
                            columns,
                            splitColumns(entry.getValue(), key, "protected columns"),
                            Boolean.TRUE.equals(removalPolicies.remove(columns))));
        }
        checkArgument(
                removalPolicies.isEmpty(),
                "Missing matching sequence-group declaration for remove-record-on-delete on %s.",
                removalPolicies.keySet());
        groups.sort(
                Comparator.comparing(group -> String.join(",", group.getSequenceColumnNames())));
        return groups;
    }

    static void addToSchema(Map<String, String> options, Schema.Builder builder) {
        for (Schema.SequenceGroup group : parse(options)) {
            builder.sequenceGroup(
                    group.getSequenceColumnNames(),
                    group.getProtectedColumnNames(),
                    group.isRemoveRecordOnDelete());
        }
    }

    static void write(Schema schema, Map<String, String> options) {
        // Legacy custom properties can describe groups that the server never enforced.
        options.keySet().removeIf(FlussConfigUtils::isSequenceGroupOption);
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            String prefix =
                    SEQUENCE_GROUP_OPTION_PREFIX
                            + formatGroupColumns(group.getSequenceColumnNames());
            options.put(
                    prefix + SEQUENCE_GROUP_OPTION_SUFFIX,
                    formatGroupColumns(group.getProtectedColumnNames()));
            if (group.isRemoveRecordOnDelete()) {
                options.put(prefix + SEQUENCE_GROUP_REMOVE_ON_DELETE_SUFFIX, "true");
            }
        }
    }

    private static String formatGroupColumns(List<String> columns) {
        for (String column : columns) {
            checkArgument(
                    !column.isEmpty() && !column.contains(",") && column.equals(column.trim()),
                    "Column '%s' cannot be represented in a Flink sequence group option.",
                    column);
        }
        return String.join(",", columns);
    }

    private static boolean hasSuffix(String key, String suffix) {
        return key.length() >= SEQUENCE_GROUP_OPTION_PREFIX.length() + suffix.length()
                && key.endsWith(suffix);
    }

    private static List<String> sequenceColumns(String key, String suffix) {
        return splitColumns(
                key.substring(
                        SEQUENCE_GROUP_OPTION_PREFIX.length(), key.length() - suffix.length()),
                key,
                "sequence columns");
    }

    private static List<String> splitColumns(String value, String key, String description) {
        checkArgument(
                value != null, "Invalid option '%s': the %s must not be empty.", key, description);
        List<String> columns = new ArrayList<>();
        for (String column : value.split(",", -1)) {
            String trimmed = column.trim();
            checkArgument(
                    !trimmed.isEmpty(),
                    "Invalid option '%s': the %s must not be empty.",
                    key,
                    description);
            columns.add(trimmed);
        }
        return columns;
    }
}
