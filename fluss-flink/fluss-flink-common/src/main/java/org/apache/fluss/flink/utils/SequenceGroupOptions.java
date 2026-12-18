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
import java.util.List;
import java.util.Map;

import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_OPTION_PREFIX;
import static org.apache.fluss.config.FlussConfigUtils.SEQUENCE_GROUP_OPTION_SUFFIX;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Converts between Flink table options and Fluss sequence groups. */
final class SequenceGroupOptions {
    private SequenceGroupOptions() {}

    static List<Schema.SequenceGroup> parse(Map<String, String> options) {
        List<Schema.SequenceGroup> groups = new ArrayList<>();
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (FlussConfigUtils.isSequenceGroupOption(key)) {
                String names =
                        key.substring(
                                SEQUENCE_GROUP_OPTION_PREFIX.length(),
                                key.length() - SEQUENCE_GROUP_OPTION_SUFFIX.length());
                groups.add(
                        new Schema.SequenceGroup(
                                splitColumns(names, key, "sequence columns"),
                                splitColumns(entry.getValue(), key, "protected columns")));
            }
        }
        groups.sort(
                Comparator.comparing(group -> String.join(",", group.getSequenceColumnNames())));
        return groups;
    }

    static void addToSchema(Map<String, String> options, Schema.Builder builder) {
        for (Schema.SequenceGroup group : parse(options)) {
            for (String column : group.getSequenceColumnNames()) {
                String key = FlinkAggFunctionParser.aggFunctionKey(column);
                checkArgument(
                        !options.containsKey(key),
                        "Option '%s' is not supported for a sequence column.",
                        key);
            }
            builder.sequenceGroup(group.getSequenceColumnNames(), group.getProtectedColumnNames());
        }
    }

    static void write(Schema schema, Map<String, String> options) {
        // Legacy custom properties can describe groups that the server never enforced.
        options.keySet().removeIf(FlussConfigUtils::isSequenceGroupOption);
        for (Schema.SequenceGroup group : schema.getSequenceGroups()) {
            String key =
                    SEQUENCE_GROUP_OPTION_PREFIX
                            + formatGroupColumns(group.getSequenceColumnNames())
                            + SEQUENCE_GROUP_OPTION_SUFFIX;
            options.put(key, formatGroupColumns(group.getProtectedColumnNames()));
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

    private static List<String> splitColumns(String value, String key, String description) {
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
