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

import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.table.catalog.exceptions.CatalogException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** Converts Flink secondary index declarations to and from Fluss schema metadata. */
final class SecondaryIndexOptions {
    private static final String PREFIX = "secondary-index.";
    private static final String COLUMNS = "columns";
    private static final String VISIBILITY = "visibility";
    private static final String BUCKETS = "bucket.num";
    private static final ObjectMapper JSON =
            new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private SecondaryIndexOptions() {}

    static void checkAlterOption(String key) {
        if (key.startsWith(PREFIX)) {
            throw new CatalogException(
                    "Cannot alter secondary index option '" + key + "' using SET or RESET.");
        }
    }

    static void extract(Map<String, String> options, Schema.Builder builder) {
        // Flink options have no guaranteed iteration order. Keep column order within each index.
        Map<String, Map<String, String>> indexes = new TreeMap<>();
        Iterator<Map.Entry<String, String>> entries = options.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<String, String> entry = entries.next();
            String key = entry.getKey();
            if (!key.startsWith(PREFIX)) {
                continue;
            }
            int dot = key.indexOf('.', PREFIX.length());
            if (dot <= PREFIX.length()) {
                throw new CatalogException("Invalid secondary index option '" + key + "'.");
            }
            String name = key.substring(PREFIX.length(), dot);
            String field = key.substring(dot + 1);
            if (!COLUMNS.equals(field) && !VISIBILITY.equals(field) && !BUCKETS.equals(field)) {
                throw new CatalogException(
                        "Unsupported secondary index option '"
                                + key
                                + "'. Expected columns, visibility or bucket.num.");
            }
            indexes.computeIfAbsent(name, ignored -> new HashMap<>()).put(field, entry.getValue());
            entries.remove();
        }
        indexes.forEach((name, fields) -> addIndex(builder, name, fields));
    }

    private static void addIndex(Schema.Builder builder, String name, Map<String, String> fields) {
        String prefix = PREFIX + name + ".";
        List<String> columns = parseColumns(prefix + COLUMNS, fields.get(COLUMNS));
        IndexVisibility visibility;
        try {
            visibility =
                    IndexVisibility.valueOf(
                            fields.getOrDefault(VISIBILITY, "sync").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new CatalogException(
                    "Expected sync or async for '" + prefix + VISIBILITY + "'.", e);
        }
        Integer buckets = null;
        if (fields.containsKey(BUCKETS)) {
            try {
                buckets = Integer.valueOf(fields.get(BUCKETS));
            } catch (NumberFormatException e) {
                throw new CatalogException(
                        "Expected an integer for '" + prefix + BUCKETS + "'.", e);
            }
        }
        builder.index(name, IndexType.SECONDARY, columns, visibility, buckets);
    }

    private static List<String> parseColumns(String key, String value) {
        String error = "Expected a non-empty list of column names for '" + key + "'.";
        if (value == null) {
            throw new CatalogException(error);
        }
        List<String> columns = new ArrayList<>();
        if (value.trim().startsWith("[")) {
            try {
                JsonNode array = JSON.readTree(value);
                if (!array.isArray()) {
                    throw new CatalogException(error);
                }
                for (JsonNode column : array) {
                    if (!column.isTextual()) {
                        throw new CatalogException(error);
                    }
                    columns.add(column.textValue());
                }
            } catch (JsonProcessingException e) {
                throw new CatalogException(error, e);
            }
        } else {
            for (String column : value.split(",", -1)) {
                columns.add(column.trim());
            }
        }
        if (columns.isEmpty() || columns.stream().anyMatch(String::isEmpty)) {
            throw new CatalogException(error);
        }
        return columns;
    }

    static void write(Schema schema, Map<String, String> options) {
        for (Schema.Index index : schema.getIndexes()) {
            String prefix = PREFIX + index.getIndexName() + ".";
            List<String> names = index.getColumnNames();
            boolean needsJson =
                    names.stream()
                            .anyMatch(
                                    name ->
                                            name.contains(",")
                                                    || name.startsWith("[")
                                                    || !name.equals(name.trim()));
            try {
                options.put(
                        prefix + COLUMNS,
                        needsJson ? JSON.writeValueAsString(names) : String.join(",", names));
            } catch (JsonProcessingException e) {
                throw new CatalogException("Cannot serialize " + prefix + COLUMNS, e);
            }
            options.put(prefix + VISIBILITY, index.getVisibility().name().toLowerCase(Locale.ROOT));
            if (index.getBucketCount() != null) {
                options.put(prefix + BUCKETS, index.getBucketCount().toString());
            }
        }
    }
}
