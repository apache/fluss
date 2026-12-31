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

import org.apache.flink.table.catalog.exceptions.CatalogException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.fluss.flink.FlinkConnectorOptions.SECONDARY_INDEX_PREFIX;

/** Converts Flink secondary index declarations to and from Fluss schema metadata. */
final class SecondaryIndexOptions {
    private static final String COLUMNS = "columns";
    private static final String VISIBILITY = "visibility";
    private static final String BUCKETS = "bucket.num";

    private SecondaryIndexOptions() {}

    static void read(Map<String, String> options, Schema.Builder builder) {
        parse(options, builder, false);
    }

    static void extractAndRemove(Map<String, String> options, Schema.Builder builder) {
        parse(options, builder, true);
    }

    private static void parse(Map<String, String> options, Schema.Builder builder, boolean remove) {
        // Flink options are unordered. Sort indexes by name and preserve each index's column order.
        Map<String, Map<String, String>> indexes = new TreeMap<>();
        Iterator<Map.Entry<String, String>> entries = options.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<String, String> entry = entries.next();
            String key = entry.getKey();
            if (!key.startsWith(SECONDARY_INDEX_PREFIX)) {
                continue;
            }
            int dot = key.indexOf('.', SECONDARY_INDEX_PREFIX.length());
            if (dot <= SECONDARY_INDEX_PREFIX.length()) {
                throw new CatalogException("Invalid secondary index option '" + key + "'.");
            }
            String name = key.substring(SECONDARY_INDEX_PREFIX.length(), dot);
            String field = key.substring(dot + 1);
            if (!COLUMNS.equals(field) && !VISIBILITY.equals(field) && !BUCKETS.equals(field)) {
                throw new CatalogException(
                        "Unsupported secondary index option '"
                                + key
                                + "'. Expected columns, visibility or bucket.num.");
            }
            indexes.computeIfAbsent(name, ignored -> new HashMap<>()).put(field, entry.getValue());
            if (remove) {
                entries.remove();
            }
        }
        indexes.forEach((name, fields) -> addIndex(builder, name, fields));
    }

    private static void addIndex(Schema.Builder builder, String name, Map<String, String> fields) {
        String prefix = SECONDARY_INDEX_PREFIX + name + ".";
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
        for (String column : value.split(",", -1)) {
            String name = column.trim();
            if (name.isEmpty()) {
                throw new CatalogException(error);
            }
            columns.add(name);
        }
        return columns;
    }

    static void write(Schema schema, Map<String, String> options) {
        for (Schema.Index index : schema.getIndexes()) {
            String prefix = SECONDARY_INDEX_PREFIX + index.getIndexName() + ".";
            options.put(prefix + COLUMNS, String.join(",", index.getColumnNames()));
            options.put(prefix + VISIBILITY, index.getVisibility().name().toLowerCase(Locale.ROOT));
            if (index.getBucketCount() != null) {
                options.put(prefix + BUCKETS, index.getBucketCount().toString());
            }
        }
    }
}
