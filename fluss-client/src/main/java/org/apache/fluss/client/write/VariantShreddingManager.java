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

package org.apache.fluss.client.write;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.ShreddingSchemaInferrer;
import org.apache.fluss.types.variant.VariantStatisticsCollector;
import org.apache.fluss.utils.types.Tuple2;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Owns the sampling windows and layouts of one {@link WriterClient}. */
@ThreadSafe
final class VariantShreddingManager {
    private final boolean enabled;
    private final int minSampleSize;
    private final ShreddingSchemaInferrer inferrer;
    private final ConcurrentMap<Tuple2<Long, Integer>, TableState> tables =
            new ConcurrentHashMap<>();

    VariantShreddingManager(Configuration conf) {
        double presence =
                conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD);
        double consistency =
                conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD);
        int maxFields = conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS);
        minSampleSize = conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE);
        checkArgument(
                presence >= 0 && presence <= 1,
                "%s must be in [0, 1].",
                ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_PRESENCE_THRESHOLD.key());
        checkArgument(
                consistency >= 0 && consistency <= 1,
                "%s must be in [0, 1].",
                ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_TYPE_CONSISTENCY_THRESHOLD.key());
        checkArgument(
                maxFields >= 0,
                "%s must be non-negative.",
                ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MAX_FIELDS.key());
        checkArgument(
                minSampleSize > 0,
                "%s must be positive.",
                ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE.key());
        enabled = conf.get(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED) && maxFields > 0;
        inferrer =
                new ShreddingSchemaInferrer()
                        .setPresenceThreshold(presence)
                        .setTypeConsistencyThreshold(consistency)
                        .setMaxShreddedFields(maxFields)
                        .setMinSampleSize(minSampleSize);
    }

    /** Returns state shared by this writer's Arrow log batches of the same table and schema. */
    @Nullable
    TableState forTable(TableInfo tableInfo) {
        if (!enabled) {
            return null;
        }
        return tables.computeIfAbsent(
                Tuple2.of(tableInfo.getTableId(), tableInfo.getSchemaId()),
                ignored -> {
                    List<ColumnState> columns = new ArrayList<>();
                    List<DataField> fields = tableInfo.getRowType().getFields();
                    for (int i = 0; i < fields.size(); i++) {
                        DataField field = fields.get(i);
                        if (field.getType().getTypeRoot() == DataTypeRoot.VARIANT) {
                            columns.add(new ColumnState(i, field.getName()));
                        }
                    }
                    return columns.isEmpty()
                            ? null
                            : new TableState(
                                    columns.toArray(new ColumnState[0]), inferrer, minSampleSize);
                });
    }

    void clear() {
        tables.clear();
    }

    /**
     * Lives across batches and pooled Arrow writers. Synchronization allows buckets of the same
     * table schema to collect concurrently without sharing mutable statistics with inference.
     */
    @ThreadSafe
    static final class TableState {
        private final ColumnState[] columns;
        private final ShreddingSchemaInferrer inferrer;
        private final int minSampleSize;
        private Map<String, ShreddingSchema> layouts = Collections.emptyMap();

        private TableState(
                ColumnState[] columns, ShreddingSchemaInferrer inferrer, int minSampleSize) {
            this.columns = columns;
            this.inferrer = inferrer;
            this.minSampleSize = minSampleSize;
        }

        /** Observes an accepted row exactly once, never when a batch is retried. */
        synchronized void observe(InternalRow row) {
            for (ColumnState column : columns) {
                column.collector.collect(
                        row.isNullAt(column.index) ? null : row.getVariant(column.index));
            }
        }

        /** Returns an immutable layout for a new batch, consuming only a complete sample window. */
        synchronized Map<String, ShreddingSchema> schemaForNextBatch() {
            long sampleSize = columns[0].collector.getTotalRecords();
            if (sampleSize < minSampleSize) {
                return layouts;
            }
            Map<String, ShreddingSchema> next = new HashMap<>();
            for (ColumnState column : columns) {
                ShreddingSchema schema =
                        inferrer.infer(column.name, column.collector.getStatistics(), sampleSize);
                if (!schema.getFields().isEmpty()) {
                    next.put(column.name, schema);
                }
            }
            if (!next.equals(layouts)) {
                layouts = Collections.unmodifiableMap(next);
            }
            // An unchanged layout still consumes the window, so old observations cannot mask drift.
            for (ColumnState column : columns) {
                column.collector.reset();
            }
            return layouts;
        }
    }

    private static final class ColumnState {
        private final int index;
        private final String name;
        private final VariantStatisticsCollector collector = new VariantStatisticsCollector();

        private ColumnState(int index, String name) {
            this.index = index;
            this.name = name;
        }
    }
}
