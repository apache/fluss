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
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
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
     * Lives across batches and pooled Arrow writers. Only merging closed batches and inferring
     * layouts share this lock; each batch collects its own statistics independently.
     */
    @ThreadSafe
    static final class TableState {
        // An even history balances alternating field sets in equally sized sample windows.
        private static final int MAX_STATISTICS_WINDOWS = 4;

        private final ColumnState[] columns;
        private final ShreddingSchemaInferrer inferrer;
        private final int minSampleSize;
        private final Deque<BatchStatistics> recentStatistics =
                new ArrayDeque<>(MAX_STATISTICS_WINDOWS);
        private BatchStatistics pendingStatistics;
        private boolean statisticsChanged;
        private Map<String, ShreddingSchema> layouts = Collections.emptyMap();

        private TableState(
                ColumnState[] columns, ShreddingSchemaInferrer inferrer, int minSampleSize) {
            this.columns = columns;
            this.inferrer = inferrer;
            this.minSampleSize = minSampleSize;
            this.pendingStatistics = newBatchStatistics();
        }

        BatchStatistics newBatchStatistics() {
            return new BatchStatistics(columns);
        }

        /** Merges the statistics of a batch that no longer accepts rows. */
        synchronized void merge(BatchStatistics batch) {
            pendingStatistics.merge(batch);
            if (pendingStatistics.getTotalRecords() < minSampleSize) {
                return;
            }
            // Small batches form one window together; retaining only four individual batches
            // could otherwise prevent low-throughput writers from ever reaching minSampleSize.
            recentStatistics.addLast(pendingStatistics);
            if (recentStatistics.size() > MAX_STATISTICS_WINDOWS) {
                recentStatistics.removeFirst();
            }
            pendingStatistics = newBatchStatistics();
            statisticsChanged = true;
        }

        /** Returns an immutable layout inferred from the most recent complete sample windows. */
        synchronized Map<String, ShreddingSchema> schemaForNextBatch() {
            if (!statisticsChanged) {
                return layouts;
            }
            BatchStatistics combined = newBatchStatistics();
            for (BatchStatistics window : recentStatistics) {
                combined.merge(window);
            }
            long sampleSize = combined.getTotalRecords();
            BatchStatistics recent = recentStatistics.getLast();
            Map<String, ShreddingSchema> next = new HashMap<>();
            for (int i = 0; i < columns.length; i++) {
                ShreddingSchema schema =
                        inferrer.inferWithRecentWindow(
                                columns[i].name,
                                combined.collectors[i].getStatistics(),
                                sampleSize,
                                recent.collectors[i].getStatistics(),
                                recent.getTotalRecords());
                if (!schema.getFields().isEmpty()) {
                    next.put(columns[i].name, schema);
                }
            }
            if (!next.equals(layouts)) {
                layouts = Collections.unmodifiableMap(next);
            }
            statisticsChanged = false;
            return layouts;
        }
    }

    /** Collectors for a batch or an aggregate, with access serialized by their owner. */
    @NotThreadSafe
    static final class BatchStatistics {
        private final ColumnState[] columns;
        private final VariantStatisticsCollector[] collectors;

        private BatchStatistics(ColumnState[] columns) {
            this.columns = columns;
            this.collectors = new VariantStatisticsCollector[columns.length];
            for (int i = 0; i < collectors.length; i++) {
                collectors[i] = new VariantStatisticsCollector();
            }
        }

        void observe(InternalRow row) {
            for (int i = 0; i < columns.length; i++) {
                int index = columns[i].index;
                collectors[i].collect(row.isNullAt(index) ? null : row.getVariant(index));
            }
        }

        private void merge(BatchStatistics other) {
            for (int i = 0; i < collectors.length; i++) {
                collectors[i].merge(other.collectors[i]);
            }
        }

        private long getTotalRecords() {
            return collectors[0].getTotalRecords();
        }
    }

    private static final class ColumnState {
        private final int index;
        private final String name;

        private ColumnState(int index, String name) {
            this.index = index;
            this.name = name;
        }
    }
}
