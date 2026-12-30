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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.iceberg.utils.IcebergPartitionSpecUtils;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.types.Tuple2;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.ExpressionVisitors;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Iceberg split planner. */
public class IcebergSplitPlanner implements Planner<IcebergSplit> {

    private final Configuration icebergConfig;
    private final TablePath tablePath;
    private final long snapshotId;
    private final @Nullable Expression filter;

    public IcebergSplitPlanner(
            Configuration icebergConfig, TablePath tablePath, long snapshotId, Expression filter) {
        this.icebergConfig = icebergConfig;
        this.tablePath = tablePath;
        this.snapshotId = snapshotId;
        this.filter = filter;
    }

    @Override
    public List<IcebergSplit> plan() throws IOException {
        List<IcebergSplit> splits = new ArrayList<>();
        Catalog catalog = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
        Table table = catalog.loadTable(toIceberg(tablePath));
        TableScan tableScan = table.newScan().useSnapshot(snapshotId);
        if (filter != null) {
            Expression snapshotFilter =
                    removeMissingColumns(filter, table.schema(), tableScan.schema());
            Set<String> filterColumns = referencedColumns(snapshotFilter);
            if (!filterColumns.isEmpty()) {
                tableScan = tableScan.includeColumnStats(filterColumns);
            }
            tableScan = tableScan.filter(snapshotFilter);
        }
        try (CloseableIterable<FileScanTask> tasks = tableScan.planFiles()) {
            tasks.forEach(task -> splits.add(toSplit(task)));
        }
        return splits;
    }

    /**
     * Removes the conditions on columns added after the snapshot, because Iceberg can't evaluate
     * them. This only prunes fewer files, since the engine filters the rows again.
     */
    private static Expression removeMissingColumns(
            Expression expression, Schema currentSchema, Schema snapshotSchema) {
        if (snapshotSchema.schemaId() == currentSchema.schemaId()) {
            return expression;
        }
        List<Integer> snapshotColumnIds = new ArrayList<>();
        for (Types.NestedField column : currentSchema.columns()) {
            // Iceberg 1.10 rejects the IDs of ROW, ARRAY and MAP columns.
            if (column.type().isPrimitiveType()
                    && column.name().equals(snapshotSchema.findColumnName(column.fieldId()))) {
                snapshotColumnIds.add(column.fieldId());
            }
        }
        return ExpressionUtil.extractByIdInclusive(
                expression,
                currentSchema,
                true,
                snapshotColumnIds.stream().mapToInt(Integer::intValue).toArray());
    }

    @VisibleForTesting
    Set<String> referencedColumns(Expression expression) {
        return ExpressionVisitors.visit(
                expression,
                new ExpressionVisitors.ExpressionVisitor<Set<String>>() {
                    @Override
                    public Set<String> alwaysTrue() {
                        return Collections.emptySet();
                    }

                    @Override
                    public Set<String> alwaysFalse() {
                        return Collections.emptySet();
                    }

                    @Override
                    public Set<String> not(Set<String> result) {
                        return result;
                    }

                    @Override
                    public Set<String> and(Set<String> leftResult, Set<String> rightResult) {
                        return union(leftResult, rightResult);
                    }

                    @Override
                    public Set<String> or(Set<String> leftResult, Set<String> rightResult) {
                        return union(leftResult, rightResult);
                    }

                    @Override
                    public <T> Set<String> predicate(BoundPredicate<T> pred) {
                        return Collections.singleton(pred.ref().name());
                    }

                    @Override
                    public <T> Set<String> predicate(UnboundPredicate<T> pred) {
                        return Collections.singleton(pred.ref().name());
                    }
                });
    }

    private Set<String> union(Set<String> left, Set<String> right) {
        Set<String> result = new LinkedHashSet<>(left);
        result.addAll(right);
        return result;
    }

    static IcebergSplit toSplit(FileScanTask task) {
        Tuple2<List<String>, Integer> bucket = partitionAndBucket(task.spec(), task.partition());
        return new IcebergSplit(task, bucket.f1, bucket.f0);
    }

    static Tuple2<List<String>, Integer> partitionAndBucket(PartitionSpec spec, StructLike values) {
        List<PartitionField> fields = spec.fields();
        int count = fields.size();
        int bucket = -1;
        if (count > 0) {
            PartitionField last = fields.get(count - 1);
            if (IcebergPartitionSpecUtils.isBucketTransform(last)) {
                bucket = values.get(count - 1, Integer.class);
                count--;
            } else if (IcebergPartitionSpecUtils.isFlussBucketField(spec.schema(), last)) {
                // Legacy identity(__bucket) is not a physical bucket transform.
                count--;
            }
        }
        // Fluss currently supports only string partition keys for Iceberg tables.
        List<String> partition = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            partition.add(values.get(i, String.class));
        }
        return Tuple2.of(partition, bucket);
    }
}
