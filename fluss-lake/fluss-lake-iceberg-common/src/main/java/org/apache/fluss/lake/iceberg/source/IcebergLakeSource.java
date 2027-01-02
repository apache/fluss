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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.iceberg.tiering.IcebergPartitionSpecValidator;
import org.apache.fluss.lake.iceberg.utils.FlussToIcebergPredicateConverter;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.DataFileChanges;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.SupportsDataFileChangeDetection;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.utils.ArrayUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.types.Tuple2;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.StructLikeMap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Iceberg lake source. */
public class IcebergLakeSource
        implements LakeSource<IcebergSplit>, SupportsDataFileChangeDetection<IcebergSplit> {
    private static final long serialVersionUID = 1L;
    private final Configuration icebergConfig;
    private final TablePath tablePath;
    private @Nullable int[][] project;
    private @Nullable Expression filter;

    public IcebergLakeSource(Configuration icebergConfig, TablePath tablePath) {
        this.icebergConfig = icebergConfig;
        this.tablePath = tablePath;
    }

    private IcebergLakeSource(IcebergLakeSource source) {
        this.icebergConfig = new Configuration(source.icebergConfig);
        this.tablePath = source.tablePath;
        this.project = ArrayUtils.deepCopy(source.project);
        this.filter = source.filter;
    }

    @Override
    public IcebergLakeSource copy() {
        return new IcebergLakeSource(this);
    }

    @Override
    public void withProject(int[][] project) {
        this.project = ArrayUtils.deepCopy(project);
    }

    @Override
    public void withLimit(int limit) {
        throw new UnsupportedOperationException("Not impl.");
    }

    @Override
    public FilterPushDownResult withFilters(List<Predicate> predicates) {
        if (predicates.isEmpty()) {
            filter = null;
            return FilterPushDownResult.of(Collections.emptyList(), Collections.emptyList());
        }

        List<Predicate> unConsumedPredicates = new ArrayList<>();
        List<Predicate> consumedPredicates = new ArrayList<>();
        List<Expression> converted = new ArrayList<>();
        Schema schema = getSchema(tablePath);
        for (Predicate predicate : predicates) {
            Optional<Expression> optPredicate =
                    FlussToIcebergPredicateConverter.convert(schema, predicate);
            if (optPredicate.isPresent()) {
                consumedPredicates.add(predicate);
                converted.add(optPredicate.get());
            } else {
                unConsumedPredicates.add(predicate);
            }
        }
        filter = converted.stream().reduce(Expressions::and).orElse(null);
        return FilterPushDownResult.of(consumedPredicates, unConsumedPredicates);
    }

    @Override
    public Planner<IcebergSplit> createPlanner(PlannerContext context) throws IOException {
        return new IcebergSplitPlanner(icebergConfig, tablePath, context.snapshotId(), filter);
    }

    @Override
    public RecordReader createRecordReader(ReaderContext<IcebergSplit> context) throws IOException {
        Catalog catalog = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
        try {
            Table table = catalog.loadTable(toIceberg(tablePath));
            return new IcebergRecordReader(context.lakeSplit().fileScanTasks(), table, project) {
                @Override
                public void close() {
                    closeCatalog(catalog);
                }
            };
        } catch (RuntimeException e) {
            closeCatalog(catalog);
            throw e;
        }
    }

    @Override
    public SimpleVersionedSerializer<IcebergSplit> getSplitSerializer() {
        return new IcebergSplitSerializer();
    }

    @Override
    @Nullable
    public DataFileChanges<IcebergSplit> getDataFileChanges(long from, @Nullable Long to)
            throws IOException {
        if (from == EMPTY_LAKE || Long.valueOf(from).equals(to)) {
            return null;
        }
        Catalog catalog = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
        try {
            Table table = catalog.loadTable(toIceberg(tablePath));
            Snapshot target = to == null ? table.currentSnapshot() : table.snapshot(to);
            if (target == null) {
                String requested = to == null ? "current snapshot" : "snapshot " + to;
                throw new TableNoLongerTierableException(
                        "Missing Iceberg " + requested + " for " + tablePath, from);
            }

            // A null 'to' resolves to the current snapshot, which may still be the base.
            long targetId = target.snapshotId();
            if (targetId == from) {
                return null;
            }

            // If registration fails after moving the tag, the base snapshot may expire.
            // For S -> R1 -> R2 we only need R1 and R2 to compute the changes since S.
            // Check that the parent chain reaches S's ID without loading S itself.
            if (!SnapshotUtil.isParentAncestorOf(table, targetId, from)) {
                throw new TableNoLongerTierableException(
                        "Missing Iceberg history from " + from + " to " + targetId, from);
            }

            DataFileSet addedFiles = DataFileSet.create();
            DataFileSet removedFiles = DataFileSet.create();
            // Iceberg visits snapshots newest first. For A -> B -> C, we see B removed
            // before we see it added. Only A and C differ between the two snapshots.
            for (Snapshot snapshot : SnapshotUtil.ancestorsBetween(table, targetId, from)) {
                for (DataFile added : snapshot.addedDataFiles(table.io())) {
                    if (removedFiles.remove(added)) {
                        continue;
                    }
                    addedFiles.add(added);
                }
                for (DataFile removed : snapshot.removedDataFiles(table.io())) {
                    if (addedFiles.remove(removed)) {
                        // The same path was added back in a later snapshot.
                        continue;
                    }
                    removedFiles.add(removed);
                }
            }
            if (removedFiles.isEmpty()) {
                return null;
            }

            return new DataFileChanges<>(
                    targetId,
                    getSplitsForDataFiles(table, from, targetId, addedFiles),
                    groupRemovedFiles(table, removedFiles));
        } finally {
            closeCatalog(catalog);
        }
    }

    // The position index assumes that live file names are unique within each partition and bucket.
    private static Map<String, Map<Integer, List<String>>> groupRemovedFiles(
            Table table, DataFileSet removedFiles) {
        Map<String, Map<Integer, List<String>>> removed = new HashMap<>();
        for (DataFile file : removedFiles) {
            Tuple2<List<String>, Integer> bucket =
                    IcebergSplitPlanner.partitionAndBucket(
                            table.specs().get(file.specId()), file.partition());
            String partition =
                    bucket.f0.isEmpty()
                            ? null
                            : String.join(
                                    ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR, bucket.f0);
            removed.computeIfAbsent(partition, ignored -> new HashMap<>())
                    .computeIfAbsent(bucket.f1, ignored -> new ArrayList<>())
                    .add(new FsPath(file.location()).getName());
        }
        return removed;
    }

    /**
     * Returns splits for the specified data files as of snapshot {@code to}.
     *
     * <p>A rewrite can replace both data and delete files. A {@link DataFile} alone does not
     * identify which deletes apply. We let Iceberg plan the target snapshot to populate {@link
     * FileScanTask#deletes()} so the position index skips deleted rows.
     */
    private static List<IcebergSplit> getSplitsForDataFiles(
            Table table, long from, long to, DataFileSet dataFiles) throws IOException {
        if (dataFiles.isEmpty()) {
            return Collections.emptyList();
        }
        // The Iceberg partition tuple includes the bucket ID for primary-key tables.
        StructLikeMap<Set<String>> fileNamesByPartitionAndBucket =
                StructLikeMap.create(table.spec().partitionType());
        List<IcebergSplit> splits = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(to).planFiles()) {
            for (FileScanTask task : tasks) {
                boolean added = dataFiles.contains(task.file());
                if (!IcebergPartitionSpecValidator.compatibleWith(task.spec(), table.spec())) {
                    if (!added) {
                        continue;
                    }
                    throw new TableNoLongerTierableException(
                            "Incompatible partition spec for " + task.file().location(), from);
                }

                // A new file can share a name with an unchanged file in the same bucket.
                Set<String> fileNames =
                        fileNamesByPartitionAndBucket.computeIfAbsent(
                                task.partition(), () -> new HashSet<>());
                String fileName = IcebergSplit.getFileName(task);
                if (!fileNames.add(fileName)) {
                    throw new TableNoLongerTierableException(
                            "Ambiguous data file " + fileName + " in snapshot " + to, from);
                }

                if (added) {
                    splits.add(IcebergSplitPlanner.toSplit(task));
                }
            }
        }
        return splits;
    }

    private static void closeCatalog(Catalog catalog) {
        if (catalog instanceof AutoCloseable) {
            IOUtils.closeQuietly((AutoCloseable) catalog, "iceberg-source");
        }
    }

    private Schema getSchema(TablePath tablePath) {
        Catalog catalog = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
        return catalog.loadTable(toIceberg(tablePath)).schema();
    }
}
