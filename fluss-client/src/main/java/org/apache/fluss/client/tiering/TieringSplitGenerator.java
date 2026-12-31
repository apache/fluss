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

package org.apache.fluss.client.tiering;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.initializer.BucketOffsetsRetrieverImpl;
import org.apache.fluss.client.initializer.OffsetsInitializer.BucketOffsetsRetriever;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.lakestorage.LakeCatalog;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.DataFileChanges;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SupportsDataFileChangeDetection;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.client.tiering.TieringSplit.NO_LAKE_SNAPSHOT_ID;
import static org.apache.fluss.client.tiering.TieringSplit.UNKNOWN_NUMBER_OF_SPLITS;
import static org.apache.fluss.client.tiering.TieringSplit.UNKNOWN_SPLIT_INDEX;
import static org.apache.fluss.client.tiering.TieringSplit.UNKNOWN_TIERING_ROUND_TIMESTAMP;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkState;

/** A generator for lake splits. */
public class TieringSplitGenerator {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSplitGenerator.class);

    private final Admin flussAdmin;

    public TieringSplitGenerator(Admin flussAdmin) {
        this.flussAdmin = flussAdmin;
    }

    public List<TieringSplit> generateTableSplits(TableInfo tableInfo) throws Exception {
        return generateTableSplits(tableInfo, partitions(tableInfo));
    }

    private List<PartitionInfo> partitions(TableInfo table) throws Exception {
        return table.isPartitioned()
                ? flussAdmin.listPartitionInfos(table.getTablePath(), true).get()
                : Collections.emptyList();
    }

    /**
     * Generates splits using the supplied partition metadata, including historical partitions.
     * Callers can reuse this metadata to initialize writers for the same tiering round. For
     * non-partitioned tables, pass an empty list.
     */
    public List<TieringSplit> generateTableSplits(
            TableInfo tableInfo, List<PartitionInfo> partitionInfos) throws Exception {
        return generateTableSplits(tableInfo, partitionInfos, latestSnapshot(tableInfo));
    }

    /**
     * Generates splits for a table with deletion vectors enabled, checking for lake snapshot
     * changes even when there are no new Fluss logs.
     */
    public List<TieringSplit> generateSplitsForDeletionVectorTable(
            TableInfo table, LakeCommitter<?, ?> committer, LakeStorage storage) throws Exception {
        LakeSnapshot snapshot = latestSnapshot(table);
        long baseLakeSnapshotId = snapshot == null ? NO_LAKE_SNAPSHOT_ID : snapshot.getSnapshotId();

        CommittedLakeSnapshot missing =
                committer.getMissingLakeSnapshot(snapshot == null ? null : baseLakeSnapshotId);
        if (missing != null) {
            // A previous Fluss write committed to the lake but was never registered in Fluss.
            // An empty split lets the committer register the existing offsets and position
            // index manifest without reindexing the files.
            return Collections.singletonList(
                    LakeFileChangeSplit.empty(
                            table, baseLakeSnapshotId, missing.getLakeSnapshotId()));
        }

        // The registered snapshot is the base of the position index. An external rewrite
        // since then may have moved rows, so update their positions before tiering new logs.
        if (snapshot != null) {
            long targetLakeSnapshotId = latestLakeSnapshotId(table, storage);
            if (targetLakeSnapshotId != baseLakeSnapshotId) {
                return planFileChangeSplits(
                        table,
                        snapshot,
                        targetLakeSnapshotId,
                        storage.createLakeSource(table.getLakeTablePath(), table.getTableConfig()));
            }
        }
        return generateTableSplits(table, partitions(table), snapshot);
    }

    private static long latestLakeSnapshotId(TableInfo table, LakeStorage storage)
            throws Exception {
        try (LakeCatalog catalog = storage.createLakeCatalog()) {
            return catalog.getLatestSnapshotId(table.getLakeTablePath())
                    .orElseThrow(
                            () ->
                                    new IllegalStateException(
                                            "Missing lake snapshot for " + table.getTablePath()));
        }
    }

    @SuppressWarnings("unchecked")
    private <Split extends LakeSplit> List<TieringSplit> planFileChangeSplits(
            TableInfo table,
            LakeSnapshot snapshot,
            long targetLakeSnapshotId,
            LakeSource<Split> source)
            throws Exception {
        checkState(
                source instanceof SupportsDataFileChangeDetection,
                "Lake source must implement SupportsDataFileChangeDetection.");
        long baseLakeSnapshotId = snapshot.getSnapshotId();
        DataFileChanges<Split> changes =
                ((SupportsDataFileChangeDetection<Split>) source)
                        .getDataFileChanges(baseLakeSnapshotId, targetLakeSnapshotId);
        if (changes != null) {
            checkState(
                    changes.getSnapshotId() == targetLakeSnapshotId,
                    "Expected file changes through snapshot %s.",
                    targetLakeSnapshotId);
            List<TieringSplit> splits =
                    splitByBucket(table, snapshot, changes, source.getSplitSerializer());
            if (!splits.isEmpty()) {
                return splits;
            }
        }
        // Register the target even if only delete files or dropped partitions changed.
        return Collections.singletonList(
                LakeFileChangeSplit.empty(table, baseLakeSnapshotId, targetLakeSnapshotId));
    }

    private <Split extends LakeSplit> List<TieringSplit> splitByBucket(
            TableInfo table,
            LakeSnapshot snapshot,
            DataFileChanges<Split> changes,
            SimpleVersionedSerializer<Split> serializer)
            throws Exception {
        // Lake file changes identify partitions by name. Resolve names to Fluss partition IDs
        // before serializing splits so we can skip files from dropped partitions.
        Map<String, PartitionInfo> partitionsByName =
                partitions(table).stream()
                        .collect(Collectors.toMap(PartitionInfo::getPartitionName, p -> p));

        // Start with removals so a bucket gets a split to update its position index even
        // when the rewrite leaves it with no replacement files.
        Map<TableBucket, BucketFiles> filesByBucket = new HashMap<>();
        Map<String, Map<Integer, List<String>>> removed = changes.getRemovedFiles();
        for (String partition : removed.keySet()) {
            for (Map.Entry<Integer, List<String>> entry : removed.get(partition).entrySet()) {
                TableBucket bucket =
                        resolveBucket(table, snapshot, partitionsByName, partition, entry.getKey());
                if (bucket != null) {
                    filesByBucket.put(bucket, new BucketFiles(partition, entry.getValue()));
                }
            }
        }
        for (Split split : changes.getAddedFileSplits()) {
            String partition = partitionName(split);
            TableBucket bucket =
                    resolveBucket(table, snapshot, partitionsByName, partition, split.bucket());
            if (bucket != null) {
                BucketFiles files =
                        filesByBucket.computeIfAbsent(
                                bucket,
                                ignored -> new BucketFiles(partition, Collections.emptyList()));
                files.added.add(serializer.serialize(split));
            }
        }

        List<TieringSplit> splits = new ArrayList<>(filesByBucket.size());
        for (Map.Entry<TableBucket, BucketFiles> entry : filesByBucket.entrySet()) {
            BucketFiles files = entry.getValue();
            splits.add(
                    LakeFileChangeSplit.forBucket(
                            table.getTablePath(),
                            entry.getKey(),
                            files.partitionName,
                            snapshot.getSnapshotId(),
                            changes.getSnapshotId(),
                            files.added,
                            files.removed));
        }
        return splits;
    }

    @Nullable
    private static String partitionName(LakeSplit split) {
        List<String> values = split.partition();
        return values == null || values.isEmpty()
                ? null
                : String.join(ResolvedPartitionSpec.PARTITION_SPEC_SEPARATOR, values);
    }

    private static final class BucketFiles {
        @Nullable private final String partitionName;
        private final List<byte[]> added = new ArrayList<>();
        private final List<String> removed;

        private BucketFiles(@Nullable String partitionName, List<String> removed) {
            this.partitionName = partitionName;
            this.removed = removed;
        }
    }

    @Nullable
    private static TableBucket resolveBucket(
            TableInfo table,
            LakeSnapshot snapshot,
            Map<String, PartitionInfo> partitionsByName,
            @Nullable String partitionName,
            int bucketId) {
        checkState(
                table.isPartitioned() == (partitionName != null),
                "Unknown partition %s for %s.",
                partitionName,
                table.getTablePath());

        Long partitionId = null;
        int bucketCount = table.getNumBuckets();
        if (partitionName != null) {
            PartitionInfo partition = partitionsByName.get(partitionName);
            if (partition == null) {
                // The lake can retain files after Fluss drops the partition.
                return null;
            }
            partitionId = partition.getPartitionId();
            bucketCount = partition.getBucketCount();
        }

        checkState(
                bucketId >= 0 && bucketId < bucketCount,
                "Invalid bucket %s for %s.",
                bucketId,
                table.getTablePath());
        TableBucket bucket = new TableBucket(table.getTableId(), partitionId, bucketId);
        // FIP-31 forbids reusing dropped partition names because their files stay in the lake.
        // A rewrite cannot introduce a new bucket into a live partition.
        checkState(
                snapshot.getTableBucketsOffset().containsKey(bucket),
                "Bucket %s did not exist at snapshot %s.",
                bucket,
                snapshot.getSnapshotId());
        return bucket;
    }

    @Nullable
    private LakeSnapshot latestSnapshot(TableInfo tableInfo) {
        try {
            LakeSnapshot lakeSnapshotInfo =
                    flussAdmin.getLatestLakeSnapshot(tableInfo.getTablePath()).get();
            LOG.info(
                    "Last committed lake table snapshot: snapshotId={}, numBucketOffsets={}",
                    lakeSnapshotInfo.getSnapshotId(),
                    lakeSnapshotInfo.getTableBucketsOffset().size());
            LOG.debug("Last committed lake table snapshot detail: {}", lakeSnapshotInfo);
            return lakeSnapshotInfo;
        } catch (Exception e) {
            if (ExceptionUtils.stripExecutionException(e)
                    instanceof LakeTableSnapshotNotExistException) {
                return null;
            }
            throw new FlussRuntimeException(
                    "Failed to get table snapshot for table " + tableInfo.getTablePath(),
                    ExceptionUtils.stripCompletionException(e));
        }
    }

    private List<TieringSplit> generateTableSplits(
            TableInfo tableInfo,
            List<PartitionInfo> partitionInfos,
            @Nullable LakeSnapshot lakeSnapshotInfo)
            throws Exception {
        final BucketOffsetsRetriever bucketOffsetsRetriever =
                new BucketOffsetsRetrieverImpl(flussAdmin, tableInfo.getTablePath());
        // partitioned table
        if (tableInfo.isPartitioned()) {
            Map<Long, String> partitionNameById =
                    partitionInfos.stream()
                            .collect(
                                    Collectors.toMap(
                                            PartitionInfo::getPartitionId,
                                            PartitionInfo::getPartitionName));
            Map<Long, Integer> bucketCountById =
                    partitionInfos.stream()
                            .collect(
                                    Collectors.toMap(
                                            PartitionInfo::getPartitionId,
                                            PartitionInfo::getBucketCount));

            return generatePartitionTableSplit(
                    tableInfo,
                    partitionNameById,
                    bucketCountById,
                    bucketOffsetsRetriever,
                    lakeSnapshotInfo);
        } else {
            // non-partitioned table
            return generateNonPartitionedTableSplit(
                    tableInfo, bucketOffsetsRetriever, lakeSnapshotInfo);
        }
    }

    /** Generates all splits for partitioned table. */
    private List<TieringSplit> generatePartitionTableSplit(
            TableInfo tableInfo,
            Map<Long, String> partitionNameById,
            Map<Long, Integer> bucketCountById,
            BucketOffsetsRetriever bucketOffsetsRetriever,
            @Nullable LakeSnapshot lakeSnapshotInfo) {
        List<TieringSplit> splits = new ArrayList<>();
        for (Map.Entry<Long, String> partitionNameByIdEntry : partitionNameById.entrySet()) {
            long partitionId = partitionNameByIdEntry.getKey();
            String partitionName = partitionNameByIdEntry.getValue();
            int partitionBucketCount = bucketCountById.get(partitionId);
            Map<Integer, Long> latestBucketsOffset =
                    bucketOffsetsRetriever.latestOffsets(
                            partitionName,
                            IntStream.range(0, partitionBucketCount)
                                    .boxed()
                                    .collect(Collectors.toList()));
            splits.addAll(
                    generateTableSplit(
                            tableInfo,
                            partitionId,
                            partitionName,
                            partitionBucketCount,
                            lakeSnapshotInfo,
                            latestBucketsOffset));
        }
        return splits;
    }

    /** Generates all splits for Non-partitioned table. */
    private List<TieringSplit> generateNonPartitionedTableSplit(
            TableInfo tableInfo,
            BucketOffsetsRetriever bucketOffsetsRetriever,
            @Nullable LakeSnapshot lakeSnapshotInfo) {
        Map<Integer, Long> latestBucketsOffset =
                bucketOffsetsRetriever.latestOffsets(
                        null,
                        IntStream.range(0, tableInfo.getNumBuckets())
                                .boxed()
                                .collect(Collectors.toList()));
        return generateTableSplit(
                tableInfo,
                null,
                null,
                tableInfo.getNumBuckets(),
                lakeSnapshotInfo,
                latestBucketsOffset);
    }

    private List<TieringSplit> generateTableSplit(
            TableInfo tableInfo,
            @Nullable Long partitionId,
            @Nullable String partitionName,
            int numBuckets,
            @Nullable LakeSnapshot lakeSnapshotInfo,
            Map<Integer, Long> latestBucketsOffset) {
        List<TieringSplit> splits = new ArrayList<>();
        long baseLakeSnapshotId =
                lakeSnapshotInfo != null ? lakeSnapshotInfo.getSnapshotId() : NO_LAKE_SNAPSHOT_ID;

        if (tableInfo.hasPrimaryKey()) {
            // it's primary key table
            // Historical partitions have no local KV snapshots and only tier retained WAL.
            boolean historicalPartition = HISTORICAL_PARTITION_VALUE.equals(partitionName);
            // TODO: read the KV snapshot of tables with deletion vectors too, see
            // https://github.com/apache/fluss/issues/5717.
            boolean deletionVectors = tableInfo.getTableConfig().isDeletionVectorsEnabled();
            KvSnapshots latestKvSnapshots =
                    new KvSnapshots(
                            tableInfo.getTableId(),
                            partitionId,
                            Collections.emptyMap(),
                            Collections.emptyMap());
            boolean kvSnapshotsFetched = false;
            for (int bucket = 0; bucket < numBuckets; bucket++) {
                TableBucket tableBucket =
                        new TableBucket(tableInfo.getTableId(), partitionId, bucket);
                Long lastCommittedBucketOffset =
                        lakeSnapshotInfo != null
                                ? lakeSnapshotInfo.getTableBucketsOffset().get(tableBucket)
                                : null;
                long latestBucketOffset = latestBucketsOffset.get(bucket);
                boolean needsKvSnapshot =
                        !historicalPartition
                                && !deletionVectors
                                && latestBucketOffset > 0
                                && lastCommittedBucketOffset == null;
                if (needsKvSnapshot && !kvSnapshotsFetched) {
                    latestKvSnapshots =
                            fetchLatestKvSnapshots(tableInfo.getTablePath(), partitionName);
                    checkState(latestKvSnapshots != null);
                    kvSnapshotsFetched = true;
                }

                generateSplitForPrimaryKeyTableBucket(
                                tableInfo.getTablePath(),
                                tableBucket,
                                partitionName,
                                latestKvSnapshots,
                                lastCommittedBucketOffset,
                                latestBucketOffset,
                                baseLakeSnapshotId)
                        .ifPresent(splits::add);
            }

        } else {
            // it's log table
            for (int bucket = 0; bucket < numBuckets; bucket++) {
                TableBucket tableBucket =
                        new TableBucket(tableInfo.getTableId(), partitionId, bucket);
                Long lastCommittedOffset =
                        lakeSnapshotInfo != null
                                ? lakeSnapshotInfo.getTableBucketsOffset().get(tableBucket)
                                : null;
                long latestBucketOffset = latestBucketsOffset.get(bucket);
                generateSplitForLogTableBucket(
                                tableInfo.getTablePath(),
                                tableBucket,
                                partitionName,
                                lastCommittedOffset,
                                latestBucketOffset,
                                baseLakeSnapshotId)
                        .ifPresent(splits::add);
            }
        }

        return splits;
    }

    private KvSnapshots fetchLatestKvSnapshots(
            TablePath tablePath, @Nullable String partitionName) {
        try {
            return (partitionName == null
                            ? flussAdmin.getLatestKvSnapshots(tablePath)
                            : flussAdmin.getLatestKvSnapshots(tablePath, partitionName))
                    .get();
        } catch (Exception e) {
            String errorMessage =
                    partitionName == null
                            ? String.format(
                                    "Failed to get KV snapshot metadata for table %s", tablePath)
                            : String.format(
                                    "Failed to get KV snapshot metadata for table %s and partition %s",
                                    tablePath, partitionName);
            throw new FlussRuntimeException(
                    errorMessage, ExceptionUtils.stripCompletionException(e));
        }
    }

    private Optional<TieringSplit> generateSplitForPrimaryKeyTableBucket(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            KvSnapshots latestKvSnapshots,
            @Nullable Long lastCommittedBucketOffset,
            long latestBucketOffset,
            long baseLakeSnapshotId) {
        if (latestBucketOffset <= 0) {
            LOG.debug(
                    "The latestBucketOffset {} is equals or less than 0, skip generating split for bucket {}",
                    latestBucketOffset,
                    tableBucket);
            return Optional.empty();
        }

        // the bucket is never been tiered, read kv snapshot is more efficient
        if (lastCommittedBucketOffset == null) {
            int bucket = tableBucket.getBucket();
            if (!latestKvSnapshots.getSnapshotId(bucket).isPresent()) {
                // bucket with non snapshot, scan log from earliest to latest offset
                return Optional.of(
                        new TieringLogSplit(
                                tablePath,
                                tableBucket,
                                partitionName,
                                EARLIEST_OFFSET,
                                latestBucketOffset,
                                0,
                                false,
                                UNKNOWN_SPLIT_INDEX,
                                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                                baseLakeSnapshotId));
            } else {
                // bucket with snapshot, read kv to latest snapshotId + latestOffsetOfSnapshot
                checkState(latestKvSnapshots.getLogOffset(bucket).isPresent());
                return Optional.of(
                        new TieringSnapshotSplit(
                                tablePath,
                                tableBucket,
                                partitionName,
                                latestKvSnapshots.getSnapshotId(bucket).getAsLong(),
                                latestKvSnapshots.getLogOffset(bucket).getAsLong(),
                                0,
                                false,
                                UNKNOWN_SPLIT_INDEX,
                                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                                baseLakeSnapshotId));
            }
        } else {
            // the bucket has been tiered, read bounded log
            if (lastCommittedBucketOffset < latestBucketOffset) {
                return Optional.of(
                        new TieringLogSplit(
                                tablePath,
                                tableBucket,
                                partitionName,
                                lastCommittedBucketOffset,
                                latestBucketOffset,
                                0,
                                false,
                                UNKNOWN_SPLIT_INDEX,
                                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                                baseLakeSnapshotId));
            } else {
                LOG.debug(
                        "The lastCommittedBucketOffset {} is equals or bigger than latestBucketOffset {}, skip generating split for bucket {}",
                        lastCommittedBucketOffset,
                        latestBucketOffset,
                        tableBucket);
                return Optional.empty();
            }
        }
    }

    private Optional<TieringSplit> generateSplitForLogTableBucket(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partitionName,
            @Nullable Long lastCommittedBucketOffset,
            long latestBucketOffset,
            long baseLakeSnapshotId) {
        if (latestBucketOffset <= 0) {
            LOG.debug(
                    "The latestBucketOffset {} is equals or less than 0, skip generating split for bucket {}",
                    latestBucketOffset,
                    tableBucket);
            return Optional.empty();
        }

        // the bucket is never been tiered
        if (lastCommittedBucketOffset == null) {
            // the bucket is never been tiered, scan fluss log from the earliest offset
            return Optional.of(
                    new TieringLogSplit(
                            tablePath,
                            tableBucket,
                            partitionName,
                            EARLIEST_OFFSET,
                            latestBucketOffset,
                            UNKNOWN_NUMBER_OF_SPLITS,
                            false,
                            UNKNOWN_SPLIT_INDEX,
                            UNKNOWN_TIERING_ROUND_TIMESTAMP,
                            baseLakeSnapshotId));
        } else {
            // the bucket has been tiered, scan remain fluss log
            if (lastCommittedBucketOffset < latestBucketOffset) {
                return Optional.of(
                        new TieringLogSplit(
                                tablePath,
                                tableBucket,
                                partitionName,
                                lastCommittedBucketOffset,
                                latestBucketOffset,
                                UNKNOWN_NUMBER_OF_SPLITS,
                                false,
                                UNKNOWN_SPLIT_INDEX,
                                UNKNOWN_TIERING_ROUND_TIMESTAMP,
                                baseLakeSnapshotId));
            }
        }
        LOG.debug(
                "The lastCommittedBucketOffset {} is equals or bigger than latestBucketOffset {}, skip generating split for bucket {}",
                lastCommittedBucketOffset,
                latestBucketOffset,
                tableBucket);
        return Optional.empty();
    }
}
