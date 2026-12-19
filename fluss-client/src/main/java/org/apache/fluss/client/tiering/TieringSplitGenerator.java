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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.initializer.BucketOffsetsRetrieverImpl;
import org.apache.fluss.client.initializer.OffsetsInitializer.BucketOffsetsRetriever;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LakeTableSnapshotNotExistException;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.ParallelLogTieringFactory;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbListOffsetsRespForBucket;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.utils.ExceptionUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.utils.ArrayUtils.EMPTY_LONG_ARRAY;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkState;

/** A generator for lake splits. */
public class TieringSplitGenerator {

    private static final Logger LOG = LoggerFactory.getLogger(TieringSplitGenerator.class);

    private final Admin flussAdmin;
    @Nullable private final LakeTieringFactory<?, ?> lakeTieringFactory;
    @Nullable private final Integer segmentsPerSplit;
    private final FetchLogReadPreference readPreference;

    /** Creates a generator that keeps buckets whole. */
    public TieringSplitGenerator(Admin flussAdmin) {
        this(flussAdmin, null, null, FetchLogReadPreference.LOCAL_FIRST);
    }

    /** Groups consecutive WAL segments for tables with a parallel lake writer. */
    public TieringSplitGenerator(
            Admin flussAdmin,
            @Nullable LakeTieringFactory<?, ?> lakeTieringFactory,
            @Nullable Integer segmentsPerSplit,
            FetchLogReadPreference readPreference) {
        this.flussAdmin = flussAdmin;
        this.lakeTieringFactory = lakeTieringFactory;
        this.segmentsPerSplit = segmentsPerSplit;
        this.readPreference = readPreference;
    }

    public List<TieringSplit> generateTableSplits(TableInfo tableInfo) throws Exception {
        List<PartitionInfo> partitionInfos =
                tableInfo.isPartitioned()
                        ? flussAdmin.listPartitionInfos(tableInfo.getTablePath(), true).get()
                        : Collections.emptyList();
        return generateTableSplits(tableInfo, partitionInfos);
    }

    /**
     * Generates splits using the supplied partition metadata, including historical partitions.
     * Callers can reuse this metadata to initialize writers for the same tiering round. For
     * non-partitioned tables, pass an empty list.
     */
    public List<TieringSplit> generateTableSplits(
            TableInfo tableInfo, List<PartitionInfo> partitionInfos) throws Exception {
        TablePath tablePath = tableInfo.getTablePath();
        BucketOffsetsRetriever bucketOffsetsRetriever =
                new BucketOffsetsRetrieverImpl(flussAdmin, tablePath);
        Map<TableBucket, Long> committedOffsets;
        try {
            LakeSnapshot lakeSnapshotInfo = flussAdmin.getLatestLakeSnapshot(tablePath).get();
            committedOffsets = lakeSnapshotInfo.getTableBucketsOffset();
            LOG.info(
                    "Last committed lake table snapshot: snapshotId={}, numBucketOffsets={}",
                    lakeSnapshotInfo.getSnapshotId(),
                    committedOffsets.size());
            LOG.debug("Last committed lake table snapshot detail: {}", lakeSnapshotInfo);
        } catch (Exception e) {
            Throwable t = ExceptionUtils.stripExecutionException(e);
            if (t instanceof LakeTableSnapshotNotExistException) {
                committedOffsets = Collections.emptyMap();
            } else {
                throw new FlussRuntimeException(
                        String.format("Failed to get table snapshot for table %s", tablePath), t);
            }
        }
        boolean splitBySegment =
                segmentsPerSplit != null
                        && flussAdmin instanceof FlussAdmin
                        && !tableInfo.hasPrimaryKey()
                        && !committedOffsets.isEmpty()
                        && lakeTieringFactory instanceof ParallelLogTieringFactory
                        && ((ParallelLogTieringFactory<?, ?>) lakeTieringFactory)
                                .supportsParallelLogSplits(tableInfo);
        if (!tableInfo.isPartitioned()) {
            return generateTableSplit(
                    tableInfo, null, bucketOffsetsRetriever, committedOffsets, splitBySegment);
        }
        List<TieringSplit> splits = new ArrayList<>();
        for (PartitionInfo partition : partitionInfos) {
            splits.addAll(
                    generateTableSplit(
                            tableInfo,
                            partition,
                            bucketOffsetsRetriever,
                            committedOffsets,
                            splitBySegment));
        }
        return splits;
    }

    private List<TieringSplit> generateTableSplit(
            TableInfo tableInfo,
            @Nullable PartitionInfo partition,
            BucketOffsetsRetriever bucketOffsetsRetriever,
            Map<TableBucket, Long> committedOffsets,
            boolean splitBySegment)
            throws Exception {
        Long partitionId = partition == null ? null : partition.getPartitionId();
        String partitionName = partition == null ? null : partition.getPartitionName();
        int numBuckets = PartitionInfo.bucketCountOrDefault(partition, tableInfo.getNumBuckets());
        boolean historicalPartition = HISTORICAL_PARTITION_VALUE.equals(partitionName);
        List<TieringSplit> splits = new ArrayList<>();
        List<Integer> buckets = IntStream.range(0, numBuckets).boxed().collect(Collectors.toList());
        if (splitBySegment && !historicalPartition) {
            Collection<PbListOffsetsRespForBucket> offsets =
                    ((FlussAdmin) flussAdmin)
                            .listOffsetsForTiering(
                                    tableInfo,
                                    partitionId,
                                    buckets,
                                    committedOffsets,
                                    readPreference)
                            .get();
            for (PbListOffsetsRespForBucket offset : offsets) {
                TableBucket bucket =
                        new TableBucket(tableInfo.getTableId(), partitionId, offset.getBucketId());
                addLogSplits(
                        splits,
                        tableInfo.getTablePath(),
                        partitionName,
                        bucket,
                        committedOffsets.getOrDefault(bucket, EARLIEST_OFFSET),
                        offset.getOffset(),
                        offset.getSplitOffsets(),
                        segmentsPerSplit);
            }
            return splits;
        }
        Map<Integer, Long> latestBucketsOffset =
                bucketOffsetsRetriever.latestOffsets(partitionName, buckets);
        KvSnapshots latestKvSnapshots = null;
        for (int bucket : buckets) {
            TableBucket tableBucket = new TableBucket(tableInfo.getTableId(), partitionId, bucket);
            Long lastCommittedBucketOffset = committedOffsets.get(tableBucket);
            long latestBucketOffset = latestBucketsOffset.get(bucket);
            if (tableInfo.hasPrimaryKey()) {
                // Historical partitions only tier retained WAL.
                if (latestKvSnapshots == null
                        && !historicalPartition
                        && latestBucketOffset > 0
                        && lastCommittedBucketOffset == null) {
                    latestKvSnapshots =
                            fetchLatestKvSnapshots(tableInfo.getTablePath(), partitionName);
                    checkState(latestKvSnapshots != null);
                }

                generateSplitForPrimaryKeyTableBucket(
                                tableInfo.getTablePath(),
                                tableBucket,
                                partitionName,
                                latestKvSnapshots,
                                lastCommittedBucketOffset,
                                latestBucketOffset)
                        .ifPresent(splits::add);
            } else {
                addLogSplits(
                        splits,
                        tableInfo.getTablePath(),
                        partitionName,
                        tableBucket,
                        lastCommittedBucketOffset == null
                                ? EARLIEST_OFFSET
                                : lastCommittedBucketOffset,
                        latestBucketOffset,
                        EMPTY_LONG_ARRAY,
                        null);
            }
        }
        return splits;
    }

    @VisibleForTesting
    static void addLogSplits(
            List<TieringSplit> splits,
            TablePath path,
            @Nullable String partition,
            TableBucket bucket,
            long start,
            long end,
            long[] cuts,
            @Nullable Integer segmentsPerSplit) {
        if (end <= 0 || end <= start) {
            return;
        }
        if (segmentsPerSplit == null || cuts.length < segmentsPerSplit) {
            splits.add(new TieringLogSplit(path, bucket, partition, start, end));
            return;
        }
        long from = start;
        for (int i = 1; i <= cuts.length / segmentsPerSplit; i++) {
            long cut = cuts[i * segmentsPerSplit - 1];
            splits.add(TieringLogSplit.range(path, bucket, partition, from, cut, start));
            from = cut;
        }
        splits.add(TieringLogSplit.range(path, bucket, partition, from, end, start));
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
            @Nullable KvSnapshots latestKvSnapshots,
            @Nullable Long lastCommittedBucketOffset,
            long latestBucketOffset) {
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
            if (latestKvSnapshots == null || !latestKvSnapshots.getSnapshotId(bucket).isPresent()) {
                // bucket with non snapshot, scan log from earliest to latest offset
                return Optional.of(
                        new TieringLogSplit(
                                tablePath,
                                tableBucket,
                                partitionName,
                                EARLIEST_OFFSET,
                                latestBucketOffset,
                                0));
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
                                0));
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
                                0));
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
}
