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
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.PbBucketOffset;
import org.apache.fluss.rpc.messages.PbCommitLakeTableSnapshotRespForTable;
import org.apache.fluss.rpc.messages.PbLakeTableOffsetForBucket;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotInfo;
import org.apache.fluss.rpc.messages.PbLakeTableSnapshotMetadata;
import org.apache.fluss.rpc.messages.PbPrepareLakeTableRespForTable;
import org.apache.fluss.rpc.messages.PbTableOffsets;
import org.apache.fluss.rpc.messages.PrepareLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.PrepareLakeTableSnapshotResponse;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.ExceptionUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Committer to commit lake table snapshots to Fluss cluster.
 *
 * <p>This committer implements a two-phase commit protocol to record lake table snapshot
 * information in Fluss:
 *
 * <ul>
 *   <li><b>Prepare phase</b> ({@link #prepareLakeSnapshot}): Sends log end offsets to the Fluss
 *       cluster, which merges them with the previous log end offsets and stores the merged snapshot
 *       data in a file. Returns the file path where the snapshot metadata is stored.
 *   <li><b>Commit phase</b> ({@link #commit}): Sends the lake snapshot metadata (including snapshot
 *       ID and file paths) to the coordinator to finalize the commit. Also includes log end offsets
 *       and max tiered timestamps for metrics reporting to tablet servers.
 * </ul>
 */
public class FlussTableLakeSnapshotCommitter implements AutoCloseable {

    private final Configuration flussConf;

    private CoordinatorGateway coordinatorGateway;
    private RpcClient rpcClient;

    public FlussTableLakeSnapshotCommitter(Configuration flussConf) {
        this.flussConf = flussConf;
    }

    public void open() {
        // init coordinator gateway
        String clientId = flussConf.getString(ConfigOptions.CLIENT_ID);
        MetricRegistry metricRegistry = MetricRegistry.create(flussConf, null);
        // don't care about metrics, but pass a ClientMetricGroup to make compiler happy
        rpcClient = RpcClient.create(flussConf, new ClientMetricGroup(metricRegistry, clientId));
        MetadataUpdater metadataUpdater = new MetadataUpdater(flussConf, rpcClient);
        this.coordinatorGateway =
                GatewayClientProxy.createGatewayProxy(
                        metadataUpdater::getCoordinatorServer, rpcClient, CoordinatorGateway.class);
    }

    /**
     * Registers a readable lake snapshot with its complete Fluss log offsets. Pass an empty map
     * when the snapshot has no Fluss log offsets; previous offsets are not inherited.
     */
    public void commitLakeSnapshot(
            long tableId, TablePath tablePath, long snapshotId, Map<TableBucket, Long> offsets)
            throws IOException {
        String offsetsPath = prepareLakeSnapshot(tableId, tablePath, offsets, true);
        commit(
                tableId,
                tablePath,
                LakeCommitResult.committedIsReadable(snapshotId),
                offsetsPath,
                offsets,
                Collections.emptyMap());
    }

    @VisibleForTesting
    public String prepareLakeSnapshot(
            long tableId, TablePath tablePath, Map<TableBucket, Long> logEndOffsets)
            throws IOException {
        return prepareLakeSnapshot(tableId, tablePath, logEndOffsets, false);
    }

    /**
     * Prepares a complete offset map for the readable snapshot without inheriting newer offsets.
     */
    private String prepareReadableSnapshotOffsets(
            long tableId, TablePath tablePath, Map<TableBucket, Long> snapshotOffsets)
            throws IOException {
        return prepareLakeSnapshot(tableId, tablePath, snapshotOffsets, true);
    }

    private String prepareLakeSnapshot(
            long tableId,
            TablePath tablePath,
            Map<TableBucket, Long> logEndOffsets,
            boolean ignorePreviousOffsets)
            throws IOException {
        PbPrepareLakeTableRespForTable prepareResp;
        try {
            PrepareLakeTableSnapshotRequest prepareLakeTableSnapshotRequest =
                    toPrepareLakeTableSnapshotRequest(tableId, tablePath, logEndOffsets);
            prepareLakeTableSnapshotRequest.setIgnorePreviousTableOffsets(ignorePreviousOffsets);
            PrepareLakeTableSnapshotResponse prepareLakeTableSnapshotResponse =
                    coordinatorGateway
                            .prepareLakeTableSnapshot(prepareLakeTableSnapshotRequest)
                            .get();
            List<PbPrepareLakeTableRespForTable> pbPrepareLakeTableRespForTables =
                    prepareLakeTableSnapshotResponse.getPrepareLakeTableRespsList();
            checkState(pbPrepareLakeTableRespForTables.size() == 1);
            prepareResp = pbPrepareLakeTableRespForTables.get(0);
            checkState(
                    prepareResp.getTableId() == tableId,
                    "TableId does not match, table id in request is %s, but got %s in response.",
                    tableId,
                    prepareResp.getTableId());
            if (prepareResp.hasErrorCode()) {
                throw ApiError.fromErrorMessage(prepareResp).exception();
            } else {
                return checkNotNull(prepareResp).getLakeTableOffsetsPath();
            }
        } catch (Exception e) {
            throw new IOException(
                    String.format(
                            "Fail to prepare commit table lake snapshot for %s to Fluss.",
                            tablePath),
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    public void commit(
            long tableId,
            TablePath tablePath,
            LakeCommitResult lakeCommitResult,
            String lakeBucketTieredOffsetsPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps)
            throws IOException {
        Long earliestSnapshotIDToKeep = lakeCommitResult.getEarliestSnapshotIDToKeep();
        if (lakeCommitResult.committedIsReadable()) {
            // The committed snapshot is fully readable, so both views use its tiered offset file.
            commit(
                    tableId,
                    lakeCommitResult.getCommittedSnapshotId(),
                    lakeBucketTieredOffsetsPath,
                    lakeBucketTieredOffsetsPath,
                    null,
                    logEndOffsets,
                    logMaxTieredTimestamps,
                    earliestSnapshotIDToKeep);
        } else {
            LakeCommitResult.ReadableSnapshot readableSnapshot =
                    lakeCommitResult.getReadableSnapshot();
            if (readableSnapshot == null) {
                // Readable offsets are unknown; register the committed snapshot as tiered-only.
                commit(
                        tableId,
                        lakeCommitResult.getCommittedSnapshotId(),
                        lakeBucketTieredOffsetsPath,
                        null,
                        null,
                        logEndOffsets,
                        logMaxTieredTimestamps,
                        earliestSnapshotIDToKeep);
            } else {
                // The readable snapshot can be this commit's snapshot or an older one.
                boolean readableIsCommitted =
                        readableSnapshot.getReadableSnapshotId()
                                == lakeCommitResult.getCommittedSnapshotId();
                // The current tiered file can serve as the readable file only when the snapshot
                // IDs and offset maps both match.
                String readableSnapshotReadableOffsetsPath =
                        readableIsCommitted
                                        && readableSnapshot
                                                .getReadableLogEndOffsets()
                                                .equals(readableSnapshot.getTieredLogEndOffsets())
                                ? lakeBucketTieredOffsetsPath
                                : prepareReadableSnapshotOffsets(
                                        tableId,
                                        tablePath,
                                        readableSnapshot.getReadableLogEndOffsets());
                // An older readable snapshot needs its own tiered offsets. It must not inherit
                // offsets from the newer committed snapshot.
                String readableSnapshotTieredOffsetsPath =
                        readableIsCommitted
                                ? lakeBucketTieredOffsetsPath
                                : prepareReadableSnapshotOffsets(
                                        tableId,
                                        tablePath,
                                        readableSnapshot.getTieredLogEndOffsets());
                // Register the readable snapshot. When it is also the committed snapshot, this
                // call includes the current log offsets and timestamps.
                commit(
                        tableId,
                        readableSnapshot.getReadableSnapshotId(),
                        readableSnapshotTieredOffsetsPath,
                        readableSnapshotReadableOffsetsPath,
                        null,
                        readableIsCommitted ? logEndOffsets : Collections.emptyMap(),
                        readableIsCommitted ? logMaxTieredTimestamps : Collections.emptyMap(),
                        earliestSnapshotIDToKeep);

                // Only an older readable snapshot leaves the new committed snapshot unregistered.
                // Register that new snapshot separately with tiered offsets only.
                if (!readableIsCommitted) {
                    commit(
                            tableId,
                            lakeCommitResult.getCommittedSnapshotId(),
                            lakeBucketTieredOffsetsPath,
                            null,
                            null,
                            logEndOffsets,
                            logMaxTieredTimestamps,
                            earliestSnapshotIDToKeep);
                }
            }
        }
    }

    /**
     * Registers a lake snapshot and its bucket offsets in Fluss.
     *
     * @param tableId the Fluss table ID
     * @param snapshotId the lake snapshot ID
     * @param lakeBucketTieredOffsetsPath the file containing tiered bucket offsets
     * @param readableLakeBucketTieredOffsetsPath the file containing readable bucket offsets, or
     *     {@code null} if the snapshot is not readable
     * @param positionIndexDeltaManifestPath the position index delta manifest, or {@code null} for
     *     snapshots without a position index
     * @param logEndOffsets the tiered log end offsets used for metrics reporting
     * @param logMaxTieredTimestamps the maximum tiered timestamps used for metrics reporting
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to retain; {@code null} retains only
     *     the latest snapshot, and {@link LakeCommitResult#KEEP_ALL_PREVIOUS} retains all previous
     *     snapshots
     * @throws IOException if the snapshot cannot be committed to Fluss
     */
    public void commit(
            long tableId,
            long snapshotId,
            String lakeBucketTieredOffsetsPath,
            @Nullable String readableLakeBucketTieredOffsetsPath,
            @Nullable String positionIndexDeltaManifestPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            @Nullable Long earliestSnapshotIDToKeep)
            throws IOException {
        try {
            CommitLakeTableSnapshotRequest request =
                    toCommitLakeTableSnapshotRequest(
                            tableId,
                            snapshotId,
                            lakeBucketTieredOffsetsPath,
                            readableLakeBucketTieredOffsetsPath,
                            positionIndexDeltaManifestPath,
                            logEndOffsets,
                            logMaxTieredTimestamps,
                            earliestSnapshotIDToKeep);
            List<PbCommitLakeTableSnapshotRespForTable> commitLakeTableSnapshotRespForTables =
                    coordinatorGateway.commitLakeTableSnapshot(request).get().getTableRespsList();
            checkState(commitLakeTableSnapshotRespForTables.size() == 1);
            PbCommitLakeTableSnapshotRespForTable commitLakeTableSnapshotRes =
                    commitLakeTableSnapshotRespForTables.get(0);
            if (commitLakeTableSnapshotRes.hasErrorCode()) {
                throw ApiError.fromErrorMessage(commitLakeTableSnapshotRes).exception();
            }
        } catch (Exception exception) {
            throw new IOException(
                    String.format(
                            "Fail to commit table lake snapshot id %d of table %d to Fluss.",
                            snapshotId, tableId),
                    ExceptionUtils.stripExecutionException(exception));
        }
    }

    /**
     * Converts the prepare commit parameters to a {@link PrepareLakeTableSnapshotRequest}.
     *
     * @param tableId the table ID
     * @param tablePath the table path
     * @param logEndOffsets the log end offsets for each bucket
     * @return the prepared commit request
     */
    private PrepareLakeTableSnapshotRequest toPrepareLakeTableSnapshotRequest(
            long tableId, TablePath tablePath, Map<TableBucket, Long> logEndOffsets) {
        PrepareLakeTableSnapshotRequest prepareLakeTableSnapshotRequest =
                new PrepareLakeTableSnapshotRequest();
        PbTableOffsets pbTableOffsets = prepareLakeTableSnapshotRequest.addBucketOffset();
        pbTableOffsets.setTableId(tableId);
        pbTableOffsets
                .setTablePath()
                .setDatabaseName(tablePath.getDatabaseName())
                .setTableName(tablePath.getTableName());

        for (Map.Entry<TableBucket, Long> logEndOffsetEntry : logEndOffsets.entrySet()) {
            PbBucketOffset pbBucketOffset = pbTableOffsets.addBucketOffset();
            TableBucket tableBucket = logEndOffsetEntry.getKey();
            if (tableBucket.getPartitionId() != null) {
                pbBucketOffset.setPartitionId(tableBucket.getPartitionId());
            }
            pbBucketOffset.setBucketId(tableBucket.getBucket());
            pbBucketOffset.setLogEndOffset(logEndOffsetEntry.getValue());
        }
        return prepareLakeTableSnapshotRequest;
    }

    /**
     * Converts the commit parameters to a {@link CommitLakeTableSnapshotRequest}.
     *
     * <p>This method creates a request that includes:
     *
     * <ul>
     *   <li>Lake table snapshot metadata (snapshot ID, table ID, file paths)
     *   <li>PbLakeTableSnapshotInfo for metrics reporting (log end offsets and max tiered
     *       timestamps)
     * </ul>
     *
     * @param tableId the table ID
     * @param snapshotId the lake snapshot ID
     * @param tieredBucketOffsetsPath the file path where the tiered bucket offsets is stored
     * @param readableBucketTieredOffsetsPath the file path where the readable bucket offsets is
     *     stored
     * @param positionIndexDeltaManifestPath the path of the position index delta manifest, if any
     * @param logEndOffsets the log end offsets for each bucket
     * @param logMaxTieredTimestamps the max tiered timestamps for each bucket
     * @param earliestSnapshotIDToKeep the earliest snapshot ID to keep. Null means keep only the
     *     latest (discard all previous). -1 ({@link LakeCommitResult#KEEP_ALL_PREVIOUS}) means keep
     *     all previous snapshots (infinite retention).
     * @return the commit request
     */
    private CommitLakeTableSnapshotRequest toCommitLakeTableSnapshotRequest(
            long tableId,
            long snapshotId,
            String tieredBucketOffsetsPath,
            @Nullable String readableBucketTieredOffsetsPath,
            @Nullable String positionIndexDeltaManifestPath,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps,
            @Nullable Long earliestSnapshotIDToKeep) {
        CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest =
                new CommitLakeTableSnapshotRequest();

        // Add lake table snapshot metadata
        PbLakeTableSnapshotMetadata pbLakeTableSnapshotMetadata =
                commitLakeTableSnapshotRequest.addLakeTableSnapshotMetadata();
        pbLakeTableSnapshotMetadata.setSnapshotId(snapshotId);
        pbLakeTableSnapshotMetadata.setTableId(tableId);
        // Keep the tiered offsets path separate from the optional readable offsets path.
        pbLakeTableSnapshotMetadata.setTieredBucketOffsetsFilePath(tieredBucketOffsetsPath);
        if (readableBucketTieredOffsetsPath != null) {
            pbLakeTableSnapshotMetadata.setReadableBucketOffsetsFilePath(
                    readableBucketTieredOffsetsPath);
        }
        if (positionIndexDeltaManifestPath != null) {
            pbLakeTableSnapshotMetadata.setPositionIndexDeltaManifestPath(
                    positionIndexDeltaManifestPath);
        }
        if (earliestSnapshotIDToKeep != null) {
            pbLakeTableSnapshotMetadata.setEarliestSnapshotIdToKeep(earliestSnapshotIDToKeep);
        }

        // Add PbLakeTableSnapshotInfo for metrics reporting (to notify tablet servers about
        // synchronized log end offsets and max timestamps)
        if (!logEndOffsets.isEmpty()) {
            commitLakeTableSnapshotRequest =
                    addLogEndOffsets(
                            commitLakeTableSnapshotRequest,
                            tableId,
                            snapshotId,
                            logEndOffsets,
                            logMaxTieredTimestamps);
        }
        return commitLakeTableSnapshotRequest;
    }

    @VisibleForTesting
    CommitLakeTableSnapshotRequest addLogEndOffsets(
            CommitLakeTableSnapshotRequest commitLakeTableSnapshotRequest,
            long tableId,
            long snapshotId,
            Map<TableBucket, Long> logEndOffsets,
            Map<TableBucket, Long> logMaxTieredTimestamps) {
        PbLakeTableSnapshotInfo pbLakeTableSnapshotInfo =
                commitLakeTableSnapshotRequest.addTablesReq();
        pbLakeTableSnapshotInfo.setTableId(tableId);
        pbLakeTableSnapshotInfo.setSnapshotId(snapshotId);
        for (Map.Entry<TableBucket, Long> logEndOffsetEntry : logEndOffsets.entrySet()) {
            TableBucket tableBucket = logEndOffsetEntry.getKey();
            PbLakeTableOffsetForBucket pbLakeTableOffsetForBucket =
                    pbLakeTableSnapshotInfo.addBucketsReq();

            if (tableBucket.getPartitionId() != null) {
                pbLakeTableOffsetForBucket.setPartitionId(tableBucket.getPartitionId());
            }
            pbLakeTableOffsetForBucket.setBucketId(tableBucket.getBucket());
            pbLakeTableOffsetForBucket.setLogEndOffset(logEndOffsetEntry.getValue());

            Long maxTimestamp = logMaxTieredTimestamps.get(tableBucket);
            if (maxTimestamp != null) {
                pbLakeTableOffsetForBucket.setMaxTimestamp(maxTimestamp);
            }
        }
        return commitLakeTableSnapshotRequest;
    }

    @VisibleForTesting
    CoordinatorGateway getCoordinatorGateway() {
        return coordinatorGateway;
    }

    @Override
    public void close() throws Exception {
        if (rpcClient != null) {
            rpcClient.close();
        }
    }
}
