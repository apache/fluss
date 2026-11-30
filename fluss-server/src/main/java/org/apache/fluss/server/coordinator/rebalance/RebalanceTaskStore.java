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

package org.apache.fluss.server.coordinator.rebalance;

import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileStatus;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.RebalanceTask;
import org.apache.fluss.server.zk.data.RebalanceTaskHandle;
import org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde;
import org.apache.fluss.server.zk.data.RebalanceTaskZNodeData;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.RetryUtils;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.apache.fluss.cluster.rebalance.RebalanceStatus.NOT_STARTED;
import static org.apache.fluss.cluster.rebalance.RebalanceStatus.REBALANCING;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Persists rebalance state in ZooKeeper, with an optional immutable remote plan. */
public final class RebalanceTaskStore {

    private static final Logger LOG = LoggerFactory.getLogger(RebalanceTaskStore.class);

    private static final int MAX_RETRIES = 3;
    private static final long INITIAL_BACKOFF_MS = 100L;
    private static final long MAX_BACKOFF_MS = 1000L;
    private static final long ORPHAN_FILE_RETENTION_MS = 60 * 60 * 1000L;

    // Part of the remote format: bit i marks the i-th plan bucket in this sorted order.
    // Never depend on plan-map iteration order, which need not survive restart.
    private static final Comparator<TableBucket> BUCKET_ORDER =
            Comparator.comparingLong(TableBucket::getTableId)
                    .thenComparing(
                            TableBucket::getPartitionId, Comparator.nullsFirst(Long::compareTo))
                    .thenComparingInt(TableBucket::getBucket);

    private final ZooKeeperClient zkClient;
    private final String remoteDataDir;

    public RebalanceTaskStore(ZooKeeperClient zkClient, String remoteDataDir) {
        this.zkClient = zkClient;
        this.remoteDataDir = remoteDataDir;
    }

    /** Loads the currently committed rebalance task, resolving a remote handle when necessary. */
    public Optional<RebalanceTask> load() throws Exception {
        Optional<VersionedData<RebalanceTaskZNodeData>> stored =
                zkClient.getRebalanceTaskDataWithVersion();
        if (!stored.isPresent()) {
            return Optional.empty();
        }

        RebalanceTaskZNodeData data = stored.get().data();
        if (data.isInline()) {
            return Optional.of(data.getInlineTask());
        }

        RebalanceTaskHandle handle = data.getRemoteTaskHandle();
        RebalanceTask task = readPlan(handle.getTaskPath());
        checkState(
                handle.getRebalanceId().equals(task.getRebalanceId()),
                "Rebalance id %s in %s does not match handle id %s.",
                task.getRebalanceId(),
                handle.getTaskPath(),
                handle.getRebalanceId());
        Map<TableBucket, RebalancePlanForBucket> plan = task.getExecutePlan();
        return Optional.of(
                new RebalanceTask(
                        handle.getRebalanceId(),
                        handle.getStatus(),
                        plan,
                        handle.isCancelRequested(),
                        decodeCanceledBuckets(plan.keySet(), handle.getCanceledBucketBitmap()),
                        handle.getStartedAtMs(),
                        handle.getCompletedAtMs()));
    }

    /**
     * Stores new plans remotely. State updates keep the existing format and reuse the remote plan
     * file if present.
     */
    public void persist(RebalanceTask task, int expectedCoordinatorEpochZkVersion)
            throws Exception {
        Optional<VersionedData<RebalanceTaskZNodeData>> previous =
                zkClient.getRebalanceTaskDataWithVersion();
        int expectedRebalanceZkVersion =
                previous.map(VersionedData::zkVersion)
                        .orElse(ZkVersion.UNKNOWN_VERSION.getVersion());

        RebalanceTaskZNodeData previousData = previous.map(VersionedData::data).orElse(null);
        RebalanceTaskHandle previousHandle =
                previousData == null || previousData.isInline()
                        ? null
                        : previousData.getRemoteTaskHandle();
        boolean reuseRemotePlan =
                previousHandle != null
                        && previousHandle.getRebalanceId().equals(task.getRebalanceId());
        RebalanceTaskZNodeData newData;
        if (isExistingInlineTask(task, previousData)) {
            newData = RebalanceTaskZNodeData.inline(task);
        } else if (reuseRemotePlan) {
            newData = remoteData(task, previousHandle.getTaskPath());
        } else {
            // Reuse the inline plan codec, but keep all mutable state exclusively in ZooKeeper.
            RebalanceTask immutablePlan =
                    new RebalanceTask(task.getRebalanceId(), NOT_STARTED, task.getExecutePlan());
            byte[] bytes =
                    JsonSerdeUtils.writeValueAsBytes(
                            immutablePlan, RebalanceTaskJsonSerde.INSTANCE);
            FsPath path =
                    FlussPaths.remoteRebalanceTaskPath(
                            remoteDataDir, task.getRebalanceId(), UUID.randomUUID());
            newData = remoteData(task, path);
            writeTask(path, bytes, task.getRebalanceId());
        }

        try {
            zkClient.upsertRebalanceTaskData(
                    newData, expectedRebalanceZkVersion, expectedCoordinatorEpochZkVersion);
        } catch (Exception writeFailure) {
            boolean committed;
            try {
                committed = isCommitted(newData);
            } catch (Exception verificationFailure) {
                writeFailure.addSuppressed(verificationFailure);
                throw writeFailure;
            }
            if (!committed) {
                // A negative read does not prove the write did not commit. Leave any new file
                // for orphan cleanup, which checks the authoritative pointer before deleting it.
                throw writeFailure;
            }
            LOG.warn(
                    "Rebalance task {} was persisted despite the ZooKeeper write error.",
                    task.getRebalanceId(),
                    writeFailure);
        }

        if (previousHandle != null && !reuseRemotePlan) {
            deleteFile(previousHandle.getTaskPath());
        }
        // Sweep abandoned uploads on a successful new upload, not during startup or state updates.
        if (!newData.isInline() && !reuseRemotePlan) {
            cleanupOrphanFiles();
        }
    }

    private static boolean isExistingInlineTask(
            RebalanceTask task, @Nullable RebalanceTaskZNodeData previous) {
        return previous != null
                && previous.isInline()
                && previous.getInlineTask().getRebalanceId().equals(task.getRebalanceId());
    }

    private static RebalanceTaskZNodeData remoteData(RebalanceTask task, FsPath path) {
        return RebalanceTaskZNodeData.remote(
                new RebalanceTaskHandle(
                        task.getRebalanceId(),
                        path,
                        task.getRebalanceStatus(),
                        task.isCancelRequested(),
                        encodeCanceledBuckets(task),
                        task.getStartedAtMs(),
                        task.getCompletedAtMs()));
    }

    private static String encodeCanceledBuckets(RebalanceTask task) {
        Set<TableBucket> canceled = task.getCanceledBuckets();
        if (canceled.isEmpty()) {
            return "";
        }
        List<TableBucket> ordered = orderedBuckets(task.getExecutePlan().keySet());
        BitSet bitmap = new BitSet();
        for (int i = 0; i < ordered.size(); i++) {
            if (canceled.contains(ordered.get(i))) {
                bitmap.set(i);
            }
        }
        // Each set bit is the old per-bucket canceled=true flag; trailing zero bytes are omitted.
        return Base64.getEncoder().encodeToString(bitmap.toByteArray());
    }

    private static Set<TableBucket> decodeCanceledBuckets(
            Set<TableBucket> buckets, String encoded) {
        if (encoded.isEmpty()) {
            return Collections.emptySet();
        }
        BitSet bitmap = BitSet.valueOf(Base64.getDecoder().decode(encoded));
        checkState(
                bitmap.length() <= buckets.size(),
                "Cancellation bitmap exceeds the rebalance plan.");
        List<TableBucket> ordered = orderedBuckets(buckets);
        Set<TableBucket> canceled = new HashSet<>();
        for (int i = bitmap.nextSetBit(0); i >= 0; i = bitmap.nextSetBit(i + 1)) {
            canceled.add(ordered.get(i));
        }
        return canceled;
    }

    private static List<TableBucket> orderedBuckets(Set<TableBucket> buckets) {
        List<TableBucket> ordered = new ArrayList<>(buckets);
        ordered.sort(BUCKET_ORDER);
        return ordered;
    }

    private boolean isCommitted(RebalanceTaskZNodeData expected) throws Exception {
        Optional<VersionedData<RebalanceTaskZNodeData>> current =
                zkClient.getRebalanceTaskDataWithVersion();
        if (!current.isPresent()) {
            return false;
        }
        RebalanceTaskZNodeData actual = current.get().data();
        if (expected.isInline() != actual.isInline()) {
            return false;
        }
        if (!expected.isInline()) {
            return expected.getRemoteTaskHandle().equals(actual.getRemoteTaskHandle());
        }
        RebalanceTask expectedTask = expected.getInlineTask();
        RebalanceTask actualTask = actual.getInlineTask();
        if (expectedTask.getRebalanceStatus() == REBALANCING && expectedTask.isCancelRequested()) {
            // Inline deserialization can reorder bucket plans. Confirm the cancellation state,
            // not the plan's iteration order.
            return expectedTask.getRebalanceId().equals(actualTask.getRebalanceId())
                    && actualTask.isCancelRequested()
                    && actualTask
                            .getCanceledBuckets()
                            .containsAll(expectedTask.getCanceledBuckets());
        }
        return expectedTask.equals(actualTask);
    }

    private void writeTask(FsPath path, byte[] bytes, String rebalanceId) throws IOException {
        RetryUtils.executeIOWithRetry(
                () -> {
                    FileSystem fileSystem = path.getFileSystem();
                    FsPath parent = path.getParent();
                    if (parent != null && !fileSystem.exists(parent)) {
                        fileSystem.mkdirs(parent);
                    }
                    try (FSDataOutputStream output =
                            fileSystem.create(path, FileSystem.WriteMode.OVERWRITE)) {
                        output.write(bytes);
                    }
                    return null;
                },
                "write rebalance task " + rebalanceId,
                MAX_RETRIES,
                INITIAL_BACKOFF_MS,
                MAX_BACKOFF_MS);
    }

    private RebalanceTask readPlan(FsPath path) throws IOException {
        byte[] bytes =
                RetryUtils.executeIOWithRetry(
                        () -> {
                            try (FSDataInputStream input = path.getFileSystem().open(path);
                                    ByteArrayOutputStream output = new ByteArrayOutputStream()) {
                                IOUtils.copyBytes(input, output, false);
                                return output.toByteArray();
                            }
                        },
                        "read rebalance task " + path,
                        MAX_RETRIES,
                        INITIAL_BACKOFF_MS,
                        MAX_BACKOFF_MS);
        return JsonSerdeUtils.readValue(bytes, RebalanceTaskJsonSerde.INSTANCE);
    }

    private void deleteFile(FsPath path) {
        try {
            FileSystem fileSystem = path.getFileSystem();
            if (fileSystem.exists(path)) {
                fileSystem.delete(path, false);
            }
        } catch (Exception e) {
            LOG.warn("Failed to delete rebalance task file {}.", path, e);
        }
    }

    void cleanupOrphanFiles() {
        FsPath rebalanceDir = FlussPaths.remoteRebalanceDir(remoteDataDir);
        try {
            FileSystem fileSystem = rebalanceDir.getFileSystem();
            if (!fileSystem.exists(rebalanceDir)) {
                return;
            }

            // Re-read the pointer so cleanup cannot remove a concurrently committed task. The age
            // guard also protects a new leader's file before its pointer is visible in ZooKeeper.
            Set<FsPath> retainedFiles = new HashSet<>();
            Optional<VersionedData<RebalanceTaskZNodeData>> current =
                    zkClient.getRebalanceTaskDataWithVersion();
            if (current.isPresent() && !current.get().data().isInline()) {
                FsPath taskPath = current.get().data().getRemoteTaskHandle().getTaskPath();
                retainedFiles.add(fileSystem.getFileStatus(taskPath).getPath());
            }

            long cutoffMillis = System.currentTimeMillis() - ORPHAN_FILE_RETENTION_MS;
            FileStatus[] rebalanceDirectories = fileSystem.listStatus(rebalanceDir);
            if (rebalanceDirectories == null) {
                return;
            }
            for (FileStatus rebalanceStatus : rebalanceDirectories) {
                if (!rebalanceStatus.isDir()) {
                    continue;
                }

                FsPath rebalancePath = rebalanceStatus.getPath();
                FileStatus[] taskFiles = fileSystem.listStatus(rebalancePath);
                if (taskFiles == null) {
                    continue;
                }
                for (FileStatus taskStatus : taskFiles) {
                    if (!taskStatus.isDir()
                            && !retainedFiles.contains(taskStatus.getPath())
                            && taskStatus.getModificationTime() < cutoffMillis) {
                        fileSystem.delete(taskStatus.getPath(), false);
                    }
                }

                FileStatus[] remainingFiles = fileSystem.listStatus(rebalancePath);
                if (remainingFiles != null && remainingFiles.length == 0) {
                    fileSystem.delete(rebalancePath, false);
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to clean orphan rebalance task files under {}.", rebalanceDir, e);
        }
    }
}
