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
import java.io.FileNotFoundException;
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
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static org.apache.fluss.cluster.rebalance.RebalanceStatus.REBALANCING;
import static org.apache.fluss.utils.FlussPaths.REBALANCE_TASK_FILE_SUFFIX;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Persists rebalance state in ZooKeeper, with an optional immutable remote plan. */
public final class RebalanceTaskStore {

    private static final Logger LOG = LoggerFactory.getLogger(RebalanceTaskStore.class);

    private static final int MAX_RETRIES = 3;
    private static final long INITIAL_BACKOFF_MS = 100L;
    private static final long MAX_BACKOFF_MS = 1000L;
    private static final long ORPHAN_FILE_RETENTION_MS = 60 * 60 * 1000L;

    /**
     * Bucket order for the optional ZooKeeper field {@code canceled_bucket_bitmap}: table ID,
     * partition ID (unpartitioned first), then bucket ID. Bit {@code i} preserves the inline {@code
     * canceled: true} flag for the {@code i}th bucket without rewriting the remote plan. The field
     * contains Base64-encoded {@link BitSet} bytes and is omitted if no buckets were explicitly
     * canceled.
     *
     * <p>This order is part of the persisted format. Plan-map iteration order may change after a
     * restart.
     */
    private static final Comparator<TableBucket> BUCKET_ORDER =
            Comparator.comparingLong(TableBucket::getTableId)
                    .thenComparing(
                            TableBucket::getPartitionId, Comparator.nullsFirst(Long::compareTo))
                    .thenComparingInt(TableBucket::getBucket);

    private final ZooKeeperClient zkClient;
    private final String remoteDataDir;
    private final Executor cleanupExecutor;

    /** Creates a task store that uses the supplied executor for remote file cleanup. */
    public RebalanceTaskStore(
            ZooKeeperClient zkClient, String remoteDataDir, Executor cleanupExecutor) {
        this.zkClient = zkClient;
        this.remoteDataDir = remoteDataDir;
        this.cleanupExecutor = cleanupExecutor;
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
            byte[] bytes =
                    JsonSerdeUtils.writeValueAsBytes(
                            task, RebalanceTaskJsonSerde.INSTANCE::serializePlan);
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
                committed = isCommitted(newData, expectedCoordinatorEpochZkVersion);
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

        // Schedule cleanup only after a new remote plan is committed, never on state updates.
        if (!newData.isInline() && !reuseRemotePlan) {
            scheduleCleanup(previousHandle == null ? null : previousHandle.getTaskPath());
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
        List<TableBucket> ordered = new ArrayList<>();
        task.forEachBucketPlan(plan -> ordered.add(plan.getTableBucket()));
        ordered.sort(BUCKET_ORDER);
        BitSet bitmap = new BitSet();
        for (int i = 0; i < ordered.size(); i++) {
            if (canceled.contains(ordered.get(i))) {
                bitmap.set(i);
            }
        }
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

    private boolean isCommitted(RebalanceTaskZNodeData expected, int expectedEpochVersion)
            throws Exception {
        Optional<VersionedData<RebalanceTaskZNodeData>> current =
                zkClient.getRebalanceTaskDataWithVersion();
        if (!current.isPresent() || !matchesPersistedState(expected, current.get().data())) {
            return false;
        }
        // Matching data alone does not prove we still own the epoch or that the read is current.
        zkClient.checkRebalanceTaskVersion(current.get().zkVersion(), expectedEpochVersion);
        return true;
    }

    private static boolean matchesPersistedState(
            RebalanceTaskZNodeData expected, RebalanceTaskZNodeData actual) {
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
        return expectedTask.getRebalanceId().equals(actualTask.getRebalanceId())
                && expectedTask.getRebalanceStatus() == actualTask.getRebalanceStatus()
                && expectedTask.isCancelRequested() == actualTask.isCancelRequested()
                && expectedTask.getStartedAtMs() == actualTask.getStartedAtMs()
                && expectedTask.getCompletedAtMs() == actualTask.getCompletedAtMs()
                && expectedTask.getCanceledBuckets().equals(actualTask.getCanceledBuckets())
                && expectedTask.getExecutePlan().equals(actualTask.getExecutePlan());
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
                RetryUtils.executeWithRetry(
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
                        MAX_BACKOFF_MS,
                        e -> e instanceof IOException && !(e instanceof FileNotFoundException));
        return JsonSerdeUtils.readValue(bytes, RebalanceTaskJsonSerde.INSTANCE);
    }

    private void scheduleCleanup(@Nullable FsPath replacedPlan) {
        try {
            cleanupExecutor.execute(
                    () -> {
                        if (replacedPlan != null) {
                            // A replaced plan path is never reused by a later task.
                            deleteFile(replacedPlan);
                        }
                        cleanupOrphanFiles();
                    });
        } catch (RejectedExecutionException e) {
            LOG.warn("Could not schedule remote rebalance plan cleanup.", e);
        }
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
            FileStatus[] taskFiles = fileSystem.listStatus(rebalanceDir);
            if (taskFiles == null || taskFiles.length == 0) {
                return;
            }

            // Read the pointer after listing so a newly committed task in the listing is retained.
            // Compare names to tolerate qualified paths without stat'ing the referenced file.
            String retainedFileName = null;
            Optional<VersionedData<RebalanceTaskZNodeData>> current =
                    zkClient.getRebalanceTaskDataWithVersion();
            if (current.isPresent() && !current.get().data().isInline()) {
                retainedFileName =
                        current.get().data().getRemoteTaskHandle().getTaskPath().getName();
            }

            // Protect recent uploads whose pointer may not have been committed yet.
            long cutoffMillis = System.currentTimeMillis() - ORPHAN_FILE_RETENTION_MS;
            for (FileStatus taskStatus : taskFiles) {
                String fileName = taskStatus.getPath().getName();
                if (!taskStatus.isDir()
                        && fileName.endsWith(REBALANCE_TASK_FILE_SUFFIX)
                        && !fileName.equals(retainedFileName)
                        && taskStatus.getModificationTime() < cutoffMillis) {
                    fileSystem.delete(taskStatus.getPath(), false);
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to clean orphan rebalance task files under {}.", rebalanceDir, e);
        }
    }
}
