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
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZkEpoch;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.RebalanceTask;
import org.apache.fluss.server.zk.data.RebalanceTaskHandle;
import org.apache.fluss.server.zk.data.RebalanceTaskZNodeData;
import org.apache.fluss.server.zk.data.ZkData.RebalanceZNode;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.cluster.rebalance.RebalanceStatus.COMPLETED;
import static org.apache.fluss.cluster.rebalance.RebalanceStatus.NOT_STARTED;
import static org.apache.fluss.cluster.rebalance.RebalanceStatus.REBALANCING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RebalanceTaskStore}. */
class RebalanceTaskStoreTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOOKEEPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zkClient;

    private ZkEpoch zkEpoch;
    private RebalanceTaskStore store;
    private ManuallyTriggeredScheduledExecutorService cleanupExecutor;
    private ManualClock clock;

    @BeforeAll
    static void beforeAll() {
        zkClient = ZOOKEEPER.getCustomExtension().getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @BeforeEach
    void beforeEach() throws Exception {
        zkEpoch = zkClient.fenceBecomeCoordinatorLeader("leader");
        cleanupExecutor = new ManuallyTriggeredScheduledExecutorService();
        clock = new ManualClock(System.currentTimeMillis());
        store =
                new RebalanceTaskStore(
                        zkClient, zkClient.getDefaultRemoteDataDir(), cleanupExecutor, clock);
    }

    @AfterEach
    void afterEach() throws Exception {
        ZOOKEEPER.getCustomExtension().cleanupRoot();
        FsPath rebalanceDir = FlussPaths.remoteRebalanceDir(zkClient.getDefaultRemoteDataDir());
        if (rebalanceDir.getFileSystem().exists(rebalanceDir)) {
            rebalanceDir.getFileSystem().delete(rebalanceDir, true);
        }
    }

    @AfterAll
    static void afterAll() {
        zkClient.close();
    }

    @Test
    void testPersistAndLoadRemoteTask() throws Exception {
        RebalanceTask initialTask = task("rebalance-1", REBALANCING);
        store.persist(initialTask, zkEpoch.getCoordinatorEpochZkVersion());
        cleanupExecutor.triggerAll();

        RebalanceTaskHandle initialHandle = getRemoteHandle();
        assertThat(initialHandle.getTaskPath().getParent())
                .isEqualTo(FlussPaths.remoteRebalanceDir(zkClient.getDefaultRemoteDataDir()));
        assertThat(initialHandle.getTaskPath().getName())
                .startsWith("rebalance-1-")
                .endsWith(".task");
        assertThat(initialHandle.getTaskPath().getFileSystem().exists(initialHandle.getTaskPath()))
                .isTrue();
        FsPath orphanFile = new FsPath(initialHandle.getTaskPath().getParent(), "orphan.task");
        try (FSDataOutputStream output =
                orphanFile.getFileSystem().create(orphanFile, FileSystem.WriteMode.NO_OVERWRITE)) {
            output.write(1);
        }
        advancePastRetention(orphanFile);
        assertThat(store.load()).contains(initialTask);

        RebalanceTask nextTask = task("next-rebalance", COMPLETED);
        store.persist(nextTask, zkEpoch.getCoordinatorEpochZkVersion());

        assertThat(getRemoteHandle().getTaskPath()).isNotEqualTo(initialHandle.getTaskPath());
        assertThat(store.load()).contains(nextTask);
        assertThat(initialHandle.getTaskPath().getFileSystem().exists(initialHandle.getTaskPath()))
                .isTrue();
        assertThat(orphanFile.getFileSystem().exists(orphanFile)).isTrue();

        cleanupExecutor.triggerAll();

        assertThat(initialHandle.getTaskPath().getFileSystem().exists(initialHandle.getTaskPath()))
                .isFalse();
        assertThat(orphanFile.getFileSystem().exists(orphanFile)).isFalse();
        assertThat(store.load()).contains(nextTask);
    }

    @Test
    void testPersistSucceedsWhenCleanupIsRejected() throws Exception {
        ExecutorService stoppedExecutor = Executors.newSingleThreadExecutor();
        stoppedExecutor.shutdown();
        store =
                new RebalanceTaskStore(
                        zkClient, zkClient.getDefaultRemoteDataDir(), stoppedExecutor, clock);
        RebalanceTask task = task("cleanup-rejected", REBALANCING);

        store.persist(task, zkEpoch.getCoordinatorEpochZkVersion());

        assertThat(store.load()).contains(task);
    }

    @Test
    void testKeepsMutableStateOutOfRemotePlan() throws Exception {
        Map<TableBucket, RebalancePlanForBucket> plan =
                task("remote-plan", REBALANCING).getExecutePlan();
        RebalanceTask task =
                new RebalanceTask(
                        "remote-plan", COMPLETED, plan, true, plan.keySet(), 1_000L, 2_000L);
        store.persist(task, zkEpoch.getCoordinatorEpochZkVersion());

        FsPath path = getRemoteHandle().getTaskPath();
        assertThat(RebalanceZNode.decode(Files.readAllBytes(Paths.get(path.toUri().getPath()))))
                .isEqualTo(new RebalanceTask("remote-plan", NOT_STARTED, plan));
        assertThat(store.load()).contains(task);
    }

    @Test
    void testUploadRetryUsesNewPlanPath(@TempDir Path tempDir) throws Exception {
        String remoteDataDir = TestFileSystem.SCHEME + "://" + tempDir.toAbsolutePath();
        store = new RebalanceTaskStore(zkClient, remoteDataDir, cleanupExecutor, clock);
        FsPath dir = FlussPaths.remoteRebalanceDir(remoteDataDir);
        List<FsPath> uploadPaths = new ArrayList<>();
        RebalanceTask task = task("retry-upload", REBALANCING);
        TestFileSystem.beforeCreate(
                path -> {
                    if (dir.equals(path.getParent())) {
                        uploadPaths.add(path);
                        if (uploadPaths.size() == 1) {
                            Files.write(Paths.get(path.toUri().getPath()), new byte[] {1});
                            throw new IOException("Injected failure after creating the plan file");
                        }
                    }
                });
        try {
            store.persist(task, zkEpoch.getCoordinatorEpochZkVersion());
        } finally {
            TestFileSystem.beforeCreate(null);
        }

        assertThat(uploadPaths).hasSize(2).doesNotHaveDuplicates();
        FsPath failedPath = uploadPaths.get(0);
        assertThat(getRemoteHandle().getTaskPath()).isEqualTo(uploadPaths.get(1));
        assertThat(Files.readAllBytes(Paths.get(failedPath.toUri().getPath())))
                .containsExactly((byte) 1);
        assertThat(store.load()).contains(task);

        advancePastRetention(failedPath);
        cleanupExecutor.triggerAll();
        assertThat(failedPath.getFileSystem().exists(failedPath)).isFalse();
        assertThat(store.load()).contains(task);
    }

    @Test
    void testCancellationBitmapWireFormat() throws Exception {
        TableBucket unpartitioned = new TableBucket(1L, 7);
        TableBucket partitioned = new TableBucket(1L, 2L, 9);
        Set<TableBucket> canceled = new HashSet<>(Arrays.asList(unpartitioned, partitioned));
        Map<TableBucket, RebalancePlanForBucket> plans = new LinkedHashMap<>();
        for (TableBucket bucket :
                Arrays.asList(
                        new TableBucket(2L, 0),
                        new TableBucket(1L, 8L, 1),
                        partitioned,
                        new TableBucket(1L, 2L, 3),
                        unpartitioned)) {
            plans.put(bucket, planFor(bucket));
        }
        String rebalanceId = "bitmap-wire-format";
        int epochVersion = zkEpoch.getCoordinatorEpochZkVersion();
        store.persist(
                new RebalanceTask(rebalanceId, REBALANCING, plans, true, canceled), epochVersion);

        VersionedData<RebalanceTaskZNodeData> stored =
                zkClient.getRebalanceTaskDataWithVersion().get();
        RebalanceTaskHandle handle = stored.data().getRemoteTaskHandle();
        // The first and third positions in the v4 ordering are canceled: bits 0 and 2.
        String expectedBitmap = "BQ==";
        assertThat(handle.getCanceledBucketBitmap()).isEqualTo(expectedBitmap);

        zkClient.upsertRebalanceTaskData(
                RebalanceTaskZNodeData.remote(
                        new RebalanceTaskHandle(
                                rebalanceId,
                                handle.getTaskPath(),
                                REBALANCING,
                                true,
                                expectedBitmap,
                                -1L,
                                -1L)),
                stored.zkVersion(),
                epochVersion);
        assertThat(store.load().get().getCanceledBuckets()).isEqualTo(canceled);
    }

    @Test
    void testExistingInlineTaskStaysInlineUntilReplaced() throws Exception {
        RebalanceTask initial = task("legacy-rebalance", REBALANCING);
        zkClient.registerRebalanceTask(initial);
        assertThat(store.load()).contains(initial);

        RebalanceTask completed = task(initial.getRebalanceId(), COMPLETED);
        store.persist(completed, zkEpoch.getCoordinatorEpochZkVersion());

        assertThat(zkClient.getRebalanceTask()).contains(completed);

        RebalanceTask next = task("next-rebalance", REBALANCING);
        store.persist(next, zkEpoch.getCoordinatorEpochZkVersion());
        assertThat(getRemoteHandle().getRebalanceId()).isEqualTo(next.getRebalanceId());
        assertThat(store.load()).contains(next);
    }

    @Test
    void testRejectsPlanWithMismatchedRebalanceId() throws Exception {
        store.persist(task("expected-plan", REBALANCING), zkEpoch.getCoordinatorEpochZkVersion());
        FsPath path = getRemoteHandle().getTaskPath();
        try (FSDataOutputStream output =
                path.getFileSystem().create(path, FileSystem.WriteMode.OVERWRITE)) {
            output.write(RebalanceZNode.encode(task("different-plan", REBALANCING)));
        }

        assertThatThrownBy(store::load)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not match handle id");
    }

    @Test
    void testRejectsTruncatedRemotePlan() throws Exception {
        store.persist(task("truncated-plan", REBALANCING), zkEpoch.getCoordinatorEpochZkVersion());
        RebalanceTaskHandle handle = getRemoteHandle();
        Path file = Paths.get(handle.getTaskPath().toUri().getPath());
        byte[] plan = Files.readAllBytes(file);
        Files.write(file, Arrays.copyOf(plan, plan.length / 2));

        assertThatThrownBy(store::load).isInstanceOf(UncheckedIOException.class);
        assertThat(getRemoteHandle()).isEqualTo(handle);
    }

    @Test
    void testMissingRemotePlanFailsWithoutRetry() throws Exception {
        store.persist(task("missing-plan", REBALANCING), zkEpoch.getCoordinatorEpochZkVersion());
        RebalanceTaskHandle handle = getRemoteHandle();
        FsPath path = handle.getTaskPath();
        assertThat(path.getFileSystem().delete(path, false)).isTrue();

        assertThatThrownBy(store::load).isInstanceOf(FileNotFoundException.class);
        assertThat(getRemoteHandle()).isEqualTo(handle);
    }

    @Test
    void testCoordinatorEpochFencesRemoteHandleCommit() throws Exception {
        assertThatThrownBy(
                        () ->
                                store.persist(
                                        task("fenced-rebalance", REBALANCING),
                                        zkEpoch.getCoordinatorEpochZkVersion() + 1))
                .isInstanceOf(KeeperException.BadVersionException.class);

        assertThat(zkClient.getRebalanceTaskDataWithVersion()).isEmpty();
    }

    @Test
    void testFencedCoordinatorCannotClaimNewLeadersCancellation() throws Exception {
        RebalanceTask initial = task("fenced-cancellation", REBALANCING);
        int oldEpochVersion = zkEpoch.getCoordinatorEpochZkVersion();
        store.persist(initial, oldEpochVersion);

        int newEpochVersion =
                zkClient.fenceBecomeCoordinatorLeader("new-leader").getCoordinatorEpochZkVersion();
        RebalanceTask canceled =
                new RebalanceTask(
                        initial.getRebalanceId(), REBALANCING, initial.getExecutePlan(), true);
        store.persist(canceled, newEpochVersion);

        assertThatThrownBy(() -> store.persist(canceled, oldEpochVersion))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(store.load()).contains(canceled);
    }

    @Test
    void testCleanupOrphanFileWithoutZookeeperHandle() throws Exception {
        FsPath orphan =
                FlussPaths.remoteRebalanceTaskPath(
                        zkClient.getDefaultRemoteDataDir(), "orphan-rebalance", UUID.randomUUID());
        orphan.getFileSystem().mkdirs(orphan.getParent());
        try (FSDataOutputStream output =
                orphan.getFileSystem().create(orphan, FileSystem.WriteMode.NO_OVERWRITE)) {
            output.write(1);
        }
        advancePastRetention(orphan);

        store.cleanupOrphanFiles();
        assertThat(orphan.getFileSystem().exists(orphan)).isFalse();
    }

    @Test
    void testCleanupContinuesAfterOrphanDeleteFailure(@TempDir Path tempDir) throws Exception {
        String remoteDataDir = "test://" + tempDir.toAbsolutePath();
        store = new RebalanceTaskStore(zkClient, remoteDataDir, cleanupExecutor, clock);
        FsPath dir = FlussPaths.remoteRebalanceDir(remoteDataDir);
        FileSystem fileSystem = dir.getFileSystem();
        fileSystem.mkdirs(dir);
        FsPath first = new FsPath(dir, "first.task");
        FsPath second = new FsPath(dir, "second.task");
        for (FsPath path : Arrays.asList(first, second)) {
            try (FSDataOutputStream output =
                    fileSystem.create(path, FileSystem.WriteMode.NO_OVERWRITE)) {
                output.write(1);
            }
        }
        advancePastRetention(second);
        TestFileSystem.failNextDeleteUnder(dir);

        store.cleanupOrphanFiles();

        assertThat(fileSystem.listStatus(dir)).hasSize(1);
        store.cleanupOrphanFiles();
        assertThat(fileSystem.listStatus(dir)).isEmpty();
    }

    @Test
    void testCleanupRetainsRecentUnreferencedFile() throws Exception {
        FsPath recentFile =
                FlussPaths.remoteRebalanceTaskPath(
                        zkClient.getDefaultRemoteDataDir(),
                        "upload-in-progress",
                        UUID.randomUUID());
        recentFile.getFileSystem().mkdirs(recentFile.getParent());
        try (FSDataOutputStream output =
                recentFile.getFileSystem().create(recentFile, FileSystem.WriteMode.NO_OVERWRITE)) {
            output.write(1);
        }

        store.cleanupOrphanFiles();
        assertThat(recentFile.getFileSystem().exists(recentFile)).isTrue();
    }

    @Test
    void testCleanupRetainsReferencedFileWithSchemeLessPath() throws Exception {
        String schemeLessRemoteDataDir =
                new FsPath(zkClient.getDefaultRemoteDataDir()).toUri().getPath();
        store = new RebalanceTaskStore(zkClient, schemeLessRemoteDataDir, cleanupExecutor, clock);
        RebalanceTask task = task("scheme-less-rebalance", REBALANCING);
        store.persist(task, zkEpoch.getCoordinatorEpochZkVersion());

        RebalanceTaskHandle handle = getRemoteHandle();
        assertThat(handle.getTaskPath().toUri().getScheme()).isNull();
        advancePastRetention(handle.getTaskPath());

        store.cleanupOrphanFiles();

        assertThat(handle.getTaskPath().getFileSystem().exists(handle.getTaskPath())).isTrue();
        assertThat(store.load()).contains(task);
    }

    private RebalanceTaskHandle getRemoteHandle() throws Exception {
        RebalanceTaskZNodeData data = zkClient.getRebalanceTaskDataWithVersion().get().data();
        assertThat(data.isInline()).isFalse();
        return data.getRemoteTaskHandle();
    }

    private void advancePastRetention(FsPath path) throws IOException {
        long modifiedAtMs = path.getFileSystem().getFileStatus(path).getModificationTime();
        long expiredAtMs = modifiedAtMs + Duration.ofHours(1).toMillis() + 1;
        clock.advanceTime(expiredAtMs - clock.milliseconds(), TimeUnit.MILLISECONDS);
    }

    private static RebalanceTask task(String rebalanceId, RebalanceStatus rebalanceStatus) {
        TableBucket tableBucket = new TableBucket(1L, 0);
        Map<TableBucket, RebalancePlanForBucket> plans = new LinkedHashMap<>();
        plans.put(tableBucket, planFor(tableBucket));
        return new RebalanceTask(rebalanceId, rebalanceStatus, plans);
    }

    private static RebalancePlanForBucket planFor(TableBucket bucket) {
        return new RebalancePlanForBucket(
                bucket, 0, 1, Arrays.asList(0, 1, 2), Arrays.asList(1, 2, 3));
    }
}
