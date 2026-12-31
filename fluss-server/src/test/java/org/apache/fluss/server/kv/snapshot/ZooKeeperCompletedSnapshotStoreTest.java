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

package org.apache.fluss.server.kv.snapshot;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.zk.CuratorFrameworkWithUnhandledErrorListener;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.ZooKeeperUtils;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.RecoverySnapshot;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.utils.concurrent.Executors;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.testutils.KvTestUtils.mockCompletedSnapshot;
import static org.apache.fluss.server.testutils.KvTestUtils.registerRecoverySnapshot;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CompletedSnapshotStore} with {@link ZooKeeperCompletedSnapshotHandleStore}. */
class ZooKeeperCompletedSnapshotStoreTest {

    @RegisterExtension
    public static AllCallbackWrapper<ZooKeeperExtension> zooKeeperExtensionWrapper =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    static ZooKeeperClient zooKeeperClient;

    @BeforeAll
    static void beforeAll() {
        final Configuration configuration = new Configuration();
        configuration.setString(
                ConfigOptions.ZOOKEEPER_ADDRESS,
                zooKeeperExtensionWrapper.getCustomExtension().getConnectString());
        configuration.set(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR);
        zooKeeperClient =
                ZooKeeperUtils.startZookeeperClient(configuration, NOPErrorHandler.INSTANCE);
    }

    @AfterAll
    static void afterAll() {
        if (zooKeeperClient != null) {
            zooKeeperClient.close();
        }
    }

    /** Tests that subsumed snapshots are discarded. */
    @Test
    void testDiscardingSubsumedSnapshots(@TempDir Path tmpDir) throws Exception {
        SharedKvFileRegistry sharedKvFileRegistry = new SharedKvFileRegistry();
        final CompletedSnapshotStore snapshotStore =
                createZooKeeperSnapshotStore(zooKeeperClient, sharedKvFileRegistry);
        TableBucket tableBucket = new TableBucket(1, 1);
        FsPath snapshotPath = FsPath.fromLocalFile(tmpDir.toFile());
        SnapshotsCleanerTest.TestCompletedSnapshot snapshot1 =
                SnapshotsCleanerTest.createSnapshot(tableBucket, 0, snapshotPath);

        snapshotStore.add(snapshot1, null, 0);
        assertThat(snapshotStore.getAllSnapshots()).containsExactly(snapshot1);

        final SnapshotsCleanerTest.TestCompletedSnapshot snapshot2 =
                SnapshotsCleanerTest.createSnapshot(tableBucket, 1, snapshotPath);
        snapshotStore.add(snapshot2, null, 0);
        final List<CompletedSnapshot> allSnapshots = snapshotStore.getAllSnapshots();
        assertThat(allSnapshots).containsExactly(snapshot2);

        // verify that the subsumed snapshot is discarded
        SnapshotsCleanerTest.verifySnapshotDiscarded(snapshot1);
    }

    @Test
    void testAddSnapshotWithFailedDiscard(@TempDir Path tmpDir) throws Exception {
        TableBucket bucket = new TableBucket(1L, 2);
        CompletedSnapshotStore store =
                createZooKeeperSnapshotStore(zooKeeperClient, new SharedKvFileRegistry());
        CompletableFuture<Void> discard = new CompletableFuture<>();
        CompletedSnapshot first =
                new CompletedSnapshot(
                        bucket,
                        0L,
                        new FsPath(tmpDir.resolve("snapshot-0").toUri()),
                        KvSnapshotHandle.create(
                                Collections.emptyList(), Collections.emptyList(), 0)) {
                    @Override
                    public CompletableFuture<Void> discardAsync(Executor executor) {
                        discard.completeExceptionally(new IOException("Snapshot discard failed."));
                        return discard;
                    }
                };
        CompletedSnapshot second = mockCompletedSnapshot(tmpDir, bucket, 1L);
        store.add(first, null, 0);
        store.add(second, null, 0);
        assertThat(discard).isCompletedExceptionally();
        assertThat(store.getAllSnapshots()).containsExactly(second);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 0L)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRecoverySourceRemainsRetainedAfterRejectedCommits(
            boolean responseLost, @TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(2L, responseLost ? 1 : 0);
        zooKeeperClient
                .getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(
                        ZkData.LeaderAndIsrZNode.path(bucket),
                        ZkData.LeaderAndIsrZNode.encode(new LeaderAndIsr(0, 0)));
        Path shared = root.resolve("shared.sst");
        Files.write(shared, new byte[] {1});
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIR, root.toUri().toString());
        AtomicBoolean failSelectionReads = new AtomicBoolean();
        ZooKeeperClient publisher =
                new ZooKeeperClient(
                        new CuratorFrameworkWithUnhandledErrorListener(
                                zooKeeperClient.getCuratorClient(), (message, error) -> {}),
                        conf) {
                    @Override
                    public int updateRecoverySnapshot(
                            TableBucket bucket,
                            long snapshotId,
                            Long snapshotIdForSIWReads,
                            Long previousRecoverySnapshotId,
                            int expectedLeaderEpoch)
                            throws Exception {
                        int version =
                                super.updateRecoverySnapshot(
                                        bucket,
                                        snapshotId,
                                        snapshotIdForSIWReads,
                                        previousRecoverySnapshotId,
                                        expectedLeaderEpoch);
                        if (responseLost && snapshotId == 2L) {
                            failSelectionReads.set(true);
                            throw new KeeperException.ConnectionLossException();
                        }
                        return version;
                    }

                    @Override
                    public Optional<VersionedData<RecoverySnapshot>> getRecoverySnapshotSelection(
                            TableBucket bucket) throws Exception {
                        if (failSelectionReads.get()) {
                            throw new KeeperException.ConnectionLossException();
                        }
                        return super.getRecoverySnapshotSelection(bucket);
                    }
                };
        CompletedSnapshotStore store =
                new CompletedSnapshotStore(
                        1,
                        new SharedKvFileRegistry(Runnable::run),
                        Collections.emptyList(),
                        new ZooKeeperCompletedSnapshotHandleStore(publisher),
                        Runnable::run,
                        snapshot -> false);
        store.add(snapshot(root, bucket, 1L, shared), null, 0);
        registerRecoverySnapshot(
                zooKeeperClient, bucket, zooKeeperClient.getTableBucketSnapshot(bucket, 1L).get());

        CompletedSnapshot selected = snapshot(root, bucket, 2L, shared);
        if (responseLost) {
            assertThatThrownBy(() -> store.add(selected, 1L, 0))
                    .isInstanceOf(KeeperException.ConnectionLossException.class);
            assertThatThrownBy(() -> store.add(snapshot(root, bucket, 3L, null), 1L, 0))
                    .isInstanceOf(KeeperException.ConnectionLossException.class);
            assertThat(Files.exists(shared)).isTrue();
            assertThat(store.getActiveSnapshotIds()).contains(1L, 2L, 3L);
            failSelectionReads.set(false);
        } else {
            store.add(selected, 1L, 0);
            assertThatThrownBy(() -> store.add(snapshot(root, bucket, 3L, null), 1L, 0))
                    .isInstanceOf(KeeperException.BadVersionException.class);
        }
        for (long id = 4L; id <= 5L; id++) {
            final long snapshotId = id;
            assertThatThrownBy(() -> store.add(snapshot(root, bucket, snapshotId, null), 1L, 0))
                    .isInstanceOf(KeeperException.BadVersionException.class);
        }
        assertThat(Files.exists(shared)).isTrue();
        assertThat(zooKeeperClient.getTableBucketLatestSnapshot(bucket).get().getSnapshotId())
                .isEqualTo(2L);
        assertThat(store.getAllSnapshots()).containsExactly(selected);
        assertThat(store.stillInUseSnapshots).isEmpty();
        store.add(snapshot(root, bucket, 6L, null), 2L, 0);
        assertThat(Files.exists(shared)).isFalse();
        assertThat(zooKeeperClient.getTableBucketLatestSnapshot(bucket).get().getSnapshotId())
                .isEqualTo(6L);
    }

    @Test
    void testSyncSnapshotSurvivesRetentionUntilReplaced(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(3L, 0);
        createLeader(bucket);
        CompletedSnapshotStore store =
                createZooKeeperSnapshotStore(zooKeeperClient, new SharedKvFileRegistry());
        Path shared = root.resolve("shared.sst");
        Files.write(shared, new byte[] {1});
        assertThat(
                        store.addSyncIndexSnapshot(
                                snapshot(root, bucket, 1L, shared, 100L), -1L, 0, 90L))
                .isZero();
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 2L, null, 200L), 1L, 0, 120L))
                .isEqualTo(100L);
        assertThatThrownBy(
                        () ->
                                store.addSyncIndexSnapshot(
                                        snapshot(root, bucket, 3L, null, 220L), 1L, 0, 220L))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 3L)).isEmpty();
        assertThat(zooKeeperClient.getSyncIndexSnapshotOffset(bucket)).isEqualTo(100L);
        assertThat(zooKeeperClient.getRecoveryBucketSnapshot(bucket).get().getLogOffset())
                .isEqualTo(200L);
        assertThat(shared).exists();
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 4L, null, 300L), 2L, 0, 220L))
                .isEqualTo(200L);
        assertThat(zooKeeperClient.getSyncIndexSnapshotOffset(bucket)).isEqualTo(200L);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 1L)).isEmpty();
        assertThat(shared).doesNotExist();
    }

    @Test
    void testReloadSyncSelection(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(4L, 0);
        createLeader(bucket);
        Path shared = Files.write(root.resolve("shared.sst"), new byte[] {1});
        CompletedSnapshotStore store =
                createZooKeeperSnapshotStore(zooKeeperClient, new SharedKvFileRegistry());
        store.addSyncIndexSnapshot(snapshot(root, bucket, 1L, shared, 100L), -1L, 0, 100L);
        store.addSyncIndexSnapshot(snapshot(root, bucket, 2L, null, 200L), 1L, 0, 100L);

        ZooKeeperCompletedSnapshotHandleStore handles =
                new ZooKeeperCompletedSnapshotHandleStore(zooKeeperClient);
        List<CompletedSnapshot> restored = new ArrayList<>();
        for (CompletedSnapshotHandle handle : handles.getAllCompletedSnapshotHandles(bucket)) {
            restored.add(handle.retrieveCompleteSnapshot());
        }
        CompletedSnapshotStore reloaded =
                new CompletedSnapshotStore(
                        1,
                        new SharedKvFileRegistry(),
                        restored,
                        handles,
                        Executors.directExecutor(),
                        snapshot -> false);
        assertThat(
                        reloaded.addSyncIndexSnapshot(
                                snapshot(root, bucket, 3L, null, 300L), 2L, 0, 90L))
                .isEqualTo(100L);
        assertThat(
                        zooKeeperClient
                                .getRecoverySnapshotSelection(bucket)
                                .get()
                                .data()
                                .snapshotIdForSIWReads())
                .isEqualTo(1L);
        assertThat(zooKeeperClient.getSyncIndexSnapshotOffset(bucket)).isEqualTo(100L);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 1L)).isPresent();
        assertThat(shared).exists();
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 2L)).isEmpty();
    }

    @Test
    void testAmbiguousSyncCommitTracksCommittedSnapshot(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(4L, 1);
        createLeader(bucket);
        Path shared = Files.write(root.resolve("shared.sst"), new byte[] {1});
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIR, root.toUri().toString());
        ZooKeeperClient publisher =
                new ZooKeeperClient(zooKeeperClient.getCuratorFrameworkWrapper(), conf) {
                    @Override
                    public int updateRecoverySnapshot(
                            TableBucket bucket,
                            long snapshotId,
                            Long syncId,
                            Long previousId,
                            int leaderEpoch)
                            throws Exception {
                        int version =
                                super.updateRecoverySnapshot(
                                        bucket, snapshotId, syncId, previousId, leaderEpoch);
                        if (snapshotId == 1L) {
                            throw new KeeperException.ConnectionLossException();
                        }
                        return version;
                    }
                };
        CompletedSnapshotStore store =
                createZooKeeperSnapshotStore(publisher, new SharedKvFileRegistry());
        CompletedSnapshot first = snapshot(root, bucket, 1L, shared, 100L);
        assertThat(store.addSyncIndexSnapshot(first, -1L, 0, 100L)).isEqualTo(100L);

        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 2L, null, 200L), 1L, 0, 90L))
                .isEqualTo(100L);
        assertThat(
                        zooKeeperClient
                                .getRecoverySnapshotSelection(bucket)
                                .get()
                                .data()
                                .snapshotIdForSIWReads())
                .isEqualTo(1L);
        assertThat(shared).exists();

        store.addSyncIndexSnapshot(snapshot(root, bucket, 3L, null, 300L), 2L, 0, 300L);
        assertThat(
                        zooKeeperClient
                                .getRecoverySnapshotSelection(bucket)
                                .get()
                                .data()
                                .snapshotIdForSIWReads())
                .isEqualTo(3L);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 1L)).isEmpty();
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 2L)).isEmpty();
        assertThat(shared).doesNotExist();
    }

    @Test
    void testLostResponseUsesDurableSIW(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(5L, 0);
        createLeader(bucket);
        ZooKeeperCompletedSnapshotHandleStore handles =
                new ZooKeeperCompletedSnapshotHandleStore(zooKeeperClient) {
                    @Override
                    public int updateRecoverySnapshot(
                            TableBucket bucket, long id, Long siw, Long previous, int epoch)
                            throws Exception {
                        super.updateRecoverySnapshot(
                                bucket, id, previous == -1L ? null : previous, previous, epoch);
                        throw new KeeperException.ConnectionLossException();
                    }
                };
        CompletedSnapshotStore store =
                new CompletedSnapshotStore(
                        2,
                        new SharedKvFileRegistry(),
                        Collections.emptyList(),
                        handles,
                        Runnable::run,
                        snapshot -> false);
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 1L, null, 100L), -1L, 0, 100L))
                .isZero();
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 2L, null, 200L), 1L, 0, 200L))
                .isEqualTo(100L);
    }

    @Test
    void testRejectedSnapshotCannotBecomeSIW(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(6L, 0);
        createLeader(bucket);
        Path shared = Files.write(root.resolve("shared.sst"), new byte[] {1});
        CompletedSnapshotStore store =
                new CompletedSnapshotStore(
                        2,
                        new SharedKvFileRegistry(Runnable::run),
                        Collections.emptyList(),
                        new ZooKeeperCompletedSnapshotHandleStore(zooKeeperClient),
                        Runnable::run,
                        snapshot -> false);
        store.addSyncIndexSnapshot(snapshot(root, bucket, 1L, shared, 100L), -1L, 0, 100L);
        assertThatThrownBy(
                        () ->
                                store.addSyncIndexSnapshot(
                                        snapshot(root, bucket, 2L, shared, 200L), -1L, 0, 200L))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 3L, null, 300L), 1L, 0, 200L))
                .isEqualTo(100L);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 2L)).isEmpty();
        assertThat(shared).exists();
    }

    @Test
    void testSelectionChangesDuringRetention(@TempDir Path root) throws Exception {
        TableBucket bucket = new TableBucket(7L, 0);
        createLeader(bucket);
        Path shared = Files.write(root.resolve("shared.sst"), new byte[] {1});
        ZooKeeperCompletedSnapshotHandleStore handles =
                new ZooKeeperCompletedSnapshotHandleStore(zooKeeperClient) {
                    @Override
                    public void remove(TableBucket bucket, long id, int version) throws Exception {
                        if (id == 1L) {
                            zooKeeperClient.updateRecoverySnapshot(bucket, 3L, 1L, 3L, 0);
                        }
                        super.remove(bucket, id, version);
                    }
                };
        CompletedSnapshotStore store =
                new CompletedSnapshotStore(
                        1,
                        new SharedKvFileRegistry(Runnable::run),
                        Collections.emptyList(),
                        handles,
                        Runnable::run,
                        snapshot -> false);
        store.addSyncIndexSnapshot(snapshot(root, bucket, 1L, null, 100L), -1L, 0, 100L);
        store.addSyncIndexSnapshot(snapshot(root, bucket, 2L, shared, 200L), 1L, 0, 100L);
        assertThat(store.addSyncIndexSnapshot(snapshot(root, bucket, 3L, null, 300L), 2L, 0, 300L))
                .isEqualTo(100L);
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 1L)).isPresent();
        assertThat(zooKeeperClient.getTableBucketSnapshot(bucket, 2L)).isEmpty();
        assertThat(shared).doesNotExist();
    }

    private void createLeader(TableBucket bucket) throws Exception {
        zooKeeperClient
                .getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(
                        ZkData.LeaderAndIsrZNode.path(bucket),
                        ZkData.LeaderAndIsrZNode.encode(new LeaderAndIsr(0, 0)));
    }

    private CompletedSnapshot snapshot(Path root, TableBucket bucket, long id, Path shared) {
        return snapshot(root, bucket, id, shared, 0L);
    }

    private CompletedSnapshot snapshot(
            Path root, TableBucket bucket, long id, Path shared, long offset) {
        return new CompletedSnapshot(
                bucket,
                id,
                new FsPath(root.resolve("snapshot-" + id).toUri()),
                KvSnapshotHandle.create(
                        shared == null
                                ? Collections.emptyList()
                                : Collections.singletonList(
                                        KvFileHandleAndLocalPath.of(
                                                new KvFileHandle(shared.toUri().toString(), 1L),
                                                "000001.sst")),
                        Collections.emptyList(),
                        0),
                offset,
                null,
                null);
    }

    @Nonnull
    private CompletedSnapshotStore createZooKeeperSnapshotStore(
            ZooKeeperClient zooKeeperClient, SharedKvFileRegistry sharedKvFileRegistry)
            throws Exception {
        ZooKeeperCompletedSnapshotHandleStore snapshotsInZooKeeper =
                new ZooKeeperCompletedSnapshotHandleStore(zooKeeperClient);
        return new CompletedSnapshotStore(
                1,
                sharedKvFileRegistry,
                Collections.emptyList(),
                snapshotsInZooKeeper,
                Executors.directExecutor(),
                (consumeKvSnapshotForBucket) -> false); // only retain the latest snapshot.
    }
}
