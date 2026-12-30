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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StorageException;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.local.LocalFileSystem;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.ZooKeeperUtils;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.server.zk.data.lake.LakeTable;
import org.apache.fluss.server.zk.data.lake.LakeTableSnapshot;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.function.RunnableWithException;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The UT for {@link LakeTableHelper}. */
class LakeTableHelperTest {

    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zookeeperClient;
    private static String remoteDataDir;

    @TempDir private Path tempDir;

    @BeforeAll
    static void beforeAll() {
        zookeeperClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
        remoteDataDir = zookeeperClient.getDefaultRemoteDataDir();
    }

    @AfterEach
    void afterEach() {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
    }

    @AfterAll
    static void afterAll() {
        zookeeperClient.close();
    }

    @Test
    void testRegisterLakeTableSnapshotCompatibility() throws Exception {
        // Create a ZooKeeperClient with REMOTE_DATA_DIR configuration
        Configuration conf = new Configuration();
        conf.setString(
                ConfigOptions.ZOOKEEPER_ADDRESS,
                ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().getConnectString());
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        LakeTableHelper lakeTableHelper = createHelper(zookeeperClient, Runnable::run);
        try (ZooKeeperClient zooKeeperClient =
                ZooKeeperUtils.startZookeeperClient(conf, NOPErrorHandler.INSTANCE)) {
            // first create a table
            long tableId = 1;
            TablePath tablePath = TablePath.of("test_db", "test_table");
            TableRegistration tableReg = createTableReg(tableId);
            zookeeperClient.registerTable(tablePath, tableReg);

            // Create a legacy version 1 LakeTableSnapshot (full data in ZK)
            long snapshotId = 1L;

            Map<TableBucket, Long> bucketLogEndOffset = new HashMap<>();
            bucketLogEndOffset.put(new TableBucket(tableId, 0), 100L);
            bucketLogEndOffset.put(new TableBucket(tableId, 1), 200L);

            LakeTableSnapshot lakeTableSnapshot =
                    new LakeTableSnapshot(snapshotId, bucketLogEndOffset);
            // Write version 1 format data(simulating old system behavior)
            LakeTableHelper.registerLakeTableSnapshotV1(
                    zookeeperClient, tableId, lakeTableSnapshot);

            // Verify version 1 data can be read
            Optional<LakeTable> optionalLakeTable = zooKeeperClient.getLakeTable(tableId);
            assertThat(optionalLakeTable).isPresent();
            LakeTable lakeTable = optionalLakeTable.get();
            assertThat(lakeTable.getOrReadLatestTableSnapshot()).isEqualTo(lakeTableSnapshot);

            // Test: Call upsertLakeTableSnapshot with new snapshot data
            // This should read the old version 1 data, merge it, and write as version 2
            Map<TableBucket, Long> newBucketLogEndOffset = new HashMap<>();
            newBucketLogEndOffset.put(new TableBucket(tableId, 0), 1500L); // Updated offset
            newBucketLogEndOffset.put(new TableBucket(tableId, 1), 2000L); // new offset

            long snapshot2Id = 2L;
            FsPath tieredOffsetsPath =
                    LakeTableHelper.storeLakeTableOffsetsFile(
                            tableReg.remoteDataDir,
                            tablePath,
                            new TableBucketOffsets(tableId, newBucketLogEndOffset));
            lakeTableHelper.registerLakeTableSnapshotV2(
                    tableId,
                    new LakeTable.LakeSnapshotMetadata(
                            snapshot2Id, tieredOffsetsPath, tieredOffsetsPath));

            // Verify: New version 2 data can be read
            Optional<LakeTable> optLakeTableAfter = zooKeeperClient.getLakeTable(tableId);
            assertThat(optLakeTableAfter).isPresent();
            LakeTable lakeTableAfter = optLakeTableAfter.get();
            assertThat(lakeTableAfter.getLatestLakeSnapshotMetadata())
                    .isNotNull(); // Version 2 has file path

            // Verify: The lake snapshot file exists
            FsPath snapshot2FileHandle =
                    lakeTableAfter.getLatestLakeSnapshotMetadata().getReadableOffsetsFilePath();
            FileSystem fileSystem = snapshot2FileHandle.getFileSystem();
            assertThat(fileSystem.exists(snapshot2FileHandle)).isTrue();

            Optional<LakeTableSnapshot> optMergedSnapshot =
                    zooKeeperClient.getLakeTableSnapshot(tableId, null);
            assertThat(optMergedSnapshot).isPresent();
            LakeTableSnapshot mergedSnapshot = optMergedSnapshot.get();

            // verify the snapshot should merge previous snapshot
            assertThat(mergedSnapshot.getSnapshotId()).isEqualTo(snapshot2Id);
            Map<TableBucket, Long> expectedBucketLogEndOffset = new HashMap<>(bucketLogEndOffset);
            expectedBucketLogEndOffset.putAll(newBucketLogEndOffset);
            assertThat(mergedSnapshot.getBucketLogEndOffset())
                    .isEqualTo(expectedBucketLogEndOffset);

            // add a new snapshot 3 again, verify snapshot
            long snapshot3Id = 3L;
            tieredOffsetsPath =
                    LakeTableHelper.storeLakeTableOffsetsFile(
                            tableReg.remoteDataDir,
                            tablePath,
                            new TableBucketOffsets(tableId, newBucketLogEndOffset));
            lakeTableHelper.registerLakeTableSnapshotV2(
                    tableId,
                    new LakeTable.LakeSnapshotMetadata(
                            snapshot3Id, tieredOffsetsPath, tieredOffsetsPath));
            // verify snapshot 3 is discarded
            assertThat(fileSystem.exists(snapshot2FileHandle)).isFalse();
        }
    }

    @Test
    void testRegisterLakeTableSnapshotWithRetention() throws Exception {
        LakeTableHelper lakeTableHelper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 1L;
        TablePath tablePath = TablePath.of("test_db", "retention_test");

        // --- Setup: Register table and initialize filesystem ---
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        FileSystem fs = LocalFileSystem.getSharedInstance();

        // 1. Create Snapshot 1 (ID=1)
        FsPath path1 = storeOffsetFile(tablePath, tableId, 100L);
        LakeTable.LakeSnapshotMetadata meta1 = new LakeTable.LakeSnapshotMetadata(1L, path1, path1);
        lakeTableHelper.registerLakeTableSnapshotV2(
                tableId, meta1, LakeCommitResult.KEEP_ALL_PREVIOUS);

        // 2. Create Snapshot 2 (ID=2)
        FsPath path2 = storeOffsetFile(tablePath, tableId, 200L);
        LakeTable.LakeSnapshotMetadata meta2 = new LakeTable.LakeSnapshotMetadata(2L, path2, path2);
        lakeTableHelper.registerLakeTableSnapshotV2(
                tableId, meta2, LakeCommitResult.KEEP_ALL_PREVIOUS);

        List<LakeTable.LakeSnapshotMetadata> metadatasAfterStep2 =
                zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas();
        assertThat(metadatasAfterStep2).hasSize(2);
        assertThat(metadatasAfterStep2)
                .extracting(LakeTable.LakeSnapshotMetadata::getSnapshotId)
                .containsExactly(1L, 2L);

        // --- Scenario A: earliestSnapshotIDToKeep = KEEP_LATEST (Aggressive Cleanup) ---
        // Expected behavior: Only the latest snapshot is retained; all previous ones are discarded.
        FsPath path3 = storeOffsetFile(tablePath, tableId, 300L);
        LakeTable.LakeSnapshotMetadata meta3 = new LakeTable.LakeSnapshotMetadata(3L, path3, path3);

        lakeTableHelper.registerLakeTableSnapshotV2(tableId, meta3, LakeCommitResult.KEEP_LATEST);

        // Verify physical files: 1 and 2 should be deleted, 3 must exist.
        assertThat(fs.exists(path1)).isFalse();
        assertThat(fs.exists(path2)).isFalse();
        assertThat(fs.exists(path3)).isTrue();
        // Verify metadata: Only 1 entry should remain in ZK.
        assertThat(zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .hasSize(1);

        // --- Scenario B: earliestSnapshotIDToKeep = KEEP_ALL_PREVIOUS (Infinite Retention) ---
        // Expected behavior: No previous snapshots are discarded regardless of history size.
        FsPath path4 = storeOffsetFile(tablePath, tableId, 400L);
        LakeTable.LakeSnapshotMetadata meta4 = new LakeTable.LakeSnapshotMetadata(4L, path4, path4);

        lakeTableHelper.registerLakeTableSnapshotV2(
                tableId, meta4, LakeCommitResult.KEEP_ALL_PREVIOUS);

        // Verify both snapshots 3 and 4 are preserved.
        assertThat(fs.exists(path3)).isTrue();
        assertThat(fs.exists(path4)).isTrue();
        assertThat(zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .hasSize(2);

        // --- Scenario C: earliestSnapshotIDToKeep = Specific ID (Positional Slicing) ---
        // Setup: Current history [3, 4], adding [5, 6].
        FsPath path5 = storeOffsetFile(tablePath, tableId, 500L);
        LakeTable.LakeSnapshotMetadata meta5 = new LakeTable.LakeSnapshotMetadata(5L, path5, path5);
        lakeTableHelper.registerLakeTableSnapshotV2(
                tableId, meta5, LakeCommitResult.KEEP_ALL_PREVIOUS);

        FsPath path6 = storeOffsetFile(tablePath, tableId, 600L);
        LakeTable.LakeSnapshotMetadata meta6 = new LakeTable.LakeSnapshotMetadata(6L, path6, path6);

        // Action: Set retention boundary to Snapshot 4.
        // Expected behavior: Snapshot 3 (before the boundary) is discarded; 4, 5, and 6 are kept.
        lakeTableHelper.registerLakeTableSnapshotV2(tableId, meta6, 4L);

        // Verify physical cleanup.
        assertThat(fs.exists(path3)).isFalse();
        assertThat(fs.exists(path4)).isTrue();
        assertThat(fs.exists(path5)).isTrue();
        assertThat(fs.exists(path6)).isTrue();

        // Verify metadata sequence in Zookeeper.
        assertThat(zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .extracting(LakeTable.LakeSnapshotMetadata::getSnapshotId)
                .containsExactly(4L, 5L, 6L);
    }

    @Test
    void testRegisterLakeTableSnapshotPreservesReferencedOffsets() throws Exception {
        LakeTableHelper helper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 1L;
        TablePath tablePath = TablePath.of("test_db", "shared_offsets");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));

        FsPath tieredPath = storeOffsetFile(tablePath, tableId, 100L);
        // Recovery registers only tiered offsets.
        helper.registerLakeTableSnapshotV2(
                tableId,
                new LakeTable.LakeSnapshotMetadata(1L, tieredPath, null),
                LakeCommitResult.KEEP_ALL_PREVIOUS);

        // Add readable offsets through normal registration, then replay the same registration.
        LakeTable.LakeSnapshotMetadata committed =
                new LakeTable.LakeSnapshotMetadata(1L, tieredPath, tieredPath);
        helper.registerLakeTableSnapshotV2(tableId, committed);
        helper.registerLakeTableSnapshotV2(tableId, committed);

        assertThat(zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .containsExactly(committed);
        LakeTableSnapshot expected =
                new LakeTableSnapshot(
                        1L, Collections.singletonMap(new TableBucket(tableId, 0), 100L));
        assertThat(zookeeperClient.getLakeTableSnapshot(tableId, null)).contains(expected);
        assertThat(
                        zookeeperClient
                                .getLakeTable(tableId)
                                .get()
                                .getOrReadLatestReadableTableSnapshot())
                .isEqualTo(expected);

        FsPath readablePath = storeOffsetFile(tablePath, tableId, 200L);
        helper.registerLakeTableSnapshotV2(
                tableId,
                new LakeTable.LakeSnapshotMetadata(2L, tieredPath, readablePath),
                LakeCommitResult.KEEP_ALL_PREVIOUS);
        // Snapshots 2 and 3 share both files through opposite offset fields.
        helper.registerLakeTableSnapshotV2(
                tableId,
                new LakeTable.LakeSnapshotMetadata(3L, readablePath, tieredPath),
                LakeCommitResult.KEEP_ALL_PREVIOUS);

        FsPath latestPath = storeOffsetFile(tablePath, tableId, 300L);
        // Snapshots 1 and 2 expire, but retained snapshot 3 still needs both files.
        helper.registerLakeTableSnapshotV2(
                tableId, new LakeTable.LakeSnapshotMetadata(4L, latestPath, latestPath), 3L);

        FileSystem fs = tieredPath.getFileSystem();
        assertThat(fs.exists(tieredPath)).isTrue();
        assertThat(fs.exists(readablePath)).isTrue();
        assertThat(fs.exists(latestPath)).isTrue();
        assertThat(zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas())
                .extracting(LakeTable.LakeSnapshotMetadata::getSnapshotId)
                .containsExactly(3L, 4L);

        // Once snapshot 3 expires, neither shared file has a remaining reference.
        helper.registerLakeTableSnapshotV2(
                tableId, new LakeTable.LakeSnapshotMetadata(5L, latestPath, latestPath));
        assertThat(fs.exists(tieredPath)).isFalse();
        assertThat(fs.exists(readablePath)).isFalse();
        assertThat(fs.exists(latestPath)).isTrue();
    }

    /**
     * A DV table's registrations form one linear index history: each applies to the latest
     * registered snapshot and never lowers the largest file id, which the coordinator reads from
     * the delta manifest and keeps in ZooKeeper.
     */
    @Test
    void testIndexRegistrationsFormOneLinearHistory() throws Exception {
        LakeTableHelper helper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 1L;
        TablePath tablePath = TablePath.of("test_db", "indexed");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        FsPath lakeDir = lakeDir(tablePath, tableId);

        String onUnregistered = emptyDelta(lakeDir, 0L, 0);
        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 1L, onUnregistered))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining(
                        "applies to snapshot 0, but the latest registered snapshot is -1");
        registerDelta(helper, tablePath, tableId, 1L, emptyDelta(lakeDir, -1L, 0));
        String m2 = emptyDelta(lakeDir, 1L, 5);
        registerDelta(helper, tablePath, tableId, 2L, m2);
        // the response was lost: registering the same delta again changes nothing
        registerDelta(helper, tablePath, tableId, 2L, m2);
        assertThat(history(tableId)).containsExactly(1L, 2L);

        String other = emptyDelta(lakeDir, 1L, 5);
        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 2L, other))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("is registered with the position index delta " + m2);
        // a stale writer whose base is not the latest snapshot
        String staleBase = emptyDelta(lakeDir, 1L, 6);
        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 3L, staleBase))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining(
                        "applies to snapshot 1, but the latest registered snapshot is 2");
        String lowerIds = emptyDelta(lakeDir, 2L, 4);
        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 3L, lowerIds))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("uses file ids up to 4, below the 5");
        registerDelta(helper, tablePath, tableId, 3L, emptyDelta(lakeDir, 2L, 5));
        assertThat(history(tableId)).containsExactly(1L, 2L, 3L);

        // keeping from a later snapshot drops the registrations before it
        String m4 = emptyDelta(lakeDir, 3L, 9);
        registerDelta(helper, tablePath, tableId, 4L, m4, 3L);
        assertThat(history(tableId)).containsExactly(3L, 4L);
        assertThat(zookeeperClient.getLakeTable(tableId).get().getLatestLakeSnapshotMetadata())
                .extracting(LakeTable.LakeSnapshotMetadata::getIndexRegistration)
                .isEqualTo(new LakeIndexRegistration(m4, 3L, 9L));
    }

    /**
     * An index registration that does not set the earliest snapshot to keep, or whose largest file
     * id is below {@link LakeIndexRegistration#NO_FILE_ID}, is refused and leaves the history
     * unchanged. File ids are 64-bit.
     */
    @Test
    void testIndexRegistrationThatWouldBreakTheHistoryIsRefused() throws Exception {
        LakeTableHelper helper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 2L;
        TablePath tablePath = TablePath.of("test_db", "indexed_checked");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        FsPath lakeDir = lakeDir(tablePath, tableId);
        String belowNoFileId = emptyDelta(lakeDir, -1L, -2L);
        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 1L, belowNoFileId))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("uses file ids up to -2, below the -1");
        assertThat(zookeeperClient.getLakeTable(tableId)).isEmpty();
        registerDelta(helper, tablePath, tableId, 1L, emptyDelta(lakeDir, -1L, 0));

        FsPath offsets = storeOffsetFile(tablePath, tableId, 20);
        String m2 = emptyDelta(lakeDir, 1L, 5);
        assertThatThrownBy(
                        () ->
                                helper.registerLakeTableSnapshotV2(
                                        tableInfo(tablePath, tableId),
                                        new LakeTable.LakeSnapshotMetadata(2L, offsets, offsets),
                                        null,
                                        new FlussPositionIndexStore(lakeDir),
                                        m2))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("does not say the earliest snapshot to keep");
        assertThat(history(tableId)).containsExactly(1L);

        registerDelta(
                helper,
                tablePath,
                tableId,
                2L,
                emptyDelta(lakeDir, 1L, (long) Integer.MAX_VALUE + 1));
        assertThat(history(tableId)).containsExactly(1L, 2L);
    }

    /**
     * Registering the same delta again is decided from ZooKeeper alone, and the largest file id of
     * the latest registration is kept there, so neither reads a registered delta manifest: both
     * still work after the manifest is gone.
     */
    @Test
    void testRegisteredDeltaManifestIsNotReadAgain() throws Exception {
        LakeTableHelper helper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 4L;
        TablePath tablePath = TablePath.of("test_db", "indexed_manifest_gone");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        FsPath lakeDir = lakeDir(tablePath, tableId);
        String m1 = emptyDelta(lakeDir, -1L, 5);
        registerDelta(helper, tablePath, tableId, 1L, m1);
        FsPath m1Path = new FsPath(m1);
        assertThat(m1Path.getFileSystem().delete(m1Path, false)).isTrue();

        registerDelta(helper, tablePath, tableId, 1L, m1);
        assertThatThrownBy(
                        () ->
                                registerDelta(
                                        helper, tablePath, tableId, 2L, emptyDelta(lakeDir, 1L, 4)))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("uses file ids up to 4, below the 5");
        registerDelta(helper, tablePath, tableId, 2L, emptyDelta(lakeDir, 1L, 5));
        assertThat(history(tableId)).containsExactly(1L, 2L);
    }

    /** A delta manifest of another table's position index is refused without being read. */
    @Test
    void testDeltaOfAnotherTableIsRefused() throws Exception {
        LakeTableHelper helper = createHelper(zookeeperClient, Runnable::run);
        long tableId = 5L;
        TablePath tablePath = TablePath.of("test_db", "indexed_foreign");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        String foreign = emptyDelta(lakeDir(TablePath.of("test_db", "indexed_other"), 6L), -1L, 0);

        assertThatThrownBy(() -> registerDelta(helper, tablePath, tableId, 1L, foreign))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("is not a delta manifest of the position index");
        assertThat(zookeeperClient.getLakeTable(tableId)).isEmpty();
    }

    /**
     * The same registration races itself on a table without a lake snapshot, so the later one fails
     * to create the lake table. Its retry finds the snapshot registered and changes nothing.
     */
    @Test
    void testRacingIdenticalIndexRegistrationsRegisterOne() throws Exception {
        long tableId = 3L;
        TablePath tablePath = TablePath.of("test_db", "indexed_racing_itself");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        String manifest = emptyDelta(lakeDir(tablePath, tableId), -1L, 0);
        LakeTableHelper other = createHelper(zookeeperClient, Runnable::run);
        LakeTableHelper racing =
                racingHelper(() -> registerDelta(other, tablePath, tableId, 1L, manifest));

        assertThatThrownBy(() -> registerDelta(racing, tablePath, tableId, 1L, manifest))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("changed while lake snapshot 1 was being registered");
        registerDelta(racing, tablePath, tableId, 1L, manifest);
        assertThat(history(tableId)).containsExactly(1L);
    }

    /**
     * Two deltas on one base race. The later one fails to update the lake table, and its retry is
     * refused for its stale base.
     */
    @Test
    void testRacingIndexRegistrationsOnOneBaseRegisterOne() throws Exception {
        long tableId = 8L;
        TablePath tablePath = TablePath.of("test_db", "indexed_racing");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        FsPath lakeDir = lakeDir(tablePath, tableId);
        LakeTableHelper other = createHelper(zookeeperClient, Runnable::run);
        registerDelta(other, tablePath, tableId, 1L, emptyDelta(lakeDir, -1L, 0));
        String m2 = emptyDelta(lakeDir, 1L, 0);
        LakeTableHelper racing =
                racingHelper(() -> registerDelta(other, tablePath, tableId, 2L, m2));

        String m3 = emptyDelta(lakeDir, 1L, 0);
        assertThatThrownBy(() -> registerDelta(racing, tablePath, tableId, 3L, m3))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("changed while lake snapshot 3 was being registered");
        assertThatThrownBy(() -> registerDelta(racing, tablePath, tableId, 3L, m3))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining(
                        "applies to snapshot 1, but the latest registered snapshot is 2");
        assertThat(history(tableId)).containsExactly(1L, 2L);
    }

    /**
     * A registration without a position index that loses a race is refused with an error that is
     * not retriable, as a retry could discard the snapshot registered in between.
     */
    @Test
    void testRacingRegistrationWithoutIndexIsRefused() throws Exception {
        long tableId = 7L;
        TablePath tablePath = TablePath.of("test_db", "racing");
        zookeeperClient.registerTable(tablePath, createTableReg(tableId));
        LakeTableHelper other = createHelper(zookeeperClient, Runnable::run);
        FsPath first = storeOffsetFile(tablePath, tableId, 10);
        other.registerLakeTableSnapshotV2(
                tableId, new LakeTable.LakeSnapshotMetadata(1L, first, first));

        FsPath winner = storeOffsetFile(tablePath, tableId, 30);
        LakeTableHelper racing =
                racingHelper(
                        () ->
                                other.registerLakeTableSnapshotV2(
                                        tableId,
                                        new LakeTable.LakeSnapshotMetadata(3L, winner, winner)));
        FsPath late = storeOffsetFile(tablePath, tableId, 20);
        assertThatThrownBy(
                        () ->
                                racing.registerLakeTableSnapshotV2(
                                        tableId,
                                        new LakeTable.LakeSnapshotMetadata(2L, late, late)))
                .isInstanceOf(FlussRuntimeException.class)
                .isNotInstanceOf(RetriableException.class)
                .hasMessageContaining("changed while lake snapshot 2 was being registered");
        assertThat(history(tableId)).containsExactly(3L);
        assertThat(winner.getFileSystem().exists(winner)).isTrue();
    }

    private static LakeTableHelper createHelper(ZooKeeperClient zkClient, Executor executor) {
        return new LakeTableHelper(zkClient, new PositionIndexRetentionManager(zkClient, executor));
    }

    /** A helper that runs {@code competing} once, just before its first write of a lake table. */
    private static LakeTableHelper racingHelper(RunnableWithException competing) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIR, remoteDataDir);
        return createHelper(
                new ZooKeeperClient(zookeeperClient.getCuratorFrameworkWrapper(), conf) {
                    private boolean raced;

                    @Override
                    public boolean tryWriteLakeTable(
                            long tableId, LakeTable lakeTable, @Nullable Integer zkVersion)
                            throws Exception {
                        if (!raced) {
                            raced = true;
                            competing.run();
                        }
                        return super.tryWriteLakeTable(tableId, lakeTable, zkVersion);
                    }
                },
                Runnable::run);
    }

    /**
     * Registers a snapshot with the delta of {@code manifest}, reading it as the coordinator does.
     */
    private void registerDelta(
            LakeTableHelper helper,
            TablePath tablePath,
            long tableId,
            long snapshotId,
            String manifest)
            throws Exception {
        registerDelta(
                helper,
                tablePath,
                tableId,
                snapshotId,
                manifest,
                LakeCommitResult.KEEP_ALL_PREVIOUS);
    }

    private void registerDelta(
            LakeTableHelper helper,
            TablePath tablePath,
            long tableId,
            long snapshotId,
            String manifest,
            long earliestToKeep)
            throws Exception {
        FsPath offsets = storeOffsetFile(tablePath, tableId, snapshotId * 10);
        helper.registerLakeTableSnapshotV2(
                tableInfo(tablePath, tableId),
                new LakeTable.LakeSnapshotMetadata(snapshotId, offsets, offsets),
                earliestToKeep,
                new FlussPositionIndexStore(lakeDir(tablePath, tableId)),
                manifest);
    }

    private static TableInfo tableInfo(TablePath path, long tableId) {
        return TableInfo.of(path, tableId, 1, DATA1_TABLE_DESCRIPTOR_PK, remoteDataDir, 0L, 0L);
    }

    /** The table's remote lake directory, which holds its position index. */
    private static FsPath lakeDir(TablePath tablePath, long tableId) {
        return FlussPaths.remoteLakeTableSnapshotDir(remoteDataDir, tablePath, tableId);
    }

    /** Writes an empty position index delta on {@code base}, and returns its delta manifest. */
    private static String emptyDelta(FsPath lakeDir, long base, long maxFileId) throws IOException {
        try (IndexDeltaWriter delta =
                new FlussPositionIndexStore(lakeDir)
                        .newDelta(new PositionIndexDeltaBase(base, maxFileId))) {
            return delta.finish().getManifest();
        }
    }

    @ParameterizedTest
    @CsvSource({"true, 0", "false, 0", "false, 1", "false, 2"})
    void testRetentionNeedsCheckpointsOfLivePartitions(
            boolean idleCheckpoint, int expiredPartitions) throws Exception {
        long tableId = 43;
        TablePath path =
                TablePath.of("test_db", "retention_" + idleCheckpoint + "_" + expiredPartitions);
        zookeeperClient.registerTable(path, createTableReg(tableId));
        FsPath dir = lakeDir(path, tableId);
        FlussPositionIndexStore store = new FlussPositionIndexStore(dir);
        List<Runnable> tasks = new ArrayList<>();
        TableInfo table =
                TableInfo.of(
                        path,
                        tableId,
                        1,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .fromSchema(DATA1_SCHEMA)
                                                .primaryKey("a", "b")
                                                .build())
                                .partitionedBy("b")
                                .distributedBy(1, "a")
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                                .build(),
                        remoteDataDir,
                        0L,
                        0L);
        TableBucket a = new TableBucket(tableId, 11L, 0);
        TableBucket b = new TableBucket(tableId, 22L, 0);
        PartitionAssignment assignment =
                new PartitionAssignment(
                        tableId, Collections.singletonMap(0, BucketAssignment.of(0)));
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                11L, "p1", assignment, remoteDataDir, path, tableId, 1);
        zookeeperClient.registerPartitionAssignmentAndMetadata(
                22L, "p2", assignment, remoteDataDir, path, tableId, 1);
        List<RegisteredIndexDelta> deltas = new ArrayList<>();
        LakeTableHelper helper = createHelper(zookeeperClient, tasks::add);
        Map<TableBucket, Long> offsets = new HashMap<>();
        offsets.put(b, 1L);
        long base = -1;
        for (int i = 1; i <= 21; i++) {
            if (i == 20) {
                // A new coordinator must still schedule the check at R20.
                helper = createHelper(zookeeperClient, tasks::add);
            }
            long id = 100 - i; // registration order, not the numeric order of snapshot IDs
            offsets.put(a, (long) i);
            FsPath file =
                    LakeTableHelper.storeLakeTableOffsetsFile(
                            remoteDataDir, path, new TableBucketOffsets(tableId, offsets));
            String manifest = emptyDelta(dir, base, i);
            LakeTable.LakeSnapshotMetadata snapshot =
                    new LakeTable.LakeSnapshotMetadata(id, file, file);
            deltas.add(new RegisteredIndexDelta(base, id, manifest));
            helper.registerLakeTableSnapshotV2(table, snapshot, base, store, manifest);
            helper.registerLakeTableSnapshotV2(table, snapshot, base, store, manifest);
            assertThat(tasks).hasSize(i < 20 ? 0 : 1);
            base = id;
        }

        // R21 succeeds while the check triggered by R20 is still pending.
        assertThat(history(tableId)).hasSize(21);
        IndexCheckpoint firstOfA =
                store.writeCheckpoint(deltas.get(0), a, localCheckpoint("1.sst", "2.sst"), null);
        store.writeCheckpoint(deltas.get(16), a, localCheckpoint("2.sst", "3.sst"), firstOfA);
        if (idleCheckpoint) {
            store.writeCheckpoint(deltas.get(19), b, localCheckpoint("1.sst"), null);
        }
        if (expiredPartitions > 0) {
            store.writeCheckpoint(deltas.get(0), b, localCheckpoint("1.sst"), null);
            // The old ID remains in the offsets even when the partition name is reused.
            zookeeperClient.deletePartition(path, "p2");
            zookeeperClient.deletePartitionAssignment(22L);
            zookeeperClient.registerPartitionAssignmentAndMetadata(
                    33L, "p2", assignment, remoteDataDir, path, tableId, 1);
        }
        if (expiredPartitions == 2) {
            zookeeperClient.deletePartition(path, "p1");
            zookeeperClient.deletePartitionAssignment(11L);
        }

        int version = zookeeperClient.getLakeTableWithVersion(tableId).get().zkVersion();
        tasks.remove(0).run();
        assertThat(zookeeperClient.getLakeTableWithVersion(tableId).get().zkVersion())
                .isEqualTo(version);
        assertThat(store.getCheckpoint(a, deltas.get(0))).isNotNull();

        // R22 applies the result in the same write that registers its own delta.
        offsets.put(expiredPartitions == 2 ? new TableBucket(tableId, 33L, 0) : a, 22L);
        FsPath file =
                LakeTableHelper.storeLakeTableOffsetsFile(
                        remoteDataDir, path, new TableBucketOffsets(tableId, offsets));
        helper.registerLakeTableSnapshotV2(
                table,
                new LakeTable.LakeSnapshotMetadata(78L, file, file),
                base,
                store,
                emptyDelta(dir, base, 22));
        assertThat(zookeeperClient.getLakeTableWithVersion(tableId).get().zkVersion())
                .isEqualTo(version + 1);
        if (!idleCheckpoint && expiredPartitions == 0) {
            assertThat(history(tableId)).hasSize(22);
            assertThat(tasks).isEmpty();
            assertThat(store.getCheckpoint(a, deltas.get(0))).isNotNull();
            return;
        }
        // File deletion runs only after the registration has succeeded.
        assertThat(store.getCheckpoint(a, deltas.get(0))).isNotNull();
        assertThat(tasks).hasSize(1);
        tasks.remove(0).run();
        assertThatThrownBy(() -> store.readDeltaManifest(deltas.get(0).getManifest()))
                .isInstanceOf(IOException.class);
        assertThat(store.getCheckpoint(a, deltas.get(0))).isNull();
        assertThat(store.getCheckpoint(b, deltas.get(0))).isNull();
        if (expiredPartitions == 2) {
            // Keep R20, its two predecessors and both newer registrations.
            assertThat(history(tableId)).containsExactly(82L, 81L, 80L, 79L, 78L);
            assertThat(store.getCheckpoint(a, deltas.get(16))).isNull();
            assertThat(sharedSsts(dir, a)).isEmpty();
            assertThat(sharedSsts(dir, b)).isEmpty();
        } else {
            // A's R17 is the oldest checkpoint, so R15 (snapshot 85) and later survive.
            assertThat(history(tableId)).containsExactly(85L, 84L, 83L, 82L, 81L, 80L, 79L, 78L);
            // both SSTs of A's R17
            assertThat(sharedSsts(dir, a)).hasSize(2);
            assertThat(sharedSsts(dir, b)).hasSize(idleCheckpoint ? 1 : 0);
            store.readCheckpoint(store.getCheckpoint(a, deltas.get(16)), tempDir.toFile()).close();
            assertThat(store.readDeltaManifest(deltas.get(14).getManifest())).isNotNull();
        }
        if (idleCheckpoint) {
            assertThat(store.getCheckpoint(b, deltas.get(19))).isNotNull();
        }
        assertThat(store.readDeltaManifest(deltas.get(17).getManifest())).isNotNull();
    }

    private LocalBucketCheckpoint localCheckpoint(String... files) throws IOException {
        Path dir = Files.createTempDirectory(tempDir, "checkpoint");
        for (String file : files) {
            Files.createFile(dir.resolve(file));
        }
        return new LocalBucketCheckpoint(dir.toFile(), Collections.emptyMap());
    }

    private static String[] sharedSsts(FsPath lakeDir, TableBucket bucket) {
        String partition = bucket.getPartitionId() == null ? "" : bucket.getPartitionId() + "/";
        return new File(
                        lakeDir.toUri().getPath(),
                        "rowPos/shared/" + partition + bucket.getBucket())
                .list();
    }

    private static List<Long> history(long tableId) throws Exception {
        List<Long> ids = new ArrayList<>();
        for (LakeTable.LakeSnapshotMetadata m :
                zookeeperClient.getLakeTable(tableId).get().getLakeSnapshotMetadatas()) {
            ids.add(m.getSnapshotId());
        }
        return ids;
    }

    /** Helper to store offset files and return the FsPath. */
    private static FsPath storeOffsetFile(TablePath path, long tableId, long offset)
            throws Exception {
        Map<TableBucket, Long> offsets = new HashMap<>();
        offsets.put(new TableBucket(tableId, 0), offset);
        return LakeTableHelper.storeLakeTableOffsetsFile(
                remoteDataDir, path, new TableBucketOffsets(tableId, offsets));
    }

    /** Helper to create a basic TableRegistration. */
    private TableRegistration createTableReg(long tableId) {
        return new TableRegistration(
                tableId,
                "test",
                Collections.emptyList(),
                new TableDescriptor.TableDistribution(1, Collections.singletonList("a")),
                Collections.emptyMap(),
                Collections.emptyMap(),
                remoteDataDir,
                System.currentTimeMillis(),
                System.currentTimeMillis());
    }
}
