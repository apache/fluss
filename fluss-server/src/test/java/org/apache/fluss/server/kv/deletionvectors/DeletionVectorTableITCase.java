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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.CommitLakeTableSnapshotRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.rpc.messages.PbLakeDvEntry;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.json.TableBucketOffsets;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static org.apache.fluss.fs.utils.FileSystemUtils.writeBytes;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.testutils.KvTestUtils.assertLookupResponse;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newLookupRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests a table with deletion vectors through a leader change. */
class DeletionVectorTableITCase {

    @RegisterExtension
    static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3)
                                    // KV snapshots are taken by the test only
                                    .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1))
                                    // for the test that reads the remote log
                                    .set(
                                            ConfigOptions.LOG_SEGMENT_FILE_SIZE,
                                            MemorySize.parse("1kb"))
                                    .set(
                                            ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION,
                                            Duration.ofSeconds(1))
                                    .set(
                                            ConfigOptions.LOG_REPLICA_MAX_LAG_TIME,
                                            Duration.ofSeconds(5)))
                    .build();

    // the test writes keys k1 to k4
    private static final int KEYS = 4;

    private final TestTableNames tableNames = new TestTableNames();
    private final KvRecordFactory records = KvRecordFactory.of(DATA1_ROW_TYPE);
    // the table's own encoding, which a new leader's log replay uses
    private KeyEncoder keyEncoder;
    // the largest data file id in the lake snapshots of the test's table
    private long maxFileId = LakeIndexRegistration.NO_FILE_ID;

    @Test
    void testVersionOffsetsSurviveALeaderChange() throws Exception {
        TableBucket tb = createTableBucket("dv");
        long tableId = tb.getTableId();
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);

        // k1, k2, k3 inserted at 0, 1, 2; k1 updated (-U at 3, +U at 4); k2 deleted at 5
        put(gateway, tableId, upsert(1, "a"), upsert(2, "b"), upsert(3, "c"));
        put(gateway, tableId, upsert(1, "a2"), delete(2));
        Replica replica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
        KvTablet kv = replica.getKvTablet();
        assertThat(kv.getKvValueLayout()).isSameAs(KvValueLayout.TAGGED);
        assertVersions(replica, 4L, null, 2L);
        assertThat(pendingDeletes(kv)).containsExactly("k1@4 supersedes 0", "k2@5 supersedes 1");
        // k1's version 0 and k2's version 1
        assertDeletionVectors(gateway, tb, replica.getLocalLogEndOffset(), 0, 1);
        assertThatThrownBy(() -> getDeletionVectors(gateway, tb, 5L).get())
                .rootCause()
                .isInstanceOf(DeletionVectorsNotReadyException.class);
        int follower = (leader + 1) % 3;
        assertThatThrownBy(
                        () ->
                                getDeletionVectors(
                                                FLUSS_CLUSTER_EXTENSION
                                                        .newTabletServerClientForNode(follower),
                                                tb,
                                                null)
                                        .get())
                .rootCause()
                .isInstanceOf(NotLeaderOrFollowerException.class);
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tb);

        // only in the log after the snapshot: k3 updated (-U at 6, +U at 7), k4 inserted at 8
        put(gateway, tableId, upsert(3, "c2"), upsert(4, "d"));
        assertVersions(replica, 4L, null, 7L, 8L);

        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            Replica newReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
            int newLeader = newReplica.getLeaderId();
            assertThat(newLeader).isNotEqualTo(leader);
            waitUntil(
                    () -> newReplica.getKvTablet() != null,
                    Duration.ofMinutes(1),
                    "The new leader did not open its KV tablet.");
            TabletServerGateway newGateway =
                    FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(newLeader);
            KvTablet restored = newReplica.getKvTablet();
            assertThat(restored.getKvValueLayout()).isSameAs(KvValueLayout.TAGGED);
            // the snapshot's values and the replayed log tail keep their versions
            assertVersions(newReplica, 4L, null, 7L, 8L);

            // k1's update (-U at 9, +U at 10) supersedes its version 4 from the KV snapshot.
            // k4's update (-U at 11, +U at 12) supersedes its version 8 from the replayed log.
            put(newGateway, tableId, upsert(1, "a3"), upsert(4, "d2"));
            assertVersions(newReplica, 10L, null, 7L, 12L);
            // the ones from before the leader change are rebuilt
            assertThat(pendingDeletes(restored))
                    .containsExactly(
                            "k1@4 supersedes 0",
                            "k2@5 supersedes 1",
                            "k3@7 supersedes 2",
                            "k1@10 supersedes 4",
                            "k4@12 supersedes 8");
            assertDeletionVectors(newGateway, tb, newReplica.getLocalLogEndOffset(), 0, 1, 2, 4, 8);
            assertLookups(newGateway, tableId, "a3", null, "c2", "d2");
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
        }
    }

    /** A leader follows the registered lake snapshots, and a new leader starts from the latest. */
    @Test
    void testLeadersLoadLatestLakeSnapshot() throws Exception {
        TableBucket tb = createTableBucket("dv_snapshots");
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
        put(gateway, tb.getTableId(), upsert(1, "a"), upsert(2, "b"));

        commitLakeSnapshot(tb, 7, LakeIndexRegistration.EMPTY_LAKE, 2, "file1", 1, 2);
        waitUntil(
                () -> getDeletionVectors(gateway, tb, null).get().getReadableSnapshotId() == 7,
                Duration.ofMinutes(1),
                "The leader did not load the snapshot.");
        // k2's row in the lake is outdated
        put(gateway, tb.getTableId(), upsert(2, "b2"));
        GetDeletionVectorsResponse response = getDeletionVectors(gateway, tb, 7L).get();
        assertThat(response.getLogStartOffset()).isEqualTo(2);
        assertThat(response.getLakeDvEntriesList()).hasSize(1);
        assertThat(response.getLakeDvEntryAt(0).getFilePath()).isEqualTo("file1");

        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            Replica newReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
            int newLeader = newReplica.getLeaderId();
            assertThat(newLeader).isNotEqualTo(leader);
            // it finds k2's row in the snapshot's index
            GetDeletionVectorsResponse rebuilt =
                    waitForDeletionVectors(
                            FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(newLeader), tb);
            assertThat(rebuilt.toByteArray()).isEqualTo(response.toByteArray());
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
        }
    }

    /** The coordinator drops old lake snapshots, as the leader writes checkpoints. */
    @Test
    void testNewLeaderStartsFromCheckpoint() throws Exception {
        TableBucket tb = createTableBucket("dv_checkpoints");
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
        put(gateway, tb.getTableId(), upsert(1, "a"), upsert(2, "b"));
        commitLakeSnapshot(tb, 0, LakeIndexRegistration.EMPTY_LAKE, 2, "file0", 1, 2);
        AtomicLong lastSnapshotId = new AtomicLong();
        waitUntil(
                () -> {
                    long snapshotId = lastSnapshotId.incrementAndGet();
                    // k2 stays in file0
                    commitLakeSnapshot(tb, snapshotId, snapshotId - 1, 2, "file" + snapshotId, 1);
                    return registeredSnapshots(tb).get(0).getSnapshotId() > 0;
                },
                Duration.ofMinutes(1),
                "No lake snapshot is dropped.");
        put(gateway, tb.getTableId(), upsert(2, "b2"));

        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            Replica newReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
            GetDeletionVectorsResponse response =
                    waitForDeletionVectors(
                            FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(
                                    newReplica.getLeaderId()),
                            tb);
            assertThat(response.getReadableSnapshotId()).isEqualTo(lastSnapshotId.get());
            // the remaining deltas don't have k2, so its row comes from the checkpoint
            assertThat(response.getLakeDvEntriesList()).hasSize(1);
            PbLakeDvEntry lakeDvEntry = response.getLakeDvEntryAt(0);
            assertThat(lakeDvEntry.getFilePath()).isEqualTo("file0");
            assertThat(deserialize(lakeDvEntry.getDeletedPositionsBitmap()).toArray())
                    .containsExactly(1);
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
        }
    }

    /** A new leader also reads the changes that only the remote log still has. */
    @Test
    void testNewLeaderReadsRemoteLog() throws Exception {
        TableBucket tb = createTableBucket("dv_remote_log");
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(tb);
        TabletServerGateway gateway = FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader);
        // a few log segments, of which the server uploads one per second
        int puts = 12;
        for (int i = 0; i < puts; i++) {
            put(gateway, tb.getTableId(), upsert(1, "a" + i));
        }
        FLUSS_CLUSTER_EXTENSION.waitUntilSomeLogSegmentsCopyToRemote(tb);
        // the local logs keep what is not in a KV snapshot
        FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tb);
        for (int server = 0; server < 3; server++) {
            LogTablet log =
                    FLUSS_CLUSTER_EXTENSION
                            .getTabletServerById(server)
                            .getReplicaManager()
                            .getReplicaOrException(tb)
                            .getLogTablet();
            waitUntil(
                    () -> log.localLogStartOffset() > 0,
                    Duration.ofMinutes(1),
                    "The local log still starts at 0.");
        }

        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            Replica newReplica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb);
            TabletServerGateway newGateway =
                    FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(newReplica.getLeaderId());
            waitForDeletionVectors(newGateway, tb);
            // the insert at 0, then a -U and +U for each update; only the last +U is live
            assertDeletionVectors(
                    newGateway,
                    tb,
                    2 * puts - 1,
                    LongStream.range(0, puts - 1).map(update -> 2 * update).toArray());
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
        }
    }

    private static List<LakeSnapshotMetadata> registeredSnapshots(TableBucket tb) throws Exception {
        return FLUSS_CLUSTER_EXTENSION
                .getZooKeeperClient()
                .getLakeTable(tb.getTableId())
                .get()
                .getLakeSnapshotMetadatas();
    }

    /**
     * Registers a lake snapshot with one new data file, which has the rows of {@code keys} in this
     * order.
     */
    private void commitLakeSnapshot(
            TableBucket tb,
            long snapshotId,
            long baseSnapshotId,
            long readableOffset,
            String dataFile,
            int... keys)
            throws Exception {
        FsPath lakeTableDir =
                FlussPaths.remoteLakeTableSnapshotDir(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb).getTableInfo(),
                        new Configuration());
        PositionIndexStore store = new FlussPositionIndexStore(lakeTableDir);
        String manifest;
        try (StagedBucketWriter bucketWriter = store.stageBucket(tb, baseSnapshotId);
                IndexDeltaWriter deltaWriter =
                        store.newDelta(new PositionIndexDeltaBase(baseSnapshotId, maxFileId))) {
            for (int i = 0; i < keys.length; i++) {
                bucketWriter.put(key(keys[i]), new FilePos(0, i));
            }
            bucketWriter.addFile(0, dataFile);
            deltaWriter.addStagedBucket(bucketWriter.finish());
            LakeIndexRegistration registration = deltaWriter.finish();
            manifest = registration.getManifest();
            maxFileId = registration.getMaxFileId();
        }
        FsPath offsets = new FsPath(lakeTableDir, snapshotId + ".offsets");
        writeBytes(
                offsets,
                new TableBucketOffsets(
                                tb.getTableId(), Collections.singletonMap(tb, readableOffset))
                        .toJsonBytes(),
                FileSystem.WriteMode.OVERWRITE);
        CommitLakeTableSnapshotRequest request = new CommitLakeTableSnapshotRequest();
        // the coordinator notifies the leaders of the tables in here
        request.addTablesReq()
                .setTableId(tb.getTableId())
                .setSnapshotId(snapshotId)
                .addBucketsReq()
                .setBucketId(tb.getBucket())
                .setLogEndOffset(readableOffset);
        request.addLakeTableSnapshotMetadata()
                .setTableId(tb.getTableId())
                .setSnapshotId(snapshotId)
                .setTieredBucketOffsetsFilePath(offsets.toString())
                .setReadableBucketOffsetsFilePath(offsets.toString())
                .setPositionIndexDeltaManifestPath(manifest)
                .setEarliestSnapshotIdToKeep(LakeCommitResult.KEEP_ALL_PREVIOUS);
        assertThat(
                        FLUSS_CLUSTER_EXTENSION
                                .newCoordinatorClient()
                                .commitLakeTableSnapshot(request)
                                .get()
                                .getTableRespAt(0)
                                .hasErrorCode())
                .isFalse();
    }

    /** Creates a table with one bucket, and sets {@link #keyEncoder}. */
    private TableBucket createTableBucket(String tableName) throws Exception {
        TableBucket tb = new TableBucket(createTable(tableNames.tablePath("dv_db", tableName)), 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(tb);
        TableInfo tableInfo = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(tb).getTableInfo();
        keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        tableInfo.getRowType(),
                        tableInfo.getPhysicalPrimaryKeys(),
                        tableInfo.getTableConfig(),
                        tableInfo.isDefaultBucketKey());
        return tb;
    }

    /** Creates the table without the validation that refuses deletion vectors for now. */
    private static long createTable(TablePath path) throws Exception {
        MetadataManager manager = FLUSS_CLUSTER_EXTENSION.getMetadataManager();
        manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DATA1_SCHEMA_PK)
                        .distributedBy(1, "a")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                KvValueLayout.TAGGED.version())
                        .build()
                        .withReplicationFactor(3);
        return manager.createTable(
                path,
                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                descriptor,
                TableAssignment.builder().add(0, BucketAssignment.of(0, 1, 2)).build(),
                false);
    }

    /** Asserts the version offset of each key's flushed value, null if the key has none. */
    private void assertVersions(Replica replica, @Nullable Long... versionOffsets)
            throws Exception {
        KvTablet kv = replica.getKvTablet();
        long logEnd = replica.getLocalLogEndOffset();
        waitUntil(
                () -> kv.getFlushedLogOffset() >= logEnd,
                Duration.ofMinutes(1),
                "The KV did not flush up to " + logEnd);
        for (int k = 1; k <= versionOffsets.length; k++) {
            byte[] raw = kv.getRocksDBKv().get(key(k));
            Long expected = versionOffsets[k - 1];
            if (expected == null) {
                assertThat(raw).as("k%s", k).isNull();
                continue;
            }
            assertThat(KvValueLayout.TAGGED.readValueTag(raw)).as("k%s", k).isEqualTo(expected);
        }
    }

    /** Returns the pending deletes; {@link #assertVersions} waits for the flushes first. */
    private List<String> pendingDeletes(KvTablet kv) throws IOException {
        return DeletionVectorsTestUtils.stored(
                kv.getDeletionVectorManager().pendingDeletesStore(), key -> "k" + keyIndex(key));
    }

    /**
     * Asserts the deletion vectors on the empty lake. They cover {@code logEndOffset} at once,
     * since {@link #put} waits for its acknowledgement.
     */
    private static void assertDeletionVectors(
            TabletServerGateway gateway,
            TableBucket tb,
            long logEndOffset,
            long... logDeletionVector)
            throws Exception {
        GetDeletionVectorsResponse response = getDeletionVectors(gateway, tb, null).get();
        assertThat(response.getLogEndOffset()).isEqualTo(logEndOffset);
        assertThat(response.getReadableSnapshotId()).isEqualTo(-1);
        assertThat(response.getLogStartOffset()).isZero();
        assertThat(response.getLakeDvEntriesList()).isEmpty();
        assertThat(deserialize(response.getLogDvBitmap()).toArray())
                .containsExactly(logDeletionVector);
    }

    private static Roaring64NavigableMap deserialize(byte[] bytes) throws IOException {
        Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
        bitmap.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes)));
        return bitmap;
    }

    private static GetDeletionVectorsResponse waitForDeletionVectors(
            TabletServerGateway gateway, TableBucket tb) {
        return waitValue(
                () -> {
                    try {
                        return Optional.of(getDeletionVectors(gateway, tb, null).get());
                    } catch (ExecutionException e) {
                        assertThat(e)
                                .rootCause()
                                .isInstanceOfAny(
                                        DeletionVectorsNotReadyException.class,
                                        NotLeaderOrFollowerException.class);
                        return Optional.empty();
                    }
                },
                Duration.ofMinutes(1),
                "The deletion vectors are not ready.");
    }

    private static CompletableFuture<GetDeletionVectorsResponse> getDeletionVectors(
            TabletServerGateway gateway, TableBucket tb, @Nullable Long lakeSnapshotId) {
        GetDeletionVectorsRequest request =
                new GetDeletionVectorsRequest()
                        .setTableId(tb.getTableId())
                        .setBucketId(tb.getBucket());
        if (lakeSnapshotId != null) {
            request.setRequestedSnapshotId(lakeSnapshotId);
        }
        return gateway.getDeletionVectors(request);
    }

    private void assertLookups(
            TabletServerGateway gateway, long tableId, @Nullable String... values)
            throws Exception {
        for (int k = 1; k <= values.length; k++) {
            assertLookupResponse(
                    gateway.lookup(newLookupRequest(tableId, 0, key(k))).get(),
                    values[k - 1] == null
                            ? null
                            : ValueEncoder.encodeValue(
                                    DEFAULT_SCHEMA_ID,
                                    compactedRow(DATA1_ROW_TYPE, new Object[] {k, values[k - 1]})));
        }
    }

    private byte[] key(int k) {
        return keyEncoder.encodeKey(row(k, ""));
    }

    private int keyIndex(byte[] key) {
        for (int k = 1; k <= KEYS; k++) {
            if (Arrays.equals(key(k), key)) {
                return k;
            }
        }
        throw new IllegalArgumentException("Unknown key " + Arrays.toString(key));
    }

    private KvRecord upsert(int k, String value) {
        return records.ofRecord(key(k), new Object[] {k, value});
    }

    private KvRecord delete(int k) {
        return records.ofRecord(key(k), null);
    }

    private static void put(TabletServerGateway gateway, long tableId, KvRecord... records)
            throws Exception {
        PutKvResponse response =
                gateway.putKv(
                                newPutKvRequest(
                                        tableId,
                                        0,
                                        -1,
                                        KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID)
                                                .ofRecords(Arrays.asList(records))))
                        .get();
        assertThat(response.getBucketsRespsList().get(0).hasErrorCode()).isFalse();
    }
}
