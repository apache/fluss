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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.StopReplicaData;
import org.apache.fluss.server.entity.StopReplicaResultForBucket;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.checkpoint.OffsetCheckpointFile;
import org.apache.fluss.server.testutils.ServerTestTags;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.ANOTHER_DATA1;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.replica.ReplicaManager.HIGH_WATERMARK_CHECKPOINT_FILE_NAME;
import static org.apache.fluss.server.replica.ReplicaWatermarkCheckpoints.ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for the high watermark persistence. */
final class HighWatermarkPersistenceTest extends ReplicaTestBase {

    private static final int OTHER_TABLET_SERVER_ID = 2;
    private static final List<Integer> ONLY_REPLICA = Collections.singletonList(TABLET_SERVER_ID);

    @Test
    @Tag(ServerTestTags.JBOD_MULTI_DIR_TAG)
    void testHighWatermarksSurviveIndexCheckpointFailureAcrossDirectories() throws Exception {
        // Block both temporary files so the first index write fails in either directory order.
        List<String> dirs = conf.get(ConfigOptions.DATA_DIRS);
        String tempFile = ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME + ".tmp";
        for (String dir : dirs) {
            Files.createDirectory(new File(dir, tempFile).toPath());
        }
        try {
            Replica replica1 = makeIndexedLeader();
            makeKvTableAsLeader(INDEXED_ID, INDEXED_PATH, 1);
            Replica replica2 = replicaManager.getReplicaOrException(new TableBucket(INDEXED_ID, 1));
            addMultiSegmentsToLogTablet(replica1.getLogTablet(), 1);
            addMultiSegmentsToLogTablet(replica2.getLogTablet(), 1);

            assertThatThrownBy(replicaManager::checkpointHighWatermarks)
                    .isInstanceOf(LogStorageException.class)
                    .hasMessageContaining(ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME);
            assertThat(highWatermarkFor(new File(dirs.get(0)), replica1.getTableBucket()))
                    .isEqualTo(10L);
            assertThat(highWatermarkFor(new File(dirs.get(1)), replica2.getTableBucket()))
                    .isEqualTo(10L);
        } finally {
            for (String dir : dirs) {
                Files.delete(new File(dir, tempFile).toPath());
            }
        }
    }

    @Test
    void testIndexCheckpointTracksOnlyOnlineIndexedBuckets() throws Exception {
        File file = indexCheckpointFile();
        replicaManager.checkpointHighWatermarks();
        assertThat(file).doesNotExist();
        Replica replica = makeIndexedLeader();
        TableBucket bucket = replica.getTableBucket();
        addMultiSegmentsToLogTablet(replica.getLogTablet(), 1);
        for (long ack : new long[] {7L, 10L}) {
            replica.updateAllIndexAckedOffset(ack);
            replicaManager.checkpointHighWatermarks();
            assertThat(new OffsetCheckpointFile(file).read()).containsEntry(bucket, ack);
        }
        assertThat(highWatermarkFor(bucket)).isEqualTo(10L);

        CompletableFuture<List<StopReplicaResultForBucket>> stopped = new CompletableFuture<>();
        replicaManager.stopReplicas(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new StopReplicaData(bucket, true, true, INITIAL_COORDINATOR_EPOCH, 1)),
                stopped::complete);
        assertThat(stopped.get(10, TimeUnit.SECONDS))
                .containsOnly(new StopReplicaResultForBucket(bucket));
        replicaManager.checkpointHighWatermarks();
        assertThat(new OffsetCheckpointFile(file).read()).isEmpty();
    }

    @Test
    void testRecoveryCapsStaleIndexCheckpointAtRestoredHighWatermark() throws Exception {
        Replica leader = makeIndexedLeader();
        TableBucket bucket = leader.getTableBucket();
        addMultiSegmentsToLogTablet(leader.getLogTablet(), 1);
        new OffsetCheckpointFile(indexCheckpointFile()).write(Collections.singletonMap(bucket, 9L));
        new OffsetCheckpointFile(new File(tempDir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME))
                .write(Collections.singletonMap(bucket, 6L));
        Replica restored =
                makeReplica(
                        leader.getPhysicalTablePath(), bucket, true, null, leader.getTableInfo());
        assertThat(restored.getLogHighWatermark()).isEqualTo(6L);
        assertThat(restored.getAllIndexAckedOffset()).isEqualTo(6L);
    }

    @Test
    void testPreInitializationCheckpointPreservesExistingIndexWatermark() throws Exception {
        TableBucket bucket = new TableBucket(INDEXED_ID, 0);
        OffsetCheckpointFile checkpoint = new OffsetCheckpointFile(indexCheckpointFile());
        checkpoint.write(Collections.singletonMap(bucket, 8L));
        replicaManager.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH, Collections.emptyList(), resp -> {});
        replicaManager.checkpointHighWatermarks();
        assertThat(checkpoint.read()).containsEntry(bucket, 8L);

        // Loading an ordinary replica in the same directory must not wipe unloaded index progress.
        makeLogTableAsLeader(0);
        replicaManager.checkpointHighWatermarks();
        assertThat(checkpoint.read()).containsEntry(bucket, 8L);
    }

    @Test
    void testInvalidIndexCheckpointVersionFallsBackToZero() throws Exception {
        Files.write(indexCheckpointFile().toPath(), Collections.singletonList("invalid version"));
        assertThat(makeIndexedLeader().getAllIndexAckedOffset()).isZero();
    }

    @Test
    void testHighWatermarkPersistenceSingleReplica() throws Exception {
        replicaManager.checkpointHighWatermarks();
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID, 0);
        long highWatermark = highWatermarkFor(tableBucket);
        assertThat(highWatermark).isEqualTo(0L);

        // become leader.
        makeLogTableAsLeader(tableBucket.getBucket());

        // append record to replica and update high watermark to log end offset.
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replicaManager.checkpointHighWatermarks();
        highWatermark = highWatermarkFor(tableBucket);
        assertThat(highWatermark).isEqualTo(10L);
        assertThat(indexCheckpointFile()).doesNotExist();

        // set the high watermark for local replica.
        replica.getLogTablet().updateHighWatermark(10L);
        replicaManager.checkpointHighWatermarks();
        highWatermark = highWatermarkFor(tableBucket);
        assertThat(highWatermark).isEqualTo(10L);
    }

    @Test
    void testHighWatermarkPersistenceMultipleReplicas() throws Exception {
        replicaManager.checkpointHighWatermarks();
        TableBucket tableBucket0 = new TableBucket(DATA1_TABLE_ID, 0);
        long highWatermark0 = highWatermarkFor(tableBucket0);
        assertThat(highWatermark0).isEqualTo(0L);

        // become leader.
        makeLogTableAsLeader(tableBucket0.getBucket());

        Replica replica0 = replicaManager.getReplicaOrException(tableBucket0);
        replicaManager.checkpointHighWatermarks();
        highWatermark0 = highWatermarkFor(tableBucket0);
        assertThat(highWatermark0).isEqualTo(0L);

        // set the high watermark for local replica.
        replica0.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replica0.getLogTablet().updateHighWatermark(10L);
        replicaManager.checkpointHighWatermarks();
        highWatermark0 = highWatermarkFor(tableBucket0);
        assertThat(highWatermark0).isEqualTo(10L);
        assertThat(replica0.getLogTablet().getHighWatermark()).isEqualTo(10L);

        // Add another append-only replica and set its high watermark.
        TableBucket tableBucket1 = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tableBucket1.getBucket());

        replicaManager.checkpointHighWatermarks();
        long highWatermark1 = highWatermarkFor(tableBucket1);
        assertThat(highWatermark1).isEqualTo(0);

        // set the highWatermark for local replica
        Replica replica1 = replicaManager.getReplicaOrException(tableBucket1);
        replica1.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replica1.getLogTablet().updateHighWatermark(10L);
        assertThat(replica1.getLogTablet().getHighWatermark()).isEqualTo(10L);

        // change the highWatermark for t1.
        replica0.appendRecordsToLeader(genMemoryLogRecordsByObject(ANOTHER_DATA1), 1);
        assertThat(replica0.getLogTablet().getHighWatermark()).isEqualTo(20L);
        replicaManager.checkpointHighWatermarks();

        // verify the highWatermark for t1 and t2.
        highWatermark0 = highWatermarkFor(tableBucket0);
        assertThat(highWatermark0).isEqualTo(20L);
        highWatermark1 = highWatermarkFor(tableBucket1);
        assertThat(highWatermark1).isEqualTo(10L);
    }

    @Test
    void testHighWatermarkPersistenceThread() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID, 0);
        long highWatermark = highWatermarkFor(tableBucket);
        assertThat(highWatermark).isEqualTo(0L);

        // become leader.
        makeLogTableAsLeader(tableBucket.getBucket());

        // append record to replica and update high watermark to log end offset.
        Replica replica = replicaManager.getReplicaOrException(tableBucket);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);

        retry(
                Duration.ofMinutes(1),
                () -> assertThat(highWatermarkFor(tableBucket)).isEqualTo(10L));
    }

    @Test
    void testReplicaManagerShutDownAndCheckpointHighWatermarks() throws Exception {
        TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
        makeLogTableAsLeader(tb1.getBucket());
        // append record to replica and update high watermark to log end offset.
        Replica replica = replicaManager.getReplicaOrException(tb1);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        // Wait highWatermark checkpoint thread to checkpoint highWatermark.
        retry(Duration.ofMinutes(1), () -> assertThat(highWatermarkFor(tb1)).isEqualTo(10L));

        // tb2 don't wait highWatermark checkpoint thread to checkpoint highWatermark.
        TableBucket tb2 = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb2.getBucket());
        // append record to replica and update high watermark to log end offset.
        Replica replica2 = replicaManager.getReplicaOrException(tb2);
        replica2.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);

        replicaManager.shutdown();
        assertThat(highWatermarkFor(tb1)).isEqualTo(10L);
        assertThat(highWatermarkFor(tb2)).isEqualTo(10L);

        // 1. replicaManager shutdown after tb1/tb2 become leader.
        replicaManager = buildReplicaManager(new TestCoordinatorGateway());
        replicaManager.startup();
        assertThat(highWatermarkFor(tb1)).isEqualTo(10L);
        assertThat(highWatermarkFor(tb2)).isEqualTo(10L);
        makeLogTableAsLeader(tb1.getBucket());
        makeLogTableAsLeader(tb2.getBucket());
        replica = replicaManager.getReplicaOrException(tb1);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replicaManager.shutdown();
        assertThat(highWatermarkFor(tb1)).isEqualTo(20L);
        assertThat(highWatermarkFor(tb2)).isEqualTo(10L);

        // 2. replicaManager shutdown before tb1/tb2 become leader.
        replicaManager = buildReplicaManager(new TestCoordinatorGateway());
        replicaManager.startup();
        replicaManager.shutdown();
        assertThat(highWatermarkFor(tb1)).isEqualTo(20L);
        assertThat(highWatermarkFor(tb2)).isEqualTo(10L);
    }

    private File indexCheckpointFile() {
        return new File(tempDir, ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME);
    }

    /**
     * Reproducer for https://github.com/apache/fluss/issues/5190: after a crash the local high
     * watermark is only the last checkpoint, so a follower without a leader must not truncate its
     * log to it, as it is the only replica left in ISR and will be elected leader again.
     */
    @Test
    void testFollowerWithoutLeaderKeepsLogAboveCheckpointedHighWatermark() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        prepareLogReplicaWithStaleCheckpoint(tb);

        // The coordinator kept this server as the only ISR member with NO_LEADER, so the
        // restarted replica first becomes a follower without a leader.
        notifyLeaderAndIsr(DATA1_TABLE_PATH, tb, LeaderAndIsr.NO_LEADER, ONLY_REPLICA, 1);
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        assertThat(logTablet.getHighWatermark()).isEqualTo(10L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(20L);

        // Then the same replica is elected leader and must still serve all acknowledged rows.
        notifyLeaderAndIsr(DATA1_TABLE_PATH, tb, TABLET_SERVER_ID, ONLY_REPLICA, 2);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(20L);
        assertThat(logTablet.getHighWatermark()).isEqualTo(20L);
    }

    /**
     * Skipping the truncation is only safe because the replica is still truncated to its high
     * watermark once it follows a real leader, before it starts fetching from that leader.
     */
    @Test
    void testFollowerWithoutLeaderIsTruncatedOnceItFollowsRealLeader() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        prepareLogReplicaWithStaleCheckpoint(tb);

        notifyLeaderAndIsr(DATA1_TABLE_PATH, tb, LeaderAndIsr.NO_LEADER, ONLY_REPLICA, 1);
        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        assertThat(logTablet.localLogEndOffset()).isEqualTo(20L);

        // Another server is elected leader with a bumped leader epoch, so this replica becomes a
        // real follower and goes through the normal truncate-then-fetch path.
        notifyLeaderAndIsr(
                DATA1_TABLE_PATH,
                tb,
                OTHER_TABLET_SERVER_ID,
                Arrays.asList(OTHER_TABLET_SERVER_ID, TABLET_SERVER_ID),
                2);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(10L);
        assertThat(logTablet.getHighWatermark()).isEqualTo(10L);
    }

    /**
     * The primary-key variant of #5190, where the loss shows up as missing lookups. On recovery the
     * records between the high watermark and the log end offset go into the pre-write buffer, and
     * must become readable once the replica is elected leader again.
     */
    @Test
    void testPrimaryKeyFollowerWithoutLeaderKeepsRowsAboveCheckpointedHighWatermark()
            throws Exception {
        disablePeriodicHighWatermarkCheckpoint();
        TableBucket tb = new TableBucket(DATA1_TABLE_ID_PK, 1);
        makeKvTableAsLeader(DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, tb.getBucket());
        waitForInitialCheckpoint(tb);

        Replica replica = replicaManager.getReplicaOrException(tb);
        replica.putRecordsToLeader(
                genKvRecordBatch(
                        Collections.singletonList(
                                Tuple2.of(new Object[] {1}, new Object[] {1, "a"}))),
                null,
                MergeMode.DEFAULT,
                1);
        long checkpointedHighWatermark = replica.getLogTablet().localLogEndOffset();
        // KV writes advance the high watermark asynchronously.
        waitUntil(
                () -> replica.getLogTablet().getHighWatermark() == checkpointedHighWatermark,
                Duration.ofSeconds(15),
                "high watermark does not reach the log end offset");
        // Acknowledged (the ISR is only this server) but written after the checkpoint.
        replica.putRecordsToLeader(
                genKvRecordBatch(
                        Collections.singletonList(
                                Tuple2.of(new Object[] {2}, new Object[] {2, "b"}))),
                null,
                MergeMode.DEFAULT,
                1);
        long logEndOffset = replica.getLogTablet().localLogEndOffset();
        waitUntil(
                () -> replica.getLogTablet().getHighWatermark() == logEndOffset,
                Duration.ofSeconds(15),
                "high watermark does not reach the log end offset");
        assertThat(checkpointedHighWatermark).isLessThan(logEndOffset);

        restartWithCheckpointedHighWatermark(tb, checkpointedHighWatermark);
        notifyLeaderAndIsr(DATA1_TABLE_PATH_PK, tb, LeaderAndIsr.NO_LEADER, ONLY_REPLICA, 1);
        // A KV leader also needs its leader and ISR in ZooKeeper, which this helper publishes.
        makeKvTableAsLeader(tb, DATA1_TABLE_PATH_PK, INITIAL_LEADER_EPOCH + 2, false);

        LogTablet logTablet = replicaManager.getReplicaOrException(tb).getLogTablet();
        assertThat(logTablet.localLogEndOffset()).isEqualTo(logEndOffset);
        CompactedKeyEncoder keyEncoder = new CompactedKeyEncoder(DATA1_ROW_TYPE, new int[] {0});
        waitUntil(
                () -> lookup(tb, keyEncoder.encodeKey(row(new Object[] {2}))) != null,
                Duration.ofSeconds(15),
                "row written after the high watermark checkpoint is lost");
    }

    /**
     * Makes this server the only replica and leader of a log table bucket, appends 20 rows, and
     * then simulates a crash that leaves a high watermark checkpoint of 10 behind.
     */
    private void prepareLogReplicaWithStaleCheckpoint(TableBucket tb) throws Exception {
        disablePeriodicHighWatermarkCheckpoint();
        makeLogTableAsLeader(tb.getBucket());
        waitForInitialCheckpoint(tb);

        Replica replica = replicaManager.getReplicaOrException(tb);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        // All 20 rows are acknowledged, as the ISR is only this server.
        assertThat(replica.getLogTablet().getHighWatermark()).isEqualTo(20L);

        restartWithCheckpointedHighWatermark(tb, 10L);
    }

    /** Only explicit checkpoints, so the checkpoint content is deterministic. */
    private void disablePeriodicHighWatermarkCheckpoint() {
        conf.set(ConfigOptions.LOG_REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL, Duration.ofHours(1));
    }

    /**
     * The checkpoint thread runs once right after the first notifyLeaderAndIsr; wait for it so that
     * it cannot overwrite the stale checkpoint written by the test.
     */
    private void waitForInitialCheckpoint(TableBucket tb) throws Exception {
        OffsetCheckpointFile checkpointFile = highWatermarkCheckpointFile();
        waitUntil(
                () -> checkpointFile.read().containsKey(tb),
                Duration.ofMinutes(1),
                "initial high watermark checkpoint is not written");
    }

    /**
     * Simulates a crash between two checkpoints: shuts down first so only one ReplicaManager ever
     * writes the checkpoint file, puts back the given stale high watermark, and starts a new
     * ReplicaManager over the same data dir.
     */
    private void restartWithCheckpointedHighWatermark(TableBucket tb, long highWatermark)
            throws Exception {
        replicaManager.shutdown();
        highWatermarkCheckpointFile().write(Collections.singletonMap(tb, highWatermark));
        replicaManager = buildReplicaManager(testCoordinatorGateway);
        replicaManager.startup();
    }

    private void notifyLeaderAndIsr(
            TablePath tablePath,
            TableBucket tb,
            int leader,
            List<Integer> replicas,
            int epochBump) {
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(tablePath),
                                tb,
                                replicas,
                                new LeaderAndIsr(
                                        leader,
                                        INITIAL_LEADER_EPOCH + epochBump,
                                        replicas,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH + epochBump),
                                TEST_ROUTING_BUCKET_COUNT,
                                0L)));
    }

    @Nullable
    private byte[] lookup(TableBucket tb, byte[] key) throws Exception {
        CompletableFuture<Map<TableBucket, LookupResultForBucket>> future =
                new CompletableFuture<>();
        replicaManager.lookups(
                Collections.singletonMap(tb, Collections.singletonList(key)),
                ApiKeys.LOOKUP.highestSupportedVersion,
                future::complete);
        LookupResultForBucket result = future.get().get(tb);
        assertThat(result.failed()).as("lookup error: %s", result.getError()).isFalse();
        ByteArraySlice value = result.lookupValues().get(0);
        return value == null ? null : value.toByteArray();
    }

    private OffsetCheckpointFile highWatermarkCheckpointFile() throws Exception {
        return new OffsetCheckpointFile(new File(tempDir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME));
    }

    private long highWatermarkFor(TableBucket tableBucket) throws Exception {
        return highWatermarkFor(tempDir, tableBucket);
    }

    private static long highWatermarkFor(File dir, TableBucket tableBucket) throws Exception {
        return new OffsetCheckpointFile(new File(dir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME))
                .read()
                .getOrDefault(tableBucket, 0L);
    }
}
