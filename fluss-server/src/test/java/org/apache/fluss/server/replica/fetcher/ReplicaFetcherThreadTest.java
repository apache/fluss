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

package org.apache.fluss.server.replica.fetcher;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.coordinator.TestCoordinatorGateway;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.kv.KvManager;
import org.apache.fluss.server.kv.scan.ScannerManager;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogManager;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.WriterStateEntry;
import org.apache.fluss.server.log.remote.RemoteLogStorage.IndexType;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.storage.LocalDiskManager;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.testutils.common.AllCallbackWrapper;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.concurrent.Scheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_LENGTH;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.metrics.group.TestingMetricGroups.USER_METRICS;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithBaseOffset;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link ReplicaFetcherThread}. */
public class ReplicaFetcherThreadTest {
    @RegisterExtension
    public static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zkClient;
    private ManualClock manualClock;
    private @TempDir File tempDir;
    private TableBucket tb;
    private final int leaderServerId = 1;
    private final int followerServerId = 2;
    private ReplicaManager leaderRM;
    private ServerNode leader;
    private ServerNode follower;
    private ReplicaManager followerRM;
    private ReplicaFetcherThread followerFetcher;
    private TestingLeaderEndpoint leaderEndpoint;
    private ExecutorService ioExecutor;
    private LocalDiskManager leaderLocalDiskManager;
    private LocalDiskManager followerLocalDiskManager;
    private KvManager leaderKvManager;
    private KvManager followerKvManager;

    @BeforeAll
    static void baseBeforeAll() {
        zkClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @BeforeEach
    public void setup() throws Exception {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
        manualClock = new ManualClock(System.currentTimeMillis());
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.LOG_REPLICA_FETCH_WAIT_MAX_TIME, Duration.ofSeconds(5));
        tb = new TableBucket(DATA1_TABLE_ID, 0);
        ioExecutor = Executors.newSingleThreadExecutor();
        leaderLocalDiskManager = createLocalDiskManager(leaderServerId);
        leaderRM = createReplicaManager(leaderServerId, leaderLocalDiskManager);
        followerLocalDiskManager = createLocalDiskManager(followerServerId);
        followerRM = createReplicaManager(followerServerId, followerLocalDiskManager);
        // with local test leader end point.
        leader =
                new ServerNode(
                        leaderServerId, "localhost", 9099, ServerType.TABLET_SERVER, "rack1");
        follower =
                new ServerNode(
                        followerServerId, "localhost", 10001, ServerType.TABLET_SERVER, "rack2");
        leaderEndpoint = new TestingLeaderEndpoint(conf, leaderRM, follower);
        followerFetcher =
                new ReplicaFetcherThread("test-fetcher-thread", followerRM, leaderEndpoint, 1000);

        registerTableInZkClient();
        // make the tb(table, 0) to be leader in leaderRM and to be follower in followerRM.
        makeLeaderAndFollower();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (followerFetcher != null && followerFetcher.isAlive()) {
            followerFetcher.shutdown();
        }
        if (leaderRM != null) {
            leaderRM.shutdown();
        }
        if (followerRM != null) {
            followerRM.shutdown();
        }
        if (leaderKvManager != null) {
            leaderKvManager.shutdown();
        }
        if (followerKvManager != null) {
            followerKvManager.shutdown();
        }
        if (leaderLocalDiskManager != null) {
            leaderLocalDiskManager.close();
        }
        if (followerLocalDiskManager != null) {
            followerLocalDiskManager.close();
        }
        if (ioExecutor != null) {
            ioExecutor.shutdownNow();
        }
    }

    @Test
    void testSimpleFetch() throws Exception {
        // append records to leader.
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));

        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 0L)));
        assertThat(followerRM.getReplicaOrException(tb).getLocalLogEndOffset()).isEqualTo(0L);

        // begin fetcher thread.
        followerFetcher.start();
        retry(
                Duration.ofSeconds(20),
                () ->
                        assertThat(followerRM.getReplicaOrException(tb).getLocalLogEndOffset())
                                .isEqualTo(10L));

        // append again.
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 10L, 20L));
        retry(
                Duration.ofSeconds(20),
                () ->
                        assertThat(followerRM.getReplicaOrException(tb).getLocalLogEndOffset())
                                .isEqualTo(20L));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, MAGIC_LENGTH})
    void testFollowerRetriesAfterMalformedBatch(int length) throws Exception {
        byte[] prefix = new byte[LOG_OVERHEAD + length];
        MemorySegment.wrap(prefix).putInt(LENGTH_OFFSET, length);
        MemoryLogRecords corruptRecords = MemoryLogRecords.pointToBytes(prefix);
        MemoryLogRecords validRecords = genMemoryLogRecordsWithBaseOffset(0L, DATA1);
        Iterator<MemoryLogRecords> responses =
                Arrays.asList(corruptRecords, validRecords).iterator();
        TestingLeaderEndpoint endpoint =
                new TestingLeaderEndpoint(new Configuration(), leaderRM, follower) {
                    @Override
                    public CompletableFuture<FetchData> fetchLog(FetchLogContext context) {
                        FetchLogResultForBucket result =
                                FetchLogResultForBucket.records(
                                        tb, responses.next(), DATA1.size(), -1L, -1L);
                        return CompletableFuture.completedFuture(
                                new FetchData(
                                        new FetchLogResponse(),
                                        Collections.singletonMap(tb, result)));
                    }
                };
        ReplicaFetcherThread fetcher =
                new ReplicaFetcherThread("test-corrupt-fetch", followerRM, endpoint, 0);
        fetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 0L)));

        fetcher.doWork();
        assertThat(fetcher.fetchStatus(tb).map(BucketFetchStatus::fetchOffset)).contains(0L);

        fetcher.doWork();
        assertThat(followerRM.getReplicaOrException(tb).getLocalLogEndOffset())
                .isEqualTo(DATA1.size());
    }

    @Test
    void testIndexedFollowerRequiresIndexProgressAndCapsItAtHighWatermark() throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        prepareIndexedReplicas(bucket);
        Replica source = leaderRM.getReplicaOrException(bucket);
        Replica follower = followerRM.getReplicaOrException(bucket);
        follower.updateFollowerWatermarks(9L, -1L);
        assertThat(follower.getLogTablet().getMinRetainOffset()).isZero();
        follower.updateFollowerWatermarks(0L, 8L);
        assertThat(follower.getAllIndexAckedOffset()).isZero();
        source.getLogTablet().updateHighWatermark(10L);
        source.updateAllIndexAckedOffset(8L);
        source.getLogTablet().updateMinRetainOffset(5L);
        followerFetcher.addBuckets(
                Collections.singletonMap(
                        bucket,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, leader.id(), 0L)));
        followerFetcher.doWork();
        assertThat(follower.getAllIndexAckedOffset()).isEqualTo(8L);
        assertThat(follower.getLogTablet().getMinRetainOffset()).isEqualTo(5L);
    }

    @Test
    void testRestoreKvMinRetainOffsetFromDelayedEmptyFetchResponse() throws Exception {
        leaderEndpoint.enableLongPolling();
        TableBucket pkTableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        zkClient.registerTable(
                DATA1_TABLE_PATH_PK,
                TableRegistration.newTable(
                        DATA1_TABLE_ID_PK, DEFAULT_REMOTE_DATA_DIR, DATA1_TABLE_DESCRIPTOR_PK));
        zkClient.registerFirstSchema(DATA1_TABLE_PATH_PK, DATA1_SCHEMA_PK);
        makeLeaderAndFollower(PhysicalTablePath.of(DATA1_TABLE_PATH_PK), pkTableBucket);

        Replica leaderReplica = leaderRM.getReplicaOrException(pkTableBucket);
        Replica followerReplica = followerRM.getReplicaOrException(pkTableBucket);
        for (int i = 0; i < 3; i++) {
            MemoryLogRecords records = genMemoryLogRecordsWithWriterId(DATA1, 100L + i, 0, i * 10L);
            leaderReplica.appendRecordsToFollower(records);
            followerReplica.appendRecordsToFollower(records);
            if (i < 2) {
                leaderReplica.getLogTablet().roll(Optional.empty());
                followerReplica.getLogTablet().roll(Optional.empty());
            }
        }
        leaderReplica.getLogTablet().updateHighWatermark(30L);
        followerReplica.getLogTablet().updateHighWatermark(30L);
        leaderReplica.getLogTablet().updateMinRetainOffset(30L);
        followerReplica.getLogTablet().updateRemoteLogOffsets(Long.MAX_VALUE, -1L, 30L);

        assertThat(leaderReplica.getLocalLogEndOffset()).isEqualTo(30L);
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(30L);
        assertThat(followerReplica.getLogTablet().getMinRetainOffset()).isZero();
        assertThat(followerReplica.getLogTablet().getSegments()).hasSize(3);

        followerFetcher.addBuckets(
                Collections.singletonMap(
                        pkTableBucket,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, leader.id(), 30L)));
        followerFetcher.start();

        retry(
                Duration.ofSeconds(20),
                () -> assertThat(leaderRM.getDelayedFetchLogManager().numDelayed()).isPositive());
        assertThat(followerReplica.getLogTablet().getMinRetainOffset()).isZero();
        assertThat(followerReplica.getLogTablet().getSegments()).hasSize(3);

        retry(
                Duration.ofSeconds(20),
                () -> {
                    assertThat(followerReplica.getLogTablet().getMinRetainOffset()).isEqualTo(30L);
                    assertThat(followerReplica.getLogTablet().getSegments()).hasSize(2);
                });
    }

    @Test
    void testFollowerHighWatermarkHigherThanOrEqualToLeader() throws Exception {
        Replica leaderReplica = leaderRM.getReplicaOrException(tb);
        Replica followerReplica = followerRM.getReplicaOrException(tb);

        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 0L)));
        assertThat(leaderReplica.getLocalLogEndOffset()).isEqualTo(0L);
        assertThat(leaderReplica.getLogHighWatermark()).isEqualTo(0L);
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(0L);
        assertThat(followerReplica.getLogHighWatermark()).isEqualTo(0L);
        // begin fetcher thread.
        followerFetcher.start();

        CompletableFuture<List<ProduceLogResultForBucket>> future;
        for (int i = 0; i < 1000; i++) {
            long baseOffset = i * 10L;
            future = new CompletableFuture<>();
            leaderRM.appendRecordsToLog(
                    1000,
                    1, // don't wait ack
                    Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                    null,
                    future::complete);
            assertThat(future.get())
                    .containsOnly(new ProduceLogResultForBucket(tb, baseOffset, baseOffset + 10L));
            retry(
                    Duration.ofSeconds(20),
                    () ->
                            assertThat(followerReplica.getLocalLogEndOffset())
                                    .isEqualTo(baseOffset + 10L));
            assertThat(followerReplica.getLogHighWatermark())
                    .isGreaterThanOrEqualTo(leaderReplica.getLogHighWatermark());
        }
    }

    // TODO this test need to be removed after we introduce leader epoch cache. Trace by
    // https://github.com/apache/fluss/issues/673
    @Test
    void testAppendAsFollowerThrowDuplicatedBatchException() throws Exception {
        Replica leaderReplica = leaderRM.getReplicaOrException(tb);
        Replica followerReplica = followerRM.getReplicaOrException(tb);

        // 1. append same batches to leader and follower with different writer id.
        CompletableFuture<List<ProduceLogResultForBucket>> future;
        List<Long> writerIds = Arrays.asList(100L, 101L);
        long baseOffset = 0L;
        for (long writerId : writerIds) {
            for (int i = 0; i < 5; i++) {
                future = new CompletableFuture<>();
                leaderRM.appendRecordsToLog(
                        1000,
                        1,
                        Collections.singletonMap(
                                tb, genMemoryLogRecordsWithWriterId(DATA1, writerId, i, 0)),
                        null,
                        future::complete);
                assertThat(future.get())
                        .containsOnly(
                                new ProduceLogResultForBucket(tb, baseOffset, baseOffset + 10L));

                followerReplica.appendRecordsToFollower(
                        genMemoryLogRecordsWithWriterId(DATA1, writerId, i, baseOffset));
                assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(baseOffset + 10L);
                baseOffset = baseOffset + 10L;
            }
        }

        // 2. append one batch to follower with (writerId=100L, batchSequence=5 offset=100L) to mock
        // follower have one batch ahead of leader.
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, 100L, 5, 100L));
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(110L);

        // 3. mock becomeLeaderAndFollower as follower end.
        leaderReplica.updateLeaderEndOffsetSnapshot();
        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 110L)));
        followerFetcher.start();

        // 4. mock append to leader with different writer id (writerId=101L, batchSequence=5
        // offset=100L) to mock leader receive different batch from recovery follower.
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsWithWriterId(DATA1, 101L, 5, 100L)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 100L, 110L));

        // 5. mock append to leader with (writerId=100L, batchSequence=5 offset=110L) to mock
        // follower fetch duplicated batch from leader. In this case follower will truncate to
        // LeaderEndOffsetSnapshot and fetch again.
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsWithWriterId(DATA1, 100L, 5, 110L)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 110L, 120L));
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(120L));
    }

    @Test
    void testFollowerTruncatesToDivergenceBelowLeaderEndOffsetSnapshot() throws Exception {
        Replica leaderReplica = leaderRM.getReplicaOrException(tb);
        Replica followerReplica = followerRM.getReplicaOrException(tb);
        // the leader stamps its own commit timestamps, so a batch copied from it gets a new one.
        manualClock.advanceTime(Duration.ofMinutes(1));

        // 1. leader and follower share five batches of writer 100.
        CompletableFuture<List<ProduceLogResultForBucket>> future;
        for (int i = 0; i < 5; i++) {
            future = new CompletableFuture<>();
            leaderRM.appendRecordsToLog(
                    1000,
                    1,
                    Collections.singletonMap(
                            tb, genMemoryLogRecordsWithWriterId(DATA1, 100L, i, i * 10L)),
                    null,
                    future::complete);
            assertThat(future.get())
                    .containsOnly(new ProduceLogResultForBucket(tb, i * 10L, i * 10L + 10L));
            followerReplica.appendRecordsToFollower(
                    genMemoryLogRecordsWithWriterId(DATA1, 100L, i, i * 10L));
        }

        // 2. offsets 50 to 60 diverge: the follower kept a batch of writer 101 from an old leader,
        // while the new leader wrote the next batch of writer 100 there.
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, 101L, 0, 50L));
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsWithWriterId(DATA1, 100L, 5, 50L)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 50L, 60L));

        // 3. the leader takes over again with an end offset snapshot equal to the follower's log
        // end offset, so truncating to the snapshot cannot remove the divergent batch.
        leaderReplica.updateLeaderEndOffsetSnapshot();
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(60L);
        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 60L)));
        followerFetcher.start();

        // 4. the next batch of writer 100 is out of order on the follower (seq 6 after seq 4).
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsWithWriterId(DATA1, 100L, 6, 60L)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 60L, 70L));

        // 5. the follower drops only the divergent batch and keeps the batches it shares.
        long sharedBatchCommitTimestamp = firstBatchCommitTimestamp(followerReplica);
        assertThat(sharedBatchCommitTimestamp)
                .isNotEqualTo(firstBatchCommitTimestamp(leaderReplica));
        retry(
                Duration.ofSeconds(20),
                () -> {
                    assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(70L);
                    assertThat(followerReplica.getLogTablet().writerStateManager().activeWriters())
                            .containsOnlyKeys(100L);
                    assertThat(
                                    followerReplica
                                            .getLogTablet()
                                            .writerStateManager()
                                            .lastEntry(100L)
                                            .map(WriterStateEntry::lastBatchSequence))
                            .hasValue(6);
                });
        assertThat(firstBatchCommitTimestamp(followerReplica))
                .isEqualTo(sharedBatchCommitTimestamp);
    }

    @Test
    void testFollowerTruncatesToSnapshotOnlyOncePerLeader() throws Exception {
        // one batch per fetch, so other writers' batches land between truncation and failure.
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.LOG_REPLICA_FETCH_WAIT_MAX_TIME, Duration.ofSeconds(5));
        conf.set(ConfigOptions.LOG_REPLICA_FETCH_MAX_BYTES_FOR_BUCKET, MemorySize.parse("1b"));
        followerFetcher =
                new ReplicaFetcherThread(
                        "test-fetcher-thread",
                        followerRM,
                        new TestingLeaderEndpoint(conf, leaderRM, follower),
                        1000);
        Replica leaderReplica = leaderRM.getReplicaOrException(tb);
        Replica followerReplica = followerRM.getReplicaOrException(tb);

        // 1. leader and follower share four batches of writer 100.
        for (int i = 0; i < 4; i++) {
            appendToLeader(genMemoryLogRecordsWithWriterId(DATA1, 100L, i, i * 10L));
            followerReplica.appendRecordsToFollower(
                    genMemoryLogRecordsWithWriterId(DATA1, 100L, i, i * 10L));
        }

        // 2. offsets 40 to 50 diverge below the snapshot, and the follower also kept a batch
        // above it.
        appendToLeader(genMemoryLogRecordsWithWriterId(DATA1, 100L, 4, 40L));
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, 101L, 0, 40L));
        leaderReplica.updateLeaderEndOffsetSnapshot();
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, 102L, 0, 50L));

        // 3. writer 200 adds two batches before the next batch of writer 100.
        appendToLeader(genMemoryLogRecordsWithWriterId(DATA1, 200L, 0, 50L));
        appendToLeader(genMemoryLogRecordsWithWriterId(DATA1, 200L, 1, 60L));
        appendToLeader(genMemoryLogRecordsWithWriterId(DATA1, 100L, 5, 70L));

        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 60L)));
        followerFetcher.start();

        // 4. after one truncation to the snapshot, the follower truncates to the divergence.
        retry(
                Duration.ofSeconds(20),
                () -> {
                    assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(80L);
                    assertThat(followerReplica.getLogTablet().writerStateManager().activeWriters())
                            .containsOnlyKeys(100L, 200L);
                    assertThat(
                                    followerReplica
                                            .getLogTablet()
                                            .writerStateManager()
                                            .lastEntry(100L)
                                            .map(WriterStateEntry::lastBatchSequence))
                            .hasValue(5);
                });
    }

    @Test
    void testFollowerBacksOffWhenLeaderLogHasSequenceGap() throws Exception {
        Replica leaderReplica = leaderRM.getReplicaOrException(tb);
        Replica followerReplica = followerRM.getReplicaOrException(tb);

        // 1. the leader's log jumps from seq 0 to seq 2 of writer 100, as after a writer expired
        // on the leader only.
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsWithWriterId(DATA1, 100L, 0, 0L)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0L, 10L));
        leaderReplica.getLogTablet().writerStateManager().removeExpiredWriters(Long.MAX_VALUE);
        leaderReplica.appendRecordsToFollower(genMemoryLogRecordsWithWriterId(DATA1, 100L, 2, 10L));
        leaderReplica.updateLeaderEndOffsetSnapshot();

        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 0L)));
        followerFetcher.start();

        // 2. no follower batch differs from the leader's, so the follower searches once and backs
        // off without truncating.
        retry(
                Duration.ofSeconds(20),
                () ->
                        assertThat(leaderEndpoint.leaderEndOffsetSnapshotRequests())
                                .isGreaterThanOrEqualTo(3));
        assertThat(leaderEndpoint.localLogStartOffsetRequests()).isEqualTo(1);
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(0L);
    }

    @Test
    void testAppendAsFollowerThrowOutOfOrderSequenceException() throws Exception {
        Replica followerReplica = followerRM.getReplicaOrException(tb);

        long writerId = 101;
        CompletableFuture<List<ProduceLogResultForBucket>> future;

        // 1. append 2 batches to leader with (writerId=101L, batchSequence=0 offset=0L)
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(
                        tb, genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0L, 10L));

        // 2. append the first batch to follower with (writerId=101L, batchSequence=0 offset=0L) to
        // mock
        // follower have already fetched one batch.
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0));
        assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(10L);

        // advance time
        manualClock.advanceTime(Duration.ofHours(13));

        // 3. append the second batch to leader with (writerId=101L, batchSequence=1 offset=10L)
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(
                        tb, genMemoryLogRecordsWithWriterId(DATA1, writerId, 1, 0)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 10L, 20L));

        // 3. mock remove expired writer, writerId=101 will be removed.
        assertThat(followerReplica.getLogTablet().writerStateManager().activeWriters().size())
                .isEqualTo(1);
        followerReplica.getLogTablet().removeExpiredWriter(manualClock.milliseconds());
        assertThat(followerReplica.getLogTablet().writerStateManager().activeWriters().size())
                .isEqualTo(0);

        // 4. begin fetcher thread.
        followerFetcher.addBuckets(
                Collections.singletonMap(
                        tb,
                        new InitialFetchStatus(
                                DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 10L)));
        followerFetcher.start();
        // fetcher will force append the second batch to follower
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(20L));

        // 5. mock new batch to leader with (writerId=101L, batchSequence=2 offset=20L)
        future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000,
                1,
                Collections.singletonMap(
                        tb, genMemoryLogRecordsWithWriterId(DATA1, writerId, 2, 0)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 20L, 30L));
        // now fetcher will work well since the state of writerId=101 is established
        retry(
                Duration.ofSeconds(20),
                () -> assertThat(followerReplica.getLocalLogEndOffset()).isEqualTo(30L));
    }

    @Test
    void testFetchTimeoutReleasesPooledByteBuf() throws Exception {
        // This test verifies that when a fetchLog RPC times out, the pooled ByteBuf
        // held by the late-arriving FetchLogResponse is properly released.
        // Without the fix, the ByteBuf would leak, causing Netty direct memory growth.

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        try {
            Configuration conf = new Configuration();
            ServerNode followerNode =
                    new ServerNode(
                            followerServerId,
                            "localhost",
                            10001,
                            ServerType.TABLET_SERVER,
                            "rack2");
            TestingLeaderEndpoint testingEndpoint =
                    new TestingLeaderEndpoint(conf, leaderRM, followerNode);

            // Append records to leader so fetch responses carry actual data
            CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
            leaderRM.appendRecordsToLog(
                    1000,
                    1,
                    Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                    null,
                    future::complete);
            assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));

            // Configure the endpoint to delay responses by 3 seconds (longer than 1s timeout)
            testingEndpoint.setFetchDelay(scheduler, 3000);

            // Create a fetcher with a very short timeout (1 second) to trigger timeout quickly
            ReplicaFetcherThread timeoutFetcher =
                    new ReplicaFetcherThread(
                            "test-timeout-fetcher",
                            followerRM,
                            testingEndpoint,
                            1000,
                            1 /* 1 second timeout */);

            timeoutFetcher.addBuckets(
                    Collections.singletonMap(
                            tb,
                            new InitialFetchStatus(
                                    DATA1_TABLE_ID, DATA1_TABLE_PATH, leader.id(), 0L)));

            // Start the fetcher - it will send fetches, each timing out after 1s,
            // then the delayed responses arrive after 3s
            timeoutFetcher.start();

            // Wait until at least one delayed response has been allocated
            retry(
                    Duration.ofSeconds(10),
                    () -> assertThat(testingEndpoint.getAllAllocatedByteBufs()).isNotEmpty());

            // Shutdown the fetcher to stop new requests
            timeoutFetcher.shutdown();

            // Wait until ALL allocated ByteBufs have been released (refCnt == 0).
            // The thenAccept callback releases them when late responses arrive.
            retry(
                    Duration.ofSeconds(15),
                    () -> {
                        java.util.List<ByteBuf> allBufs = testingEndpoint.getAllAllocatedByteBufs();
                        for (int i = 0; i < allBufs.size(); i++) {
                            assertThat(allBufs.get(i).refCnt())
                                    .as(
                                            "Pooled ByteBuf #%d should be released after"
                                                    + " fetch timeout. refCnt > 0 means the"
                                                    + " buffer leaked.",
                                            i)
                                    .isEqualTo(0);
                        }
                    });
        } finally {
            scheduler.shutdownNow();
        }
    }

    private void prepareIndexedReplicas(TableBucket bucket) throws Exception {
        ReplicaTestBase.registerIndexedTable(
                zkClient,
                DATA1_TABLE_PATH_PK,
                bucket.getTableId(),
                ReplicaTestBase.indexedSchema(IndexVisibility.ASYNC),
                DEFAULT_REMOTE_DATA_DIR,
                leaderServerId,
                followerServerId);
        makeLeaderAndFollower(PhysicalTablePath.of(DATA1_TABLE_PATH_PK), bucket);
        Replica source = leaderRM.getReplicaOrException(bucket);
        // Both retention and index progress must fall on batch boundaries.
        source.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1.subList(0, 5), 100L, 0, 0L));
        source.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1.subList(5, 8), 100L, 1, 5L));
        source.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1.subList(8, 10), 100L, 2, 8L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRestoreWriterSnapshotFromNonDefaultRemoteDirectory(boolean partitioned)
            throws Exception {
        long tableId = 100L;
        TablePath tablePath = TablePath.of("test_db", "remote_writer_recovery");
        String partitionName = partitioned ? "p1" : null;
        TableBucket bucket = new TableBucket(tableId, partitioned ? 1L : null, 0);
        PhysicalTablePath physicalTablePath = PhysicalTablePath.of(tablePath, partitionName);
        String remoteDataDir = new File(tempDir, "dir2").toURI().toString();
        zkClient.registerTable(
                tablePath,
                TableRegistration.newTable(
                        tableId,
                        remoteDataDir,
                        partitioned ? DATA1_PARTITIONED_TABLE_DESCRIPTOR : DATA1_TABLE_DESCRIPTOR));
        zkClient.registerFirstSchema(tablePath, DATA1_SCHEMA);
        if (partitioned) {
            zkClient.registerPartitionAssignmentAndMetadata(
                    1L,
                    partitionName,
                    new PartitionAssignment(
                            tableId,
                            Collections.singletonMap(
                                    0, BucketAssignment.of(leaderServerId, followerServerId))),
                    remoteDataDir,
                    tablePath,
                    tableId,
                    1);
        }
        makeLeaderAndFollower(physicalTablePath, bucket);
        Replica leaderReplica = leaderRM.getReplicaOrException(bucket);
        Replica followerReplica = followerRM.getReplicaOrException(bucket);
        long nextFetchOffset = DATA1.size();
        leaderReplica.appendRecordsToFollower(genMemoryLogRecordsWithWriterId(DATA1, 123L, 0, 0L));
        // Stale local writer state must be replaced, not merged with the remote snapshot.
        followerReplica.appendRecordsToFollower(
                genMemoryLogRecordsWithWriterId(DATA1, 456L, 0, 0L));

        fetchRemote(physicalTablePath, bucket, -1L, -1L);

        LogTablet followerLog = followerReplica.getLogTablet();
        assertThat(followerLog.writerStateManager().activeWriters()).containsOnlyKeys(123L);
        WriterStateEntry writer = followerLog.writerStateManager().activeWriters().get(123L);
        assertThat(writer.writerId()).isEqualTo(123L);
        assertThat(writer.lastBatchSequence()).isZero();
        assertThat(writer.lastDataOffset()).isEqualTo(nextFetchOffset - 1);
        assertThat(followerLog.localLogEndOffset()).isEqualTo(nextFetchOffset);
    }

    @Test
    void testIndexedFollowerAppliesRemoteFetchOffsets() throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        prepareIndexedReplicas(bucket);
        fetchRemote(PhysicalTablePath.of(DATA1_TABLE_PATH_PK), bucket, 5L, 8L);

        Replica follower = followerRM.getReplicaOrException(bucket);
        assertThat(follower.getAllIndexAckedOffset()).isEqualTo(8L);
        assertThat(follower.getLogTablet().getMinRetainOffset()).isEqualTo(5L);
    }

    private void fetchRemote(
            PhysicalTablePath physicalTablePath,
            TableBucket bucket,
            long minRetainOffset,
            long allIndexAckedOffset)
            throws Exception {
        long nextFetchOffset = DATA1.size();
        LogTablet leaderLog = leaderRM.getReplicaOrException(bucket).getLogTablet();
        leaderLog.writerStateManager().takeSnapshot();
        RemoteLogSegment segment =
                RemoteLogSegment.Builder.builder()
                        .physicalTablePath(physicalTablePath)
                        .tableBucket(bucket)
                        .remoteLogSegmentId(UUID.randomUUID())
                        .remoteLogStartOffset(0L)
                        .remoteLogEndOffset(nextFetchOffset)
                        .build();
        FsPath remoteLogTabletDir = new FsPath(new File(tempDir, "custom/nested/dir/0").toURI());
        RemoteLogFetchInfo fetchInfo =
                new RemoteLogFetchInfo(
                        remoteLogTabletDir.toString(),
                        physicalTablePath.getPartitionName(),
                        Collections.singletonList(segment),
                        0);
        FsPath segmentDir =
                FlussPaths.remoteLogSegmentDir(remoteLogTabletDir, segment.remoteLogSegmentId());
        Path remoteSnapshot =
                Paths.get(
                        FlussPaths.remoteLogIndexFile(
                                        segmentDir,
                                        nextFetchOffset,
                                        IndexType.getFileSuffix(IndexType.WRITER_ID_SNAPSHOT))
                                .toUri());
        Files.createDirectories(remoteSnapshot.getParent());
        Files.copy(
                FlussPaths.writerSnapshotFile(leaderLog.getLogDir(), nextFetchOffset).toPath(),
                remoteSnapshot);
        FetchLogResultForBucket remote =
                FetchLogResultForBucket.remote(
                        bucket,
                        fetchInfo,
                        nextFetchOffset,
                        minRetainOffset,
                        allIndexAckedOffset,
                        null);
        TestingLeaderEndpoint endpoint =
                new TestingLeaderEndpoint(new Configuration(), leaderRM, follower) {
                    @Override
                    public CompletableFuture<FetchData> fetchLog(FetchLogContext context) {
                        return CompletableFuture.completedFuture(
                                new FetchData(
                                        new FetchLogResponse(),
                                        Collections.singletonMap(bucket, remote)));
                    }
                };
        ReplicaFetcherThread fetcher =
                new ReplicaFetcherThread("remote-snapshot-test", followerRM, endpoint, 0);
        fetcher.addBuckets(
                Collections.singletonMap(
                        bucket,
                        new InitialFetchStatus(
                                bucket.getTableId(),
                                physicalTablePath.getTablePath(),
                                leaderServerId,
                                0L)));

        fetcher.doWork();

        assertThat(fetcher.fetchStatus(bucket).get().fetchOffset()).isEqualTo(nextFetchOffset);
    }

    private void registerTableInZkClient() throws Exception {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
        zkClient.registerTable(
                DATA1_TABLE_PATH,
                TableRegistration.newTable(
                        DATA1_TABLE_ID, DEFAULT_REMOTE_DATA_DIR, DATA1_TABLE_DESCRIPTOR));
        zkClient.registerFirstSchema(DATA1_TABLE_PATH, DATA1_SCHEMA);
    }

    private void makeLeaderAndFollower() {
        makeLeaderAndFollower(PhysicalTablePath.of(DATA1_TABLE_PATH), tb);
    }

    private void makeLeaderAndFollower(
            PhysicalTablePath physicalTablePath, TableBucket tableBucket) {
        leaderRM.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                physicalTablePath,
                                tableBucket,
                                Arrays.asList(leaderServerId, followerServerId),
                                new LeaderAndIsr(
                                        leaderServerId,
                                        INITIAL_LEADER_EPOCH,
                                        Arrays.asList(leaderServerId, followerServerId),
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH),
                                3,
                                0L)),
                results ->
                        assertThat(results)
                                .singleElement()
                                .matches(NotifyLeaderAndIsrResultForBucket::succeeded));
        followerRM.becomeLeaderOrFollower(
                INITIAL_COORDINATOR_EPOCH,
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                physicalTablePath,
                                tableBucket,
                                Arrays.asList(leaderServerId, followerServerId),
                                new LeaderAndIsr(
                                        leaderServerId,
                                        INITIAL_LEADER_EPOCH,
                                        Arrays.asList(leaderServerId, followerServerId),
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH),
                                3,
                                0L)),
                result -> {});
    }

    private LocalDiskManager createLocalDiskManager(int serverId) throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, serverId);
        conf.set(ConfigOptions.SERVER_DATA_DISK_WRITE_LIMIT_RATIO, 1.0);
        conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath() + "/server-" + serverId);
        return LocalDiskManager.create(conf);
    }

    private ReplicaManager createReplicaManager(int serverId, LocalDiskManager localDiskManager)
            throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, serverId);
        conf.setString(ConfigOptions.DATA_DIR, tempDir.getAbsolutePath() + "/server-" + serverId);
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofHours(12));
        Scheduler scheduler = new FlussScheduler(2);
        scheduler.startup();

        LogManager logManager =
                LogManager.create(
                        conf,
                        zkClient,
                        scheduler,
                        manualClock,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager);
        logManager.startup();
        KvManager kvManager =
                KvManager.create(
                        conf,
                        zkClient,
                        logManager,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        localDiskManager,
                        null,
                        manualClock);
        kvManager.startup();
        if (serverId == leaderServerId) {
            leaderKvManager = kvManager;
        } else {
            followerKvManager = kvManager;
        }
        ReplicaManager replicaManager =
                new TestingReplicaManager(
                        conf,
                        scheduler,
                        logManager,
                        kvManager,
                        zkClient,
                        serverId,
                        new TabletServerMetadataCache(
                                new MetadataManager(
                                        null,
                                        conf,
                                        new LakeCatalogDynamicLoader(conf, null, true))),
                        RpcClient.create(conf, TestingClientMetricGroup.newInstance()),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        manualClock,
                        ioExecutor,
                        localDiskManager);
        replicaManager.startup();
        return replicaManager;
    }

    /**
     * TestingReplicaManager only for ReplicaFetcherThreadTest. override becomeLeaderOrFollower to
     * make sure that no fetcher task will be added to the ReplicaFetcherThread.
     */
    private static class TestingReplicaManager extends ReplicaManager {
        public TestingReplicaManager(
                Configuration conf,
                Scheduler scheduler,
                LogManager logManager,
                KvManager kvManager,
                ZooKeeperClient zkClient,
                int serverId,
                TabletServerMetadataCache metadataCache,
                RpcClient rpcClient,
                TabletServerMetricGroup serverMetricGroup,
                Clock clock,
                ExecutorService ioExecutor,
                LocalDiskManager localDiskManager)
                throws IOException {
            super(
                    conf,
                    scheduler,
                    logManager,
                    kvManager,
                    zkClient,
                    serverId,
                    metadataCache,
                    rpcClient,
                    new TestCoordinatorGateway(),
                    new TestingCompletedKvSnapshotCommitter(),
                    NOPErrorHandler.INSTANCE,
                    serverMetricGroup,
                    USER_METRICS,
                    new ScannerManager(conf, scheduler),
                    clock,
                    ioExecutor,
                    localDiskManager,
                    null);
        }

        @Override
        public void becomeLeaderOrFollower(
                int requestCoordinatorEpoch,
                List<NotifyLeaderAndIsrData> notifyLeaderAndIsrDataList,
                Consumer<List<NotifyLeaderAndIsrResultForBucket>> responseCallback) {
            for (NotifyLeaderAndIsrData data : notifyLeaderAndIsrDataList) {
                if (data.getLeader() == serverId) {
                    super.becomeLeaderOrFollower(
                            requestCoordinatorEpoch,
                            Collections.singletonList(data),
                            responseCallback);
                } else if (data.getReplicas().contains(serverId)) {
                    maybeCreateReplica(data).orElseThrow(AssertionError::new).makeFollower(data);
                }
            }
        }
    }

    private void appendToLeader(MemoryLogRecords records) throws Exception {
        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        leaderRM.appendRecordsToLog(
                1000, 1, Collections.singletonMap(tb, records), null, future::complete);
        assertThat(future.get().get(0).failed()).isFalse();
    }

    private static long firstBatchCommitTimestamp(Replica replica) throws Exception {
        return replica.getLogTablet()
                .read(0L, Integer.MAX_VALUE, FetchIsolation.LOG_END, true)
                .getRecords()
                .batches()
                .iterator()
                .next()
                .commitTimestamp();
    }
}
