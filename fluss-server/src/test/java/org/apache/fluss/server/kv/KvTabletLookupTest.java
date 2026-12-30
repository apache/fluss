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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.utils.ResourceGuard;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.types.Tuple2;

import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecords;
import static org.apache.fluss.testutils.DataTestUtils.getKeyValuePairs;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.function.ThrowingRunnable.unchecked;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests lookup isolation and resource lifetime while writes and close run concurrently. */
class KvTabletLookupTest extends ReplicaTestBase {
    private final ExecutorService executor = Executors.newFixedThreadPool(3);
    private KvTablet kvTablet;

    @AfterEach
    void stopExecutor() throws InterruptedException {
        executor.shutdownNow();
        assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void testLookupAfterHighWatermarkAdvancesBeforeCommittedView() throws Exception {
        Replica replica = createTablet();
        kvTablet.setFlushCompleteListener(null);
        List<byte[]> keys = Collections.singletonList("k".getBytes());
        kvTablet.putAsLeader(genKvRecordBatch(Tuple2.of("k", new Object[] {1, "value"})), null);
        flushAndWait(kvTablet, 1);
        assertThat(replica.lookups(keys)).containsOnlyNulls();

        replica.getLogTablet().updateHighWatermark(1);
        assertThat(replica.lookups(keys)).hasSize(1).doesNotContainNull();
    }

    @Test
    void testReadsAndPublicationProceedDuringNativeWrite() throws Exception {
        Replica replica = createTablet();
        kvTablet.setFlushCompleteListener(null);
        kvTablet.putAsLeader(genKvRecordBatch(Tuple2.of("k1", new Object[] {1, "first"})), null);
        flushAndWait(kvTablet, 1);
        kvTablet.putAsLeader(genKvRecordBatch(Tuple2.of("k2", new Object[] {2, "second"})), null);

        CompletableFuture<Void> writing = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        kvTablet.setBeforeNativeWrite(
                () -> {
                    writing.complete(null);
                    resume.join();
                });
        kvTablet.requestFlush(2, writing::completeExceptionally);
        Future<?> publication;
        try {
            writing.get(10, TimeUnit.SECONDS);
            byte[] key = "k1".getBytes();
            executor.submit(
                            () -> {
                                assertThat(replica.lookups(Collections.singletonList(key)))
                                        .containsOnlyNulls();
                                assertThat(replica.prefixLookup(key)).isEmpty();
                                assertThat(replica.limitKvScan(1).getRecordCount()).isZero();
                                OpenScanResult scan = scannerManager.createScanner(replica, null);
                                try {
                                    assertThat(scan.getLogOffset()).isZero();
                                    assertThat(scan.getContext()).isNull();
                                } finally {
                                    if (scan.getContext() != null) {
                                        scannerManager.removeScanner(scan.getContext());
                                    }
                                }
                                return null;
                            })
                    .get(10, TimeUnit.SECONDS);

            // Recompute HW while the second write still holds the tablet lock.
            publication =
                    executor.submit(
                            () -> {
                                replica.makeLeader(
                                        assignment(replica.getTableBucket(), TABLET_SERVER_ID, 0));
                                return null;
                            });
            waitUntil(
                    () -> replica.getLogHighWatermark() == 1,
                    Duration.ofSeconds(10),
                    "Publish the first write without waiting for the second");
            assertThat(
                            executor.submit(() -> replica.lookups(Collections.singletonList(key)))
                                    .get(10, TimeUnit.SECONDS))
                    .doesNotContainNull();
        } finally {
            resume.complete(null);
        }
        publication.get(10, TimeUnit.SECONDS);
    }

    @Test
    void testReadsRejectedWhileDemotionWaitsForFlush() throws Exception {
        Replica replica = createTablet(deletionVectorTable());
        kvTablet.putAsLeader(genKvRecordBatch(Tuple2.of("k", new Object[] {1, "value"})), null);
        CompletableFuture<Void> writing = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        kvTablet.setBeforeNativeWrite(
                () -> {
                    writing.complete(null);
                    resume.join();
                });
        kvTablet.requestFlush(1, writing::completeExceptionally);
        Future<Boolean> demotion;
        try {
            writing.get(10, TimeUnit.SECONDS);
            NotifyLeaderAndIsrData follower =
                    assignment(replica.getTableBucket(), TABLET_SERVER_ID + 1, 1);
            demotion = executor.submit(() -> replica.makeFollower(follower));
            waitUntil(
                    () -> !kvManager.getKv(replica.getTableBucket()).isPresent(),
                    Duration.ofSeconds(10),
                    "Waiting for demotion to remove the tablet before closing it");
            assertThat(demotion).isNotDone();
            assertRejected(() -> replica.lookups(Collections.singletonList("k".getBytes())));
            assertRejected(() -> replica.getDeletionVectors(null));
        } finally {
            resume.complete(null);
        }
        assertThat(demotion.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(kvTablet.getKvTabletDir()).doesNotExist();
    }

    @Test
    void testLookupKeepsItsVersionAcrossPublicationAndDemotion() throws Exception {
        Replica replica = createTablet();
        byte[] key = "k".getBytes();
        CompletableFuture<Void> reading = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        List<byte[]> keys =
                new AbstractList<byte[]>() {
                    @Override
                    public byte[] get(int index) {
                        reading.complete(null);
                        resume.join();
                        return key;
                    }

                    @Override
                    public int size() {
                        return 1;
                    }
                };
        Future<List<ByteArraySlice>> read = executor.submit(() -> replica.lookups(keys));
        Future<Boolean> demotion;
        try {
            reading.get(10, TimeUnit.SECONDS);
            executor.submit(
                            () ->
                                    replica.putRecordsToLeader(
                                            genKvRecordBatch(
                                                    Tuple2.of("k", new Object[] {1, "new"})),
                                            null,
                                            MergeMode.DEFAULT,
                                            0))
                    .get(10, TimeUnit.SECONDS);
            waitUntil(
                    () -> replica.getLogHighWatermark() == 1,
                    Duration.ofSeconds(10),
                    "A slow lookup must not delay publication");
            assertThat(replica.lookups(Collections.singletonList(key))).doesNotContainNull();

            NotifyLeaderAndIsrData follower =
                    assignment(replica.getTableBucket(), TABLET_SERVER_ID + 1, 1);
            demotion = executor.submit(() -> replica.makeFollower(follower));
            waitUntil(
                    kvTablet.getRocksDBKv().getResourceGuard()::isClosed,
                    Duration.ofSeconds(10),
                    "Demotion must wait for the lookup before closing RocksDB");
            assertThat(demotion).isNotDone();
            assertRejected(() -> replica.lookups(Collections.singletonList(key)));
        } finally {
            resume.complete(null);
        }
        assertThat(read.get(10, TimeUnit.SECONDS)).containsOnlyNulls();
        assertThat(demotion.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(kvTablet.getKvTabletDir()).doesNotExist();
    }

    @Test
    void testFailedReadsReleaseCommittedSnapshot() throws Exception {
        Replica replica = createTablet();
        byte[] key = getKeyValuePairs(genKvRecords(new Object[] {1, "value"})).get(0).f0;
        kvTablet.putAsLeader(genKvRecordBatch(new Object[] {1, "value"}), null);
        flushAndWait(kvTablet, Long.MAX_VALUE);
        waitUntil(
                () -> replica.getLogHighWatermark() == replica.getLocalLogEndOffset(),
                Duration.ofSeconds(10),
                "Publish before corrupting the SST");
        try (FlushOptions options = new FlushOptions().setWaitForFlush(true)) {
            kvTablet.getRocksDBKv().getDb().flush(options);
        }
        try (Stream<Path> files = Files.walk(kvTablet.getKvTabletDir().toPath())) {
            Path sst = files.filter(path -> path.toString().endsWith(".sst")).findFirst().get();
            try (RandomAccessFile file = new RandomAccessFile(sst.toFile(), "rw")) {
                int firstByte = file.readUnsignedByte();
                file.seek(0);
                file.writeByte(firstByte ^ 0xff);
            }
        }
        assertThatThrownBy(() -> replica.prefixLookup(key))
                .isInstanceOf(KvStorageException.class)
                .hasCauseInstanceOf(IOException.class)
                .hasRootCauseInstanceOf(RocksDBException.class)
                .satisfies(
                        error -> {
                            assertThat(error.getCause().getCause())
                                    .hasMessageContaining("checksum");
                        });

        assertThatThrownBy(() -> replica.lookups(Collections.singletonList(key)))
                .isInstanceOf(KvStorageException.class)
                .hasRootCauseInstanceOf(RocksDBException.class);
        assertThatThrownBy(() -> replica.limitKvScan(1))
                .isInstanceOf(KvStorageException.class)
                .hasRootCauseInstanceOf(RocksDBException.class);
        assertThatThrownBy(() -> scannerManager.createScanner(replica, null))
                .isInstanceOf(KvStorageException.class)
                .hasRootCauseInstanceOf(RocksDBException.class);

        RocksDBKv rocks = kvTablet.getRocksDBKv();
        ResourceGuard guard = rocks.getResourceGuard();
        Future<?> close;
        // Keep the DB open to inspect native snapshots after the tablet releases both owners.
        try (ResourceGuard.Lease ignored = guard.acquireResource()) {
            close =
                    executor.submit(
                            () -> {
                                kvTablet.close();
                                return null;
                            });
            waitUntil(guard::isClosed, Duration.ofSeconds(10), "Waiting for tablet close");
            assertThat(rocks.getDb().getLongProperty("rocksdb.num-snapshots")).isZero();
        }
        close.get(10, TimeUnit.SECONDS);
        assertThat(guard.getLeaseCount()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testConcurrentCloseOrDropWaitsForPhysicalClose(boolean drop) throws Exception {
        createTablet();
        ResourceGuard guard = kvTablet.getRocksDBKv().getResourceGuard();
        Future<?> first;
        FutureTask<Void> second =
                new FutureTask<>(unchecked(drop ? kvTablet::drop : kvTablet::close), null);
        Thread closer = new Thread(second);
        try (ResourceGuard.Lease ignored = guard.acquireResource()) {
            first = executor.submit(unchecked(kvTablet::close));
            waitUntil(guard::isClosed, Duration.ofSeconds(10), "Waiting for tablet close");
            closer.start();
            waitUntil(
                    () -> second.isDone() || closer.getState() == Thread.State.WAITING,
                    Duration.ofSeconds(10),
                    "Waiting for the second closer");
            assertThat(second).isNotDone();
            assertThat(kvTablet.getKvTabletDir()).exists();
        }
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertThat(kvTablet.getKvTabletDir().exists()).isEqualTo(!drop);
    }

    private void assertRejected(ThrowingCallable read) throws Exception {
        executor.submit(
                        () ->
                                assertThatThrownBy(read)
                                        .isInstanceOf(NotLeaderOrFollowerException.class))
                .get(10, TimeUnit.SECONDS);
    }

    private Replica createTablet() throws Exception {
        return createTablet(DATA1_TABLE_INFO_PK);
    }

    private Replica createTablet(TableInfo tableInfo) throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        Replica replica = makeReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, true, null, tableInfo);
        replica.makeLeader(assignment(bucket, TABLET_SERVER_ID, 0));
        kvTablet = replica.getKvTablet();
        return replica;
    }

    private static TableInfo deletionVectorTable() {
        TableDescriptor descriptor =
                TableDescriptor.builder(DATA1_TABLE_DESCRIPTOR_PK)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .property(
                                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                KvValueLayout.TAGGED.version())
                        .build();
        return TableInfo.of(
                DATA1_TABLE_PATH_PK,
                DATA1_TABLE_ID_PK,
                1,
                descriptor,
                DEFAULT_REMOTE_DATA_DIR,
                0,
                0);
    }

    private static NotifyLeaderAndIsrData assignment(TableBucket bucket, int leader, int epoch) {
        return new NotifyLeaderAndIsrData(
                DATA1_PHYSICAL_TABLE_PATH_PK,
                bucket,
                Arrays.asList(TABLET_SERVER_ID, TABLET_SERVER_ID + 1),
                new LeaderAndIsr(
                        leader,
                        epoch,
                        Collections.singletonList(leader),
                        Collections.emptyList(),
                        INITIAL_COORDINATOR_EPOCH,
                        epoch));
    }
}
