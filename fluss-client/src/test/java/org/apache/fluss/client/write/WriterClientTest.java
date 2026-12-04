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

package org.apache.fluss.client.write;

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.server.tablet.TestTabletServerGateway;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeProduceLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

/** Tests for {@link WriterClient}. */
class WriterClientTest {
    private static final PhysicalTablePath PATH =
            PhysicalTablePath.of(TablePath.of("db", "writer_client"), "p");
    private static final long TABLE_ID = 10;
    private static final long PARTITION_ID = 20;

    @Test
    void testPartitionCountResolvedByAnotherCallerDoesNotRefresh() throws Exception {
        Cluster cached = cluster(2);
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(cached);

        assertThat(
                        WriterClient.waitForBucketMetadata(
                                null, PATH, updater, false, Duration.ZERO, () -> {}))
                .isSameAs(cached);
        verify(updater).getCluster();
        verifyNoMoreInteractions(updater);
    }

    @Test
    void testUnknownPartitionResolvesAfterRefresh() throws Exception {
        Cluster resolved = cluster(4);
        AtomicReference<Cluster> snapshot = new AtomicReference<>(Cluster.empty());
        MetadataUpdater updater = updater(snapshot, resolved);

        Cluster actual =
                WriterClient.waitForBucketMetadata(
                        null, PATH, updater, false, Duration.ofSeconds(1), () -> {});

        assertThat(actual).isSameAs(resolved);
        assertThat(actual.getBucketCount(TableOrPartition.ofPartition(PARTITION_ID))).contains(4);
        verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testCachedOutOfRangeBucketRefreshesLayout() throws Exception {
        Cluster resolved = cluster(4, PARTITION_ID + 1);
        AtomicReference<Cluster> snapshot = new AtomicReference<>(cluster(2));
        MetadataUpdater updater = updater(snapshot, resolved);

        Cluster actual =
                WriterClient.waitForBucketMetadata(
                        2, PATH, updater, false, Duration.ofSeconds(1), () -> {});

        assertThat(actual).isSameAs(resolved);
        assertThat(actual.getBucketCount(TableOrPartition.ofPartition(PARTITION_ID + 1)))
                .contains(4);
        verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testFailedRefreshDoesNotAcceptCachedOutOfRangeLayout() throws Exception {
        Cluster resolved = cluster(4, PARTITION_ID + 1);
        AtomicReference<Cluster> snapshot = new AtomicReference<>(cluster(2));
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenAnswer(ignored -> snapshot.get());
        AtomicInteger refreshes = new AtomicInteger();
        doAnswer(
                        ignored -> {
                            if (refreshes.incrementAndGet() > 1) {
                                snapshot.set(resolved);
                                return resolved;
                            }
                            return null;
                        })
                .when(updater)
                .refreshPhysicalTableMetadata(Collections.singleton(PATH));

        assertThat(
                        WriterClient.waitForBucketMetadata(
                                2, PATH, updater, false, Duration.ofSeconds(1), () -> {}))
                .isSameAs(resolved);
        assertThat(refreshes).hasValue(2);
    }

    @Test
    void testMissingMetadataTimesOut() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(Cluster.empty());

        assertThatThrownBy(
                        () ->
                                WriterClient.waitForBucketMetadata(
                                        null, PATH, updater, false, Duration.ZERO, () -> {}))
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining(PATH.toString());
        verify(updater, never()).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testInterruptedWhileWaiting() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(Cluster.empty());

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(
                            () ->
                                    WriterClient.waitForBucketMetadata(
                                            null,
                                            PATH,
                                            updater,
                                            false,
                                            Duration.ofSeconds(1),
                                            () -> {}))
                    .isInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testStopsWhenWriterClosesDuringMetadataWait() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(Cluster.empty());
        AtomicInteger refreshes = new AtomicInteger();
        when(updater.refreshPhysicalTableMetadata(Collections.singleton(PATH)))
                .thenAnswer(
                        ignored -> {
                            refreshes.incrementAndGet();
                            return null;
                        });
        Runnable checkWriterState =
                () -> {
                    if (refreshes.get() > 0) {
                        throw new IllegalStateException("writer closed");
                    }
                };

        assertThatThrownBy(
                        () ->
                                WriterClient.waitForBucketMetadata(
                                        null,
                                        PATH,
                                        updater,
                                        false,
                                        Duration.ofSeconds(1),
                                        checkWriterState))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("writer closed");
        assertThat(refreshes).hasValue(1);
        verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testWrappedMetadataInterruptionRestoresThreadFlag() {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(Cluster.empty());
        FlussRuntimeException interrupted =
                new FlussRuntimeException("metadata", new InterruptedException());
        doThrow(interrupted)
                .when(updater)
                .refreshPhysicalTableMetadata(Collections.singleton(PATH));

        try {
            assertThatThrownBy(
                            () ->
                                    WriterClient.waitForBucketMetadata(
                                            null,
                                            PATH,
                                            updater,
                                            false,
                                            Duration.ofSeconds(1),
                                            () -> {}))
                    .isSameAs(interrupted);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testPartitionAppearsAfterInitialMissingMetadata() throws Exception {
        Cluster resolved = cluster(4);
        AtomicReference<Cluster> snapshot = new AtomicReference<>(Cluster.empty());
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenAnswer(ignored -> snapshot.get());
        AtomicInteger refreshes = new AtomicInteger();
        doAnswer(
                        ignored -> {
                            if (refreshes.incrementAndGet() == 1) {
                                throw new PartitionNotExistException("not created yet");
                            }
                            snapshot.set(resolved);
                            return resolved;
                        })
                .when(updater)
                .refreshPhysicalTableMetadata(Collections.singleton(PATH));

        Cluster actual =
                WriterClient.waitForBucketMetadata(
                        null, PATH, updater, true, Duration.ofSeconds(1), () -> {});

        assertThat(actual).isSameAs(resolved);
        assertThat(actual.getBucketCount(TableOrPartition.ofPartition(PARTITION_ID))).contains(4);
        assertThat(refreshes).hasValue(2);
    }

    @Test
    void testSuccessfulRefreshCanRejectOutOfRangeBucket() throws Exception {
        Cluster refreshed = cluster(2);
        MetadataUpdater updater = updater(new AtomicReference<>(cluster(2)), refreshed);

        assertThat(
                        WriterClient.waitForBucketMetadata(
                                2, PATH, updater, false, Duration.ofSeconds(1), () -> {}))
                .isSameAs(refreshed);
        verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testMissingPartitionWithoutCreationFailsImmediately() {
        Cluster cached = cluster(2).invalidPhysicalTableBucketMeta(Collections.singleton(PATH));
        assertThat(cached.getPartitionId(PATH)).contains(PARTITION_ID);
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(cached);
        PartitionNotExistException missing = new PartitionNotExistException("partition dropped");
        when(updater.refreshPhysicalTableMetadata(Collections.singleton(PATH))).thenThrow(missing);

        assertThatThrownBy(
                        () ->
                                WriterClient.waitForBucketMetadata(
                                        null,
                                        PATH,
                                        updater,
                                        false,
                                        Duration.ofSeconds(1),
                                        () -> {}))
                .isSameAs(missing);
        verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
    }

    @Test
    void testConcurrentWaitersReuseResolvedLayout() throws Exception {
        Cluster resolved = cluster(4);
        AtomicReference<Cluster> snapshot = new AtomicReference<>(Cluster.empty());
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenAnswer(ignored -> snapshot.get());
        CompletableFuture<Void> refreshing = new CompletableFuture<>();
        CompletableFuture<Void> resumeRefresh = new CompletableFuture<>();
        when(updater.refreshPhysicalTableMetadata(Collections.singleton(PATH)))
                .thenAnswer(
                        ignored -> {
                            refreshing.complete(null);
                            resumeRefresh.get(10, TimeUnit.SECONDS);
                            snapshot.set(resolved);
                            return resolved;
                        });
        ExecutorService executor = Executors.newFixedThreadPool(2);
        AtomicReference<Thread> waitingThread = new AtomicReference<>();
        try {
            Future<Cluster> first =
                    executor.submit(
                            () ->
                                    WriterClient.waitForBucketMetadata(
                                            null,
                                            PATH,
                                            updater,
                                            true,
                                            Duration.ofSeconds(10),
                                            () -> {}));
            refreshing.get(10, TimeUnit.SECONDS);
            Future<Cluster> second =
                    executor.submit(
                            () -> {
                                waitingThread.set(Thread.currentThread());
                                return WriterClient.waitForBucketMetadata(
                                        null,
                                        PATH,
                                        updater,
                                        true,
                                        Duration.ofSeconds(10),
                                        () -> {});
                            });
            retry(
                    Duration.ofSeconds(10),
                    () -> {
                        assertThat(waitingThread.get()).isNotNull();
                        assertThat(waitingThread.get().getState()).isEqualTo(Thread.State.BLOCKED);
                    });
            resumeRefresh.complete(null);
            assertThat(first.get(10, TimeUnit.SECONDS)).isSameAs(resolved);
            assertThat(second.get(10, TimeUnit.SECONDS)).isSameAs(resolved);
            verify(updater).refreshPhysicalTableMetadata(Collections.singleton(PATH));
        } finally {
            resumeRefresh.complete(null);
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void testExpiredWaiterDoesNotRefreshAfterAcquiringLock() throws Exception {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenReturn(Cluster.empty());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<Thread> waitingThread = new AtomicReference<>();
        AtomicReference<Long> waitStarted = new AtomicReference<>();
        Duration timeout = Duration.ofMillis(100);
        try {
            Future<Cluster> result;
            synchronized (updater) {
                result =
                        executor.submit(
                                () -> {
                                    waitingThread.set(Thread.currentThread());
                                    return WriterClient.waitForBucketMetadata(
                                            null,
                                            PATH,
                                            updater,
                                            false,
                                            timeout,
                                            () ->
                                                    waitStarted.compareAndSet(
                                                            null, System.nanoTime()));
                                });
                retry(
                        Duration.ofSeconds(10),
                        () -> {
                            assertThat(waitingThread.get()).isNotNull();
                            assertThat(waitingThread.get().getState())
                                    .isEqualTo(Thread.State.BLOCKED);
                            assertThat(waitStarted.get()).isNotNull();
                            assertThat(System.nanoTime() - waitStarted.get())
                                    .isGreaterThan(timeout.toNanos());
                        });
            }
            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TimeoutException.class);
            verify(updater, never()).refreshPhysicalTableMetadata(Collections.singleton(PATH));
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void testCloseFromWriteCallbackDoesNotWaitForPendingWrites() throws Exception {
        TestTabletServerGateway gateway =
                new TestTabletServerGateway(false, Collections.emptySet());
        TestingMetadataUpdater metadataUpdater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(1, gateway)
                        .withTabletServerGateway(2, gateway)
                        .withTabletServerGateway(3, gateway)
                        .build();
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        WriterClient writer =
                new WriterClient(
                        conf, metadataUpdater, TestingWriterMetricGroup.newInstance(), null);
        ExecutorService responseThread = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture<Exception> firstWrite = new CompletableFuture<>();
            CompletableFuture<Void> closedInCallback = new CompletableFuture<>();
            writer.send(
                    appendRecord(1),
                    (tb, leo, e) -> {
                        firstWrite.complete(e);
                        writer.close(Duration.ofMillis(Long.MAX_VALUE));
                        closedInCallback.complete(null);
                    });
            retry(Duration.ofSeconds(20), () -> assertThat(gateway.pendingRequestSize()).isOne());
            CompletableFuture<Exception> secondWrite = new CompletableFuture<>();
            AtomicInteger secondCallbacks = new AtomicInteger();
            writer.send(
                    appendRecord(2),
                    (tb, leo, e) -> {
                        secondCallbacks.incrementAndGet();
                        secondWrite.complete(e);
                    });
            retry(
                    Duration.ofSeconds(20),
                    () -> assertThat(gateway.pendingRequestSize()).isEqualTo(2));

            ProduceLogResponse firstResponse = successResponse(gateway, 0);
            ProduceLogResponse secondResponse = successResponse(gateway, 1);
            responseThread.submit(() -> gateway.response(0, firstResponse));

            assertThat(closedInCallback).succeedsWithin(Duration.ofSeconds(20));
            assertThat(firstWrite).isCompletedWithValue(null);
            assertThat(secondWrite.get(20, TimeUnit.SECONDS))
                    .isInstanceOf(FlussRuntimeException.class)
                    .hasMessageContaining("force closed");

            responseThread
                    .submit(() -> gateway.response(0, secondResponse))
                    .get(20, TimeUnit.SECONDS);
            assertThat(secondCallbacks).hasValue(1);
            assertThat(responseThread.submit(WriteBatch::isInCallback).get(20, TimeUnit.SECONDS))
                    .isFalse();
        } finally {
            writer.close(Duration.ZERO);
            responseThread.shutdownNow();
            assertThat(responseThread.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void testExplicitBucketReportsRecreatedNonPartitionedTable() throws Exception {
        TableInfo replacement =
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        DATA1_TABLE_INFO.getTableId() + 1,
                        1,
                        DATA1_TABLE_INFO.toTableDescriptor(),
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        0,
                        0);
        TestingMetadataUpdater metadata =
                new TestingMetadataUpdater(Collections.singletonMap(DATA1_TABLE_PATH, replacement));
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ZERO);
        WriterClient writer =
                new WriterClient(conf, metadata, TestingWriterMetricGroup.newInstance(), null);
        try {
            CompletableFuture<Exception> completion = new CompletableFuture<>();
            writer.send(appendRecord(1).withBucket(0), (bucket, leo, e) -> completion.complete(e));
            assertThat(completion.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(TableNotExistException.class);
        } finally {
            writer.close(Duration.ZERO);
        }
    }

    private static WriteRecord appendRecord(int id) {
        return WriteRecord.forArrowAppend(
                DATA1_TABLE_INFO, PhysicalTablePath.of(DATA1_TABLE_PATH), row(id, "a"), null);
    }

    private static ProduceLogResponse successResponse(TestTabletServerGateway gateway, int index) {
        ProduceLogRequest request = (ProduceLogRequest) gateway.getRequest(index);
        TableBucket bucket =
                new TableBucket(request.getTableId(), request.getBucketsReqAt(0).getBucketId());
        return makeProduceLogResponse(
                Collections.singletonList(new ProduceLogResultForBucket(bucket, 0, 1)));
    }

    private static MetadataUpdater updater(
            AtomicReference<Cluster> snapshot, Cluster afterRefresh) {
        MetadataUpdater updater = mock(MetadataUpdater.class);
        when(updater.getCluster()).thenAnswer(ignored -> snapshot.get());
        doAnswer(
                        ignored -> {
                            snapshot.set(afterRefresh);
                            return afterRefresh;
                        })
                .when(updater)
                .refreshPhysicalTableMetadata(Collections.singleton(PATH));
        return updater;
    }

    private static Cluster cluster(int bucketCount) {
        return cluster(bucketCount, PARTITION_ID);
    }

    private static Cluster cluster(int bucketCount, long partitionId) {
        return new Cluster(
                Collections.emptyMap(),
                null,
                Collections.emptyMap(),
                Collections.singletonMap(PATH.getTablePath(), TABLE_ID),
                Collections.singletonMap(PATH, partitionId),
                Collections.singletonMap(TableOrPartition.ofPartition(partitionId), bucketCount),
                Collections.emptyMap());
    }
}
