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
import org.apache.fluss.exception.BucketRescaleException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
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
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeProduceLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link WriterClient}. */
class WriterClientTest {
    private static final PhysicalTablePath PATH =
            PhysicalTablePath.of(TablePath.of("db", "writer_client"), "p");
    private static final long TABLE_ID = 10;
    private static final long PARTITION_ID = 20;

    @Test
    void testPartitionCountResolvedByAnotherCallerDoesNotRefresh() throws Exception {
        Cluster cached = cluster(2);
        MetadataUpdater updater = withoutRefresh(cached);

        assertThat(waitForBucketMetadata(updater, false, Duration.ZERO, () -> {})).isSameAs(cached);
    }

    @Test
    void testUnknownPartitionResolvesAfterRefresh() throws Exception {
        Cluster resolved = cluster(4);
        MetadataUpdater updater = updater(Cluster.empty(), attempt -> resolved);

        Cluster actual = waitForBucketMetadata(updater, false, Duration.ofSeconds(1), () -> {});

        assertThat(actual).isSameAs(resolved);
        assertThat(actual.getBucketCount(TableOrPartition.ofPartition(PARTITION_ID))).contains(4);
    }

    @Test
    void testMissingMetadataTimesOut() {
        MetadataUpdater updater = withoutRefresh(Cluster.empty());

        assertThatThrownBy(() -> waitForBucketMetadata(updater, false, Duration.ZERO, () -> {}))
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining(PATH.toString());
    }

    @Test
    void testStopsWhenWriterClosesDuringMetadataWait() {
        AtomicBoolean closed = new AtomicBoolean();
        MetadataUpdater updater =
                updater(
                        Cluster.empty(),
                        attempt -> {
                            assertThat(closed).as("writer closed before refresh").isFalse();
                            closed.set(true);
                            return null;
                        });
        Runnable checkWriterState =
                () -> {
                    if (closed.get()) {
                        throw new IllegalStateException("writer closed");
                    }
                };

        assertThatThrownBy(
                        () ->
                                waitForBucketMetadata(
                                        updater, false, Duration.ofSeconds(1), checkWriterState))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("writer closed");
    }

    @Test
    void testWrappedMetadataInterruptionRestoresThreadFlag() {
        FlussRuntimeException interrupted =
                new FlussRuntimeException("metadata", new InterruptedException());
        MetadataUpdater updater =
                updater(
                        Cluster.empty(),
                        attempt -> {
                            throw interrupted;
                        });

        try {
            assertThatThrownBy(
                            () ->
                                    waitForBucketMetadata(
                                            updater, false, Duration.ofSeconds(1), () -> {}))
                    .isSameAs(interrupted);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testPartitionAppearsAfterInitialMissingMetadata() throws Exception {
        Cluster resolved = cluster(4);
        MetadataUpdater updater =
                updater(
                        Cluster.empty(),
                        attempt -> {
                            if (attempt == 1) {
                                throw new PartitionNotExistException("not created yet");
                            }
                            return resolved;
                        });

        Cluster actual = waitForBucketMetadata(updater, true, Duration.ofSeconds(1), () -> {});

        assertThat(actual).isSameAs(resolved);
        assertThat(actual.getBucketCount(TableOrPartition.ofPartition(PARTITION_ID))).contains(4);
    }

    @Test
    void testMissingPartitionWithoutCreationFailsImmediately() {
        Cluster cached = cluster(2).invalidPhysicalTableBucketMeta(Collections.singleton(PATH));
        assertThat(cached.getPartitionId(PATH)).contains(PARTITION_ID);
        PartitionNotExistException missing = new PartitionNotExistException("partition dropped");
        MetadataUpdater updater =
                updater(
                        cached,
                        attempt -> {
                            throw missing;
                        });

        assertThatThrownBy(
                        () ->
                                waitForBucketMetadata(
                                        updater, false, Duration.ofSeconds(1), () -> {}))
                .isSameAs(missing);
    }

    @Test
    void testConcurrentWaitersReuseResolvedLayout() throws Exception {
        Cluster resolved = cluster(4);
        CompletableFuture<Void> refreshing = new CompletableFuture<>();
        CompletableFuture<Cluster> response = new CompletableFuture<>();
        MetadataUpdater updater =
                updater(
                        Cluster.empty(),
                        attempt -> {
                            assertThat(attempt).as("shared metadata refresh").isOne();
                            refreshing.complete(null);
                            return response.join();
                        });
        ExecutorService executor = Executors.newFixedThreadPool(2);
        AtomicReference<Thread> waitingThread = new AtomicReference<>();
        try {
            Future<Cluster> first =
                    executor.submit(
                            () ->
                                    waitForBucketMetadata(
                                            updater, true, Duration.ofSeconds(10), () -> {}));
            refreshing.get(10, TimeUnit.SECONDS);
            Future<Cluster> second =
                    executor.submit(
                            () -> {
                                waitingThread.set(Thread.currentThread());
                                return waitForBucketMetadata(
                                        updater, true, Duration.ofSeconds(10), () -> {});
                            });
            retry(
                    Duration.ofSeconds(10),
                    () -> {
                        assertThat(waitingThread.get()).isNotNull();
                        assertThat(waitingThread.get().getState()).isEqualTo(Thread.State.BLOCKED);
                    });
            response.complete(resolved);
            assertThat(first.get(10, TimeUnit.SECONDS)).isSameAs(resolved);
            assertThat(second.get(10, TimeUnit.SECONDS)).isSameAs(resolved);
        } finally {
            response.complete(resolved);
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
    void testOnlyCallerOutsideSenderWaitsForTentativeLayout() throws Exception {
        PhysicalTablePath otherPath = PhysicalTablePath.of(PATH.getTablePath(), "other");
        long otherId = PARTITION_ID + 1;
        TableInfo table =
                TableInfo.of(
                        PATH.getTablePath(),
                        TABLE_ID,
                        1,
                        TableDescriptor.builder()
                                .schema(DATA1_SCHEMA)
                                .partitionedBy("b")
                                .distributedBy(2, "a")
                                .build(),
                        DATA1_TABLE_INFO.getRemoteDataDir(),
                        0,
                        0);
        Map<PhysicalTablePath, Long> partitionIds = new HashMap<>();
        partitionIds.put(PATH, PARTITION_ID);
        partitionIds.put(otherPath, otherId);
        Cluster tentative = cluster(partitionIds, Collections.emptyMap());
        Cluster firstResolved =
                cluster(
                        partitionIds,
                        Collections.singletonMap(TableOrPartition.ofPartition(PARTITION_ID), 4));
        Cluster otherResolved =
                cluster(
                        partitionIds,
                        Collections.singletonMap(TableOrPartition.ofPartition(otherId), 1));
        CompletableFuture<Void> firstLayoutPublished = new CompletableFuture<>();
        CompletableFuture<Void> continueSender = new CompletableFuture<>();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(Collections.singletonMap(PATH.getTablePath(), table)) {
                    @Override
                    public void updatePhysicalTableMetadata(Set<PhysicalTablePath> paths) {
                        if (getCluster() == tentative && paths.contains(PATH)) {
                            updateCluster(firstResolved);
                            if (firstLayoutPublished.complete(null)) {
                                continueSender.join();
                                // Invalidate the layout before the sender consumes the first
                                // wakeup.
                                updateCluster(tentative);
                            }
                        }
                    }
                };
        updater.updateCluster(tentative);
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMinutes(1));
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofSeconds(30));
        WriterClient writer =
                new WriterClient(conf, updater, TestingWriterMetricGroup.newInstance(), null);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture<Exception> firstFailure = new CompletableFuture<>();
            CompletableFuture<Exception> callbackFailure = new CompletableFuture<>();
            byte[] firstKey = {1};
            int bucketId = new HashBucketAssigner().assignBucket(firstKey, 4);
            WriteRecord first = WriteRecord.forArrowAppend(table, PATH, row(1, "p"), firstKey);
            WriteRecord other =
                    WriteRecord.forArrowAppend(table, otherPath, row(2, "other"), new byte[] {2});
            writer.send(
                    first,
                    (bucket, offset, error) -> {
                        firstFailure.complete(error);
                        try {
                            writer.send(first.withBucket(bucketId), (b, o, e) -> {});
                            // Publish metadata only after the second partition has a tentative
                            // batch.
                            writer.send(other, (ignored, ignoredOffset, ignoredError) -> {});
                            updater.updateCluster(otherResolved);
                            writer.send(
                                    other.withBucket(0),
                                    (ignored, ignoredOffset, ignoredError) -> {});
                            callbackFailure.complete(null);
                        } catch (Exception e) {
                            callbackFailure.complete(e);
                        }
                    });

            firstLayoutPublished.get(10, TimeUnit.SECONDS);
            AtomicReference<Thread> callerThread = new AtomicReference<>();
            Future<?> explicitWrite =
                    caller.submit(
                            () -> {
                                callerThread.set(Thread.currentThread());
                                writer.send(
                                        first.withBucket(bucketId), (bucket, offset, error) -> {});
                            });
            retry(
                    Duration.ofSeconds(10),
                    () -> {
                        assertThat(callerThread.get()).isNotNull();
                        assertThat(callerThread.get().getState())
                                .isEqualTo(Thread.State.TIMED_WAITING);
                        assertThat(explicitWrite).isNotDone();
                        assertThat(firstFailure).isNotDone();
                    });
            continueSender.complete(null);
            explicitWrite.get(10, TimeUnit.SECONDS);
            assertThat(firstFailure.get(10, TimeUnit.SECONDS))
                    .isInstanceOf(BucketRescaleException.class);
            assertThat(callbackFailure.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage(
                            "The sender thread cannot wait for the bucket layout of "
                                    + otherPath
                                    + '.');
        } finally {
            continueSender.complete(null);
            caller.shutdownNow();
            writer.close(Duration.ZERO);
            assertThat(caller.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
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

    private static Cluster waitForBucketMetadata(
            MetadataUpdater updater,
            boolean awaitingPartitionCreation,
            Duration timeout,
            Runnable checkWriterState)
            throws InterruptedException, TimeoutException {
        return WriterClient.waitForBucketMetadata(
                PATH,
                updater,
                awaitingPartitionCreation,
                timeout.toMillis(),
                System.nanoTime(),
                checkWriterState);
    }

    private static MetadataUpdater updater(Cluster initial, IntFunction<Cluster> refresh) {
        return new MetadataUpdater(null, new Configuration(), initial) {
            private int attempts;

            @Override
            public void updatePhysicalTableMetadata(Set<PhysicalTablePath> paths) {
                assertThat(paths).containsExactly(PATH);
                Cluster refreshed = refresh.apply(++attempts);
                if (refreshed != null) {
                    cluster = refreshed;
                }
            }
        };
    }

    private static MetadataUpdater withoutRefresh(Cluster cached) {
        return updater(
                cached,
                attempt -> {
                    throw new AssertionError("Unexpected metadata refresh");
                });
    }

    private static Cluster cluster(int bucketCount) {
        return cluster(
                Collections.singletonMap(PATH, PARTITION_ID),
                Collections.singletonMap(TableOrPartition.ofPartition(PARTITION_ID), bucketCount));
    }

    private static Cluster cluster(
            Map<PhysicalTablePath, Long> partitionIds,
            Map<TableOrPartition, Integer> bucketCounts) {
        return new Cluster(
                Collections.emptyMap(),
                TestingMetadataUpdater.COORDINATOR,
                Collections.emptyMap(),
                Collections.singletonMap(PATH.getTablePath(), TABLE_ID),
                partitionIds,
                bucketCounts,
                Collections.emptyMap());
    }
}
