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

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.AuthorizationException;
import org.apache.fluss.exception.DiskWriteLockedException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.TooManyPartitionsException;
import org.apache.fluss.exception.UnknownWriterIdException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.ProduceLogDataForBucket;
import org.apache.fluss.server.entity.PutKvDataForBucket;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.clock.SystemClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA2_TABLE_ID;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.rpc.protocol.Errors.SCHEMA_NOT_EXIST;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeProduceLogResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makePutKvResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toProduceLogDataForBuckets;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toPutKvDataForBuckets;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ITCase for {@link Sender}. */
final class SenderTest {
    private static final int TOTAL_MEMORY_SIZE = 1024 * 1024;
    private static final int MAX_REQUEST_SIZE = 1024 * 1024;
    private static final int BATCH_SIZE = 16 * 1024;
    private static final int PAGE_SIZE = 256;
    private static final int REQUEST_TIMEOUT = 5000;
    private static final short ACKS_ALL = -1;
    private static final int MAX_INFLIGHT_REQUEST_PER_BUCKET = 5;

    private final TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
    private TestingMetadataUpdater metadataUpdater;
    private RecordAccumulator accumulator = null;
    private TestingBucketAssigner bucketAssigner;
    private Sender sender = null;
    private TestingWriterMetricGroup writerMetricGroup;
    private Clock clock = SystemClock.getInstance();

    // TODO add more tests as kafka SenderTest.

    @BeforeEach
    public void setup() {
        metadataUpdater = initializeMetadataUpdater();
        writerMetricGroup = TestingWriterMetricGroup.newInstance();
        sender = setupWithIdempotenceState();
    }

    @AfterEach
    public void teardown() throws Exception {
        sender.destroyResources();
    }

    @Test
    void testPotentialExpirationUsesAutoPartitionTimeUnit() {
        TableInfo tableInfo = createPartitionedTableInfo(AutoPartitionTimeUnit.HOUR, 48, true);
        Instant now = Instant.parse("2026-08-24T00:00:00Z");

        assertThat(
                        WriterClient.mayBeExpiredHistoricalPartition(
                                PhysicalTablePath.of(tableInfo.getTablePath(), "2026082123"),
                                tableInfo,
                                now))
                .isTrue();
        assertThat(
                        WriterClient.mayBeExpiredHistoricalPartition(
                                PhysicalTablePath.of(tableInfo.getTablePath(), "2026082200"),
                                tableInfo,
                                now))
                .isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReroutesWriteAfterExplicitMissingPartitionResponse(boolean historicalCountKnown)
            throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = createHistoricalTableInfo();
        PhysicalTablePath originalPath = PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket originalBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        TableBucket historicalBucket = new TableBucket(tableInfo.getTableId(), 22L, 0);
        metadataUpdater = missingPartitionMetadataUpdater(tableInfo, originalPath);
        Map<PhysicalTablePath, TableBucket> tableBucketsByPath = new HashMap<>();
        tableBucketsByPath.put(originalPath, originalBucket);
        tableBucketsByPath.put(historicalPath, historicalBucket);
        Map<TableOrPartition, Integer> bucketCounts = new HashMap<>();
        bucketCounts.put(
                TableOrPartition.ofPartition(originalBucket.getPartitionId()),
                tableInfo.getNumBuckets());
        if (historicalCountKnown) {
            bucketCounts.put(
                    TableOrPartition.ofPartition(historicalBucket.getPartitionId()),
                    tableInfo.getNumBuckets());
        }
        // Historical rerouting only needs the target partition ID. Its bucket count is fixed,
        // including when legacy metadata does not expose the historical partition's count.
        metadataUpdater.updateCluster(
                partitionedCluster(tableInfo, tableBucketsByPath, bucketCounts));
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        idempotenceManager.setWriterId(0L);
        sender = setupWithIdempotenceState(idempotenceManager);

        CompletableFuture<Exception> future =
                appendKvRecord(tableInfo, originalPath, 1, metadataUpdater.getCluster());
        // Send the first attempt to the original partition.
        sender.runOnce();

        TestTabletServerGateway gateway = node1Gateway();
        // The explicit rejection re-enqueues the batch and invalidates the original metadata.
        gateway.response(
                0, createPutKvResponse(originalBucket, Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION));
        assertThat(future).isNotDone();

        // With no request left in flight, the missing original target can be safely rerouted.
        sender.runOnce();
        assertThat(future).isNotDone();
        assertThat(idempotenceManager.inflightBatchSize(originalBucket)).isZero();
        assertThat(metadataUpdater.getCluster().getPartitionId(originalPath)).isNotPresent();

        // The retry targets the historical bucket while preserving the original partition name.
        sender.runOnce();
        PutKvRequest historicalRequest = (PutKvRequest) gateway.getRequest(0);
        assertThat(historicalRequest.getBucketsReqsCount()).isOne();
        assertThat(historicalRequest.getBucketsReqAt(0).getPartitionId())
                .isEqualTo(historicalBucket.getPartitionId());
        assertThat(historicalRequest.getBucketsReqAt(0).getOriginalPartitionName())
                .isEqualTo(originalPath.getPartitionName());
        assertThat(historicalRequest.getBucketsReqAt(0).getRoutingBucketCount())
                .isEqualTo(tableInfo.getNumBuckets());
        List<PutKvDataForBucket> historicalData = toPutKvDataForBuckets(historicalRequest);
        assertThat(historicalData).hasSize(1);
        assertThat(historicalData.get(0).records().writerId()).isEqualTo(0L);
        assertThat(historicalData.get(0).records().batchSequence()).isZero();
        assertThat(idempotenceManager.inflightBatchSize(historicalBucket)).isOne();

        gateway.response(
                0,
                makePutKvResponse(
                        Collections.singletonList(
                                PutKvResultForBucket.historicalSuccess(
                                        historicalBucket, 1L, originalPath.getPartitionName()))));
        assertThat(future.get()).isNull();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testInvalidatesMetadataOnceBeforePublishingRetries(boolean kv, boolean rpcFailure)
            throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = kv ? DATA1_TABLE_INFO_PK : DATA1_TABLE_INFO;
        PhysicalTablePath path = PhysicalTablePath.of(tableInfo.getTablePath());
        List<Set<PhysicalTablePath>> invalidations = new ArrayList<>();
        List<Boolean> retriesQueuedAtInvalidation = new ArrayList<>();
        metadataUpdater =
                metadataUpdaterRecordingInvalidations(
                        tableInfo, invalidations, retriesQueuedAtInvalidation);
        TableBucket firstBucket = new TableBucket(tableInfo.getTableId(), 0);
        TableBucket secondBucket = new TableBucket(tableInfo.getTableId(), 1);
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(
                                TestingMetadataUpdater.NODE1.id(), TestingMetadataUpdater.NODE1),
                        TestingMetadataUpdater.COORDINATOR,
                        Collections.singletonMap(
                                path,
                                Arrays.asList(
                                        new BucketLocation(path, firstBucket, 1, new int[] {1}),
                                        new BucketLocation(path, secondBucket, 1, new int[] {1}))),
                        Collections.singletonMap(tableInfo.getTablePath(), tableInfo.getTableId()),
                        Collections.emptyMap(),
                        Collections.singletonMap(
                                TableOrPartition.ofTable(tableInfo.getTableId()),
                                tableInfo.getNumBuckets()),
                        Collections.emptyMap());
        metadataUpdater.updateCluster(cluster);
        sender = setupWithIdempotenceState();
        CompletableFuture<Exception> firstResult = appendDiskTestRecord(kv, firstBucket, 1);
        CompletableFuture<Exception> secondResult = appendDiskTestRecord(kv, secondBucket, 2);
        sender.runOnce();

        TestTabletServerGateway gateway = node1Gateway();
        assertThat(gateway.pendingRequestSize()).isOne();
        ApiMessage request = gateway.getRequest(0);
        assertThat(
                        kv
                                ? ((PutKvRequest) request).getBucketsReqsCount()
                                : ((ProduceLogRequest) request).getBucketsReqsCount())
                .isEqualTo(2);
        if (rpcFailure) {
            gateway.failRequest(0, Errors.NOT_LEADER_OR_FOLLOWER.exception());
        } else {
            gateway.response(
                    0,
                    kv
                            ? makePutKvResponse(
                                    Arrays.asList(
                                            new PutKvResultForBucket(
                                                    firstBucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError()),
                                            new PutKvResultForBucket(
                                                    secondBucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError())))
                            : makeProduceLogResponse(
                                    Arrays.asList(
                                            new ProduceLogResultForBucket(
                                                    firstBucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError()),
                                            new ProduceLogResultForBucket(
                                                    secondBucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError()))));
        }

        assertThat(invalidations).containsExactly(Collections.singleton(path));
        assertThat(retriesQueuedAtInvalidation).containsExactly(false);
        assertThat(firstResult).isNotDone();
        assertThat(secondResult).isNotDone();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(2);
        assertThat(metadataUpdater.getCluster().getBucketLocation(firstBucket)).isEmpty();
        assertThat(metadataUpdater.getCluster().getBucketLocation(secondBucket)).isEmpty();
        assertThat(accumulator.hasUnDrained()).isTrue();
        accumulator.abortAllBatches(new RuntimeException("test cleanup"));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testInvalidatesHistoricalTargetOnceBeforePublishingRetries(boolean kv, boolean rpcFailure)
            throws Exception {
        sender.destroyResources();
        TableInfo info = createHistoricalTableInfo(AutoPartitionTimeUnit.DAY, 7, kv);
        PhysicalTablePath firstOriginal = PhysicalTablePath.of(info.getTablePath(), "20000101");
        PhysicalTablePath secondOriginal = PhysicalTablePath.of(info.getTablePath(), "20000102");
        PhysicalTablePath historical =
                PhysicalTablePath.of(info.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket bucket = new TableBucket(info.getTableId(), 22L, 0);
        List<Set<PhysicalTablePath>> invalidations = new ArrayList<>();
        List<Boolean> retriesQueuedAtInvalidation = new ArrayList<>();
        metadataUpdater =
                metadataUpdaterRecordingInvalidations(
                        info, invalidations, retriesQueuedAtInvalidation);
        metadataUpdater.updateCluster(
                partitionedCluster(info, Collections.singletonMap(historical, bucket)));
        sender = setupWithIdempotenceState();
        accumulator.checkAndCacheHistoricalPartitionEnabled(info);
        List<CompletableFuture<Exception>> results = new ArrayList<>();
        for (PhysicalTablePath original : Arrays.asList(firstOriginal, secondOriginal)) {
            accumulator.routeWritesTo(info, original, historical, bucket.getPartitionId());
            if (kv) {
                results.add(appendKvRecord(info, original, 1, metadataUpdater.getCluster()));
            } else {
                CompletableFuture<Exception> result = new CompletableFuture<>();
                results.add(result);
                bucketAssigner.setBucketId(0);
                accumulator.append(
                        WriteRecord.forArrowAppend(
                                info, original, row(1, original.getPartitionName()), null),
                        (tb, offset, error) -> result.complete(error),
                        metadataUpdater.getCluster());
            }
        }
        sender.runOnce();
        TestTabletServerGateway gateway = node1Gateway();
        assertThat(gateway.pendingRequestSize()).isOne();
        ApiMessage request = gateway.getRequest(0);
        assertThat(
                        kv
                                ? ((PutKvRequest) request).getBucketsReqsCount()
                                : ((ProduceLogRequest) request).getBucketsReqsCount())
                .isEqualTo(2);
        if (rpcFailure) {
            gateway.failRequest(0, Errors.NOT_LEADER_OR_FOLLOWER.exception());
        } else {
            gateway.response(
                    0,
                    kv
                            ? makePutKvResponse(
                                    Arrays.asList(
                                            PutKvResultForBucket.historicalFailure(
                                                    bucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError(),
                                                    firstOriginal.getPartitionName()),
                                            PutKvResultForBucket.historicalFailure(
                                                    bucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError(),
                                                    secondOriginal.getPartitionName())))
                            : makeProduceLogResponse(
                                    Arrays.asList(
                                            ProduceLogResultForBucket.historicalFailure(
                                                    bucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError(),
                                                    firstOriginal.getPartitionName()),
                                            ProduceLogResultForBucket.historicalFailure(
                                                    bucket,
                                                    Errors.NOT_LEADER_OR_FOLLOWER.toApiError(),
                                                    secondOriginal.getPartitionName()))));
        }
        assertThat(invalidations).containsExactly(Collections.singleton(historical));
        assertThat(retriesQueuedAtInvalidation).containsExactly(false);
        results.forEach(result -> assertThat(result).isNotDone());
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(2);
        assertThat(metadataUpdater.getCluster().getBucketLocation(bucket)).isEmpty();
        assertThat(accumulator.hasUnDrained()).isTrue();
        accumulator.abortAllBatches(new RuntimeException("test cleanup"));
    }

    private TestingMetadataUpdater metadataUpdaterRecordingInvalidations(
            TableInfo info,
            List<Set<PhysicalTablePath>> invalidations,
            List<Boolean> retriesQueuedAtInvalidation) {
        return new TestingMetadataUpdater(Collections.singletonMap(info.getTablePath(), info)) {
            @Override
            public void invalidPhysicalTableBucketMeta(
                    Set<PhysicalTablePath> physicalTablesToInvalid) {
                if (!physicalTablesToInvalid.isEmpty()) {
                    invalidations.add(new HashSet<>(physicalTablesToInvalid));
                    retriesQueuedAtInvalidation.add(accumulator.hasUnDrained());
                }
                super.invalidPhysicalTableBucketMeta(physicalTablesToInvalid);
            }
        };
    }

    @ParameterizedTest
    @CsvSource({"2, 4", "4, 2"})
    void testServerValidatesResolvedBucketCount(int initialCount, int updatedCount)
            throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = createPartitionedTableInfo(AutoPartitionTimeUnit.DAY, 7, false);
        PhysicalTablePath partitionPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        TableBucket tableBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        Map<TableOrPartition, Integer> bucketCounts = new HashMap<>();
        bucketCounts.put(TableOrPartition.ofPartition(tableBucket.getPartitionId()), initialCount);
        metadataUpdater.updateCluster(
                partitionedCluster(
                        tableInfo,
                        Collections.singletonMap(partitionPath, tableBucket),
                        bucketCounts));
        sender = setupWithIdempotenceState();

        CompletableFuture<Exception> future =
                appendKvRecord(tableInfo, partitionPath, 1, metadataUpdater.getCluster());
        bucketCounts.put(TableOrPartition.ofPartition(tableBucket.getPartitionId()), updatedCount);
        metadataUpdater.updateCluster(
                partitionedCluster(
                        tableInfo,
                        Collections.singletonMap(partitionPath, tableBucket),
                        bucketCounts));
        sender.runOnce();

        PutKvRequest request = (PutKvRequest) node1Gateway().getRequest(0);
        assertThat(request.getBucketsReqsCount()).isOne();
        assertThat(request.getBucketsReqAt(0).getRoutingBucketCount()).isEqualTo(initialCount);
        assertThat(future).isNotDone();
        assertThat(sender.isRunning()).isTrue();

        // Metadata changes do not rewrite or reject resolved batches. The server validates
        // the count carried by the request and reports any stale routing.
        finishRequest(
                tableBucket, 0, createPutKvResponse(tableBucket, Errors.INVALID_BUCKET_ROUTING));
        assertThat(sender.isRunning()).isFalse();
        sender.runOnce();
        assertThat(future.get()).isInstanceOf(InvalidBucketRoutingException.class);
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchForBucketMissingFromCachedLayoutIsCheckedWithCoordinator(boolean bucketExists)
            throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = createPartitionedTableInfo(AutoPartitionTimeUnit.DAY, 7, false);
        PhysicalTablePath partitionPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        TableBucket staleBucket = new TableBucket(tableInfo.getTableId(), 21L, 3);
        Map<TableOrPartition, Integer> bucketCounts = new HashMap<>();
        bucketCounts.put(TableOrPartition.ofPartition(staleBucket.getPartitionId()), 4);
        metadataUpdater.updateCluster(
                partitionedCluster(
                        tableInfo,
                        Collections.singletonMap(partitionPath, staleBucket),
                        bucketCounts));
        sender = setupWithIdempotenceState();

        accumulator.checkAndCacheHistoricalPartitionEnabled(tableInfo);
        BinaryRow row =
                compactedRow(
                        tableInfo.getRowType(), new Object[] {1, partitionPath.getPartitionName()});
        byte[] key =
                new CompactedKeyEncoder(
                                tableInfo.getRowType(),
                                tableInfo.getSchema().getPrimaryKeyIndexes())
                        .encodeKey(row);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        bucketAssigner.setBucketId(staleBucket.getBucket());
        accumulator.append(
                WriteRecord.forUpsert(
                        tableInfo, partitionPath, row, key, key, WriteFormat.COMPACTED_KV, null),
                (tableBucket, logEndOffset, error) -> future.complete(error),
                metadataUpdater.getCluster());

        // The cached layout shows one bucket, but only the coordinator decides if bucket 3 exists.
        bucketCounts.put(TableOrPartition.ofPartition(staleBucket.getPartitionId()), 1);
        TableBucket currentBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        metadataUpdater.updateCluster(
                partitionedCluster(
                        tableInfo,
                        Collections.singletonMap(partitionPath, currentBucket),
                        bucketCounts));
        CompletableFuture<OptionalInt> coordinatorBucketCount = new CompletableFuture<>();
        metadataUpdater.setCoordinatorBucketCount(partitionPath, coordinatorBucketCount);
        sender.runOnce();
        assertThat(future).isNotDone();
        coordinatorBucketCount.complete(OptionalInt.of(bucketExists ? 4 : 1));
        sender.runOnce();
        assertThat(metadataUpdater.bucketLayoutChecks()).isEqualTo(1);
        if (bucketExists) {
            // The write is valid, so it keeps waiting for the leader of bucket 3.
            assertThat(future).isNotDone();
            assertThat(accumulator.hasIncomplete()).isTrue();
            assertThat(accumulator.getReadyDeque(partitionPath, staleBucket.getBucket()))
                    .hasSize(1);
        } else {
            assertThat(future.get())
                    .isInstanceOf(InvalidBucketRoutingException.class)
                    .hasMessageContaining("from 4 to 1");
            assertThat(accumulator.hasIncomplete()).isFalse();
        }
        // Other tables share the writer, so it keeps running.
        assertThat(sender.isRunning()).isTrue();
    }

    @Test
    void testAbortsOnlyMissingPartitionWhenRerouteIsUnsafe() throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = createHistoricalTableInfo();
        PhysicalTablePath missingPath = PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        PhysicalTablePath activePath = PhysicalTablePath.of(tableInfo.getTablePath(), "20990102");
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket missingBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        TableBucket historicalBucket = new TableBucket(tableInfo.getTableId(), 22L, 0);
        TableBucket activeBucket = new TableBucket(tableInfo.getTableId(), 23L, 0);
        metadataUpdater = missingPartitionMetadataUpdater(tableInfo, missingPath);
        Map<PhysicalTablePath, TableBucket> tableBucketsByPath = new HashMap<>();
        tableBucketsByPath.put(missingPath, missingBucket);
        tableBucketsByPath.put(activePath, activeBucket);
        tableBucketsByPath.put(historicalPath, historicalBucket);
        metadataUpdater.updateCluster(partitionedCluster(tableInfo, tableBucketsByPath));
        sender = setupWithIdempotenceState();

        CompletableFuture<Exception> firstMissingFuture =
                appendKvRecord(tableInfo, missingPath, 1, metadataUpdater.getCluster());
        sender.runOnce();
        // Keep a second request to the same original target in flight.
        CompletableFuture<Exception> secondMissingFuture =
                appendKvRecord(tableInfo, missingPath, 2, metadataUpdater.getCluster());
        sender.runOnce();

        TestTabletServerGateway gateway = node1Gateway();
        // Reject the first request while the second one is still awaiting a response.
        gateway.response(
                0, createPutKvResponse(missingBucket, Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION));
        assertThat(firstMissingFuture).isNotDone();
        assertThat(secondMissingFuture).isNotDone();

        // A write to another partition verifies that abort remains scoped to the missing target.
        CompletableFuture<Exception> activeFuture =
                appendKvRecord(tableInfo, activePath, 3, metadataUpdater.getCluster());
        sender.runOnce();

        assertThat(firstMissingFuture.get())
                .isInstanceOf(PartitionNotExistException.class)
                .hasMessageContaining(missingPath.toString());
        assertThat(secondMissingFuture.get())
                .isInstanceOf(PartitionNotExistException.class)
                .hasMessageContaining(missingPath.toString());
        assertThat(activeFuture).isNotDone();

        // Complete the request that was still in flight when its batches were aborted.
        gateway.response(
                0, createPutKvResponse(missingBucket, Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION));
        gateway.response(0, createPutKvResponse(activeBucket, 1L));
        assertThat(activeFuture.get()).isNull();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "true,true"})
    void testNormalAndHistoricalPutRequests(boolean diskRejected, boolean rpcFailure)
            throws Exception {
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        sender.destroyResources();
        TableInfo tableInfo = createHistoricalTableInfo();
        PhysicalTablePath activePath = PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        PhysicalTablePath firstOriginalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), "20000101");
        PhysicalTablePath secondOriginalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), "20000102");
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket activeBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        TableBucket historicalBucket = new TableBucket(tableInfo.getTableId(), 22L, 0);

        Map<PhysicalTablePath, TableBucket> tableBucketsByPath = new HashMap<>();
        tableBucketsByPath.put(activePath, activeBucket);
        tableBucketsByPath.put(historicalPath, historicalBucket);
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(tableInfo.getTablePath(), tableInfo));
        metadataUpdater.updateCluster(partitionedCluster(tableInfo, tableBucketsByPath));
        sender = setupWithIdempotenceState();

        CompletableFuture<Exception> activeFuture =
                appendKvRecord(tableInfo, activePath, 1, metadataUpdater.getCluster());
        accumulator.routeWritesTo(
                tableInfo, firstOriginalPath, historicalPath, historicalBucket.getPartitionId());
        accumulator.routeWritesTo(
                tableInfo, secondOriginalPath, historicalPath, historicalBucket.getPartitionId());
        CompletableFuture<Exception> firstHistoricalFuture =
                appendKvRecord(tableInfo, firstOriginalPath, 2, metadataUpdater.getCluster());
        CompletableFuture<Exception> secondHistoricalFuture =
                appendKvRecord(tableInfo, secondOriginalPath, 3, metadataUpdater.getCluster());

        sender.runOnce();

        TestTabletServerGateway gateway = node1Gateway();
        assertThat(gateway.pendingRequestSize()).isEqualTo(2);

        PutKvRequest normalRequest = (PutKvRequest) gateway.getRequest(0);
        assertThat(normalRequest.getBucketsReqsCount()).isOne();
        assertThat(normalRequest.getBucketsReqAt(0).getPartitionId())
                .isEqualTo(activeBucket.getPartitionId());
        assertThat(normalRequest.getBucketsReqAt(0).hasOriginalPartitionName()).isFalse();

        PutKvRequest historicalRequest = (PutKvRequest) gateway.getRequest(1);
        assertThat(historicalRequest.getBucketsReqsCount()).isEqualTo(2);
        Set<String> originalPartitionNames = new HashSet<>();
        for (int i = 0; i < historicalRequest.getBucketsReqsCount(); i++) {
            assertThat(historicalRequest.getBucketsReqAt(i).getPartitionId())
                    .isEqualTo(historicalBucket.getPartitionId());
            originalPartitionNames.add(
                    historicalRequest.getBucketsReqAt(i).getOriginalPartitionName());
        }
        assertThat(originalPartitionNames)
                .containsExactlyInAnyOrder(
                        firstOriginalPath.getPartitionName(),
                        secondOriginalPath.getPartitionName());

        gateway.response(0, createPutKvResponse(activeBucket, 1L));
        if (diskRejected) {
            if (rpcFailure) {
                gateway.failRequest(0, new DiskWriteLockedException("disk full"));
            } else {
                gateway.response(
                        0,
                        makePutKvResponse(
                                Arrays.asList(
                                        PutKvResultForBucket.historicalFailure(
                                                historicalBucket,
                                                Errors.DISK_WRITE_LOCKED.toApiError(),
                                                firstOriginalPath.getPartitionName()),
                                        PutKvResultForBucket.historicalFailure(
                                                historicalBucket,
                                                Errors.DISK_WRITE_LOCKED.toApiError(),
                                                secondOriginalPath.getPartitionName()))));
            }
            assertThat(accumulator.diskWriteBackoffRemainingMs(historicalBucket)).isEqualTo(1000);
            assertThat(accumulator.diskWriteBackoffRemainingMs(activeBucket)).isZero();
            sender.wakeup();
            sender.runOnce();
            assertThat(gateway.pendingRequestSize()).isZero();
            manualClock.advanceTime(Duration.ofSeconds(1));
            sender.runOnce();
            assertThat(gateway.pendingRequestSize()).isOne();
            PutKvRequest retried = (PutKvRequest) gateway.getRequest(0);
            assertThat(retried.getBucketsReqsCount()).isEqualTo(2);
            Set<String> retriedOriginals = new HashSet<>();
            for (int i = 0; i < retried.getBucketsReqsCount(); i++) {
                retriedOriginals.add(retried.getBucketsReqAt(i).getOriginalPartitionName());
                assertThat(retried.getBucketsReqAt(i).getPartitionId())
                        .isEqualTo(historicalBucket.getPartitionId());
            }
            assertThat(retriedOriginals).isEqualTo(originalPartitionNames);
        }
        gateway.response(
                0,
                makePutKvResponse(
                        Arrays.asList(
                                PutKvResultForBucket.historicalSuccess(
                                        historicalBucket,
                                        1L,
                                        secondOriginalPath.getPartitionName()),
                                PutKvResultForBucket.historicalSuccess(
                                        historicalBucket,
                                        1L,
                                        firstOriginalPath.getPartitionName()))));
        assertThat(activeFuture.get()).isNull();
        assertThat(firstHistoricalFuture.get()).isNull();
        assertThat(secondHistoricalFuture.get()).isNull();
    }

    @ParameterizedTest
    @CsvSource({"false, true", "true, true", "false, false", "true, false"})
    void testSynchronousFailureOnlyAffectsOwnedPartitionRequest(
            boolean failHistorical, boolean retriable) throws Exception {
        sender.destroyResources();
        TableInfo tableInfo = createHistoricalTableInfo();
        PhysicalTablePath activePath = PhysicalTablePath.of(tableInfo.getTablePath(), "20990101");
        PhysicalTablePath originalPath = PhysicalTablePath.of(tableInfo.getTablePath(), "20000101");
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket activeBucket = new TableBucket(tableInfo.getTableId(), 21L, 0);
        TableBucket historicalBucket = new TableBucket(tableInfo.getTableId(), 22L, 0);
        RuntimeException sendFailure =
                retriable
                        ? new NetworkException("synchronous send failure")
                        : new AuthorizationException("synchronous send failure");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        TestTabletServerGateway gateway =
                new TestTabletServerGateway(false, Collections.emptySet()) {
                    @Override
                    public CompletableFuture<PutKvResponse> putKv(PutKvRequest request) {
                        if (request.getBucketsReqAt(0).hasOriginalPartitionName() == failHistorical
                                && failOnce.getAndSet(false)) {
                            throw sendFailure;
                        }
                        return super.putKv(request);
                    }
                };
        metadataUpdater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(tableInfo.getTablePath(), tableInfo))
                        .withTabletServerGateway(TestingMetadataUpdater.NODE1.id(), gateway)
                        .build();
        Map<PhysicalTablePath, TableBucket> tableBucketsByPath = new HashMap<>();
        tableBucketsByPath.put(activePath, activeBucket);
        tableBucketsByPath.put(historicalPath, historicalBucket);
        Cluster cluster = partitionedCluster(tableInfo, tableBucketsByPath);
        metadataUpdater.updateCluster(cluster);
        sender = setupWithIdempotenceState();

        CompletableFuture<Exception> activeFuture =
                appendKvRecord(tableInfo, activePath, 1, cluster);
        accumulator.routeWritesTo(
                tableInfo, originalPath, historicalPath, historicalBucket.getPartitionId());
        CompletableFuture<Exception> historicalFuture =
                appendKvRecord(tableInfo, originalPath, 2, cluster);
        PutKvResponse activeResponse = createPutKvResponse(activeBucket, 1L);
        PutKvResponse historicalResponse =
                makePutKvResponse(
                        Collections.singletonList(
                                PutKvResultForBucket.historicalSuccess(
                                        historicalBucket, 1L, originalPath.getPartitionName())));
        TableBucket failedBucket = failHistorical ? historicalBucket : activeBucket;
        TableBucket unaffectedBucket = failHistorical ? activeBucket : historicalBucket;
        CompletableFuture<Exception> failedFuture =
                failHistorical ? historicalFuture : activeFuture;
        CompletableFuture<Exception> unaffectedFuture =
                failHistorical ? activeFuture : historicalFuture;

        sender.runOnce();

        // Even when the first RPC fails, the other request is sent and retains its in-flight state.
        assertThat(gateway.pendingRequestSize()).isOne();
        assertThat(sender.numOfInFlightBatches(unaffectedBucket)).isOne();
        assertThat(sender.numOfInFlightBatches(failedBucket)).isZero();
        assertThat(unaffectedFuture).isNotDone();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(retriable ? 1L : 0L);
        if (retriable) {
            assertThat(failedFuture).isNotDone();
        } else {
            assertThat(failedFuture).isCompleted();
            assertThat(failedFuture.get()).isInstanceOf(AuthorizationException.class);
        }
        gateway.response(0, failHistorical ? activeResponse : historicalResponse);
        assertThat(unaffectedFuture.get()).isNull();

        if (retriable) {
            metadataUpdater.updateCluster(cluster);
            sender.runOnce();
            assertThat(gateway.pendingRequestSize()).isOne();
            PutKvRequest retryRequest = (PutKvRequest) gateway.getRequest(0);
            assertThat(retryRequest.getBucketsReqAt(0).hasOriginalPartitionName())
                    .isEqualTo(failHistorical);
            assertThat(sender.numOfInFlightBatches(unaffectedBucket)).isZero();
            assertThat(sender.numOfInFlightBatches(failedBucket)).isOne();
            gateway.response(0, failHistorical ? historicalResponse : activeResponse);
            assertThat(failedFuture.get()).isNull();
        }
        assertThat(accumulator.hasUnDrained()).isFalse();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testSimple() throws Exception {
        long offset = 0;
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(1);
        finishRequest(tb1, 0, createProduceLogResponse(tb1, offset, 1));

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(future.get()).isNull();
    }

    @Test
    void testSynchronousGatewayErrorStopsSenderAndReleasesDrainedKvBatch() throws Exception {
        sender.destroyResources();

        Map<TablePath, TableInfo> tableInfos = new HashMap<>();
        tableInfos.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        tableInfos.put(DATA1_TABLE_PATH_PK, DATA1_TABLE_INFO_PK);
        OutOfMemoryError error = new OutOfMemoryError("Direct buffer memory");
        TestTabletServerGateway failingGateway =
                new TestTabletServerGateway(false, Collections.emptySet()) {
                    @Override
                    public CompletableFuture<PutKvResponse> putKv(PutKvRequest request) {
                        throw error;
                    }
                };
        metadataUpdater =
                TestingMetadataUpdater.builder(tableInfos)
                        .withTabletServerGateway(TestingMetadataUpdater.NODE1.id(), failingGateway)
                        .build();
        writerMetricGroup = TestingWriterMetricGroup.newInstance();
        sender = setupWithIdempotenceState();

        TableBucket kvBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendKvToAccumulator(
                kvBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> future.complete(e));

        assertThatThrownBy(sender::run).isSameAs(error);

        assertThat(future).isCompleted();
        assertThat(future.get()).hasCause(error);
        assertThat(sender.isRunning()).isFalse();
        assertThat(sender.numOfInFlightBatches(kvBucket)).isZero();
        assertThat(accumulator.hasIncomplete()).isFalse();
        assertThatThrownBy(
                        () ->
                                appendKvToAccumulator(
                                        kvBucket,
                                        compactedRow(DATA1_ROW_TYPE, new Object[] {2, "b"}),
                                        (tb, leo, e) -> {}))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessage("Writer closed while send in progress");
    }

    @Test
    void testAsynchronousGatewayErrorIsCleanedUpBySenderThread() throws Exception {
        TableBucket kvBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> resultFuture = new CompletableFuture<>();
        AtomicReference<Thread> callbackThread = new AtomicReference<>();
        AtomicReference<Thread> senderThread = new AtomicReference<>();
        appendKvToAccumulator(
                kvBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> {
                    callbackThread.set(Thread.currentThread());
                    resultFuture.complete(e);
                });

        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<?> senderTask =
                executor.submit(
                        () -> {
                            senderThread.set(Thread.currentThread());
                            sender.run();
                        });
        try {
            retry(
                    Duration.ofSeconds(20),
                    () -> assertThat(pendingRequestSize(kvBucket)).isEqualTo(1));

            OutOfMemoryError error = new OutOfMemoryError("Direct buffer memory");
            failRequest(kvBucket, 0, error);
            senderTask.get(20, TimeUnit.SECONDS);

            assertThat(resultFuture.get()).hasCause(error);
            assertThat(callbackThread.get()).isSameAs(senderThread.get());
            assertThat(sender.isRunning()).isFalse();
            assertThat(sender.numOfInFlightBatches(kvBucket)).isZero();
            assertThat(accumulator.hasIncomplete()).isFalse();
        } finally {
            sender.forceClose();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void testRetries() throws Exception {
        // Allow multiple retries so a duplicated attempt increment exhausts the budget too early.
        int maxRetries = 2;
        Sender sender1 =
                setupWithIdempotenceState(
                        new IdempotenceManager(
                                false,
                                MAX_INFLIGHT_REQUEST_PER_BUCKET,
                                metadataUpdater.newRandomTabletServerClient(),
                                metadataUpdater),
                        maxRetries,
                        0);
        // do a successful retry.
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        sender1.runOnce();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(1);
        long offset = 0;
        finishRequest(tb1, 0, createProduceLogResponse(tb1, offset, 1));

        sender1.runOnce();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(future.get()).isNull();

        // do an unsuccessful retry.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(1);

        // Every allowed retry must leave the write pending until the next response.
        for (int retry = 0; retry < maxRetries; retry++) {
            finishRequest(tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
            assertThat(future2).isNotDone();
            sender1.runOnce();
            assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(1);
        }

        // Even if timeout error can retry send, but the retry number > maxRetries, which will
        // return error.
        finishRequest(tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        sender1.runOnce();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(future2.get())
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining(Errors.REQUEST_TIME_OUT.message());
    }

    @Test
    void testInitWriterIdRequest() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.hasWriterId(0L)).isTrue();
        assertThat(idempotenceManager.writerId()).isEqualTo(0L);
    }

    /**
     * Verifies the two-phase close prevents the shutdown race condition. Previously,
     * initiateClose() destroyed the Arrow BufferAllocator while the sender's drain loop was still
     * running, causing "Accounted size went negative". With the fix, initiateClose() only rejects
     * new appends; resource destruction is deferred to destroyResources().
     */
    @Test
    void testCloseSenderBeforeAccumulatorDrain() throws Exception {
        // Append a record so there is an undrained batch.
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> {});

        // Sender begins to prepare write data.
        Cluster clusterSnapshot = metadataUpdater.getCluster();
        RecordAccumulator.ReadyCheckResult readyCheckResult = accumulator.ready(clusterSnapshot);
        assertThat(readyCheckResult.readyNodes).isNotEmpty();

        // Close the accumulator before it drains — this is the race window.
        sender.initiateClose();

        // Drain after the sender is closed. Before the fix this threw "Accounted size went
        // negative" because the Arrow
        // allocator was closed while the drain was still running.
        Map<Integer, List<ReadyWriteBatch>> drained =
                accumulator.drain(clusterSnapshot, readyCheckResult.readyNodes, MAX_REQUEST_SIZE);
        assertThat(drained).isNotEmpty();
        sender.runOnce();
        assertThat(accumulator.hasUnDrained()).isFalse();

        // even double destroy is still safe.
        sender.destroyResources();
        sender.destroyResources();
    }

    @Test
    void testGracefulCloseWaitsForInFlightBatchRetry() throws Exception {
        sender.destroyResources();
        AtomicBoolean shuttingDown = new AtomicBoolean(false);
        AtomicInteger responses = new AtomicInteger();
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO)) {
                    @Override
                    public Cluster getCluster() {
                        if (shuttingDown.get() && pendingRequestSize(tb1) > 0) {
                            finishRequest(
                                    tb1,
                                    0,
                                    responses.getAndIncrement() == 0
                                            ? createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT)
                                            : createProduceLogResponse(tb1, 0, 1));
                        }
                        return super.getCluster();
                    }
                };
        sender = setupWithIdempotenceState();

        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(1);
        assertThat(accumulator.hasUnDrained()).isFalse();

        sender.initiateClose();
        shuttingDown.set(true);
        sender.run();

        assertThat(responses.get()).isEqualTo(2);
        assertThat(future).isCompletedWithValue(null);
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testGracefulCloseExitsWhenLastBatchCompletes() throws Exception {
        sender.destroyResources();
        // A batch timeout far beyond the test's waits makes the sender exit only when woken up.
        sender =
                setupWithIdempotenceState(
                        createIdempotenceManager(false),
                        Integer.MAX_VALUE,
                        (int) Duration.ofHours(1).toMillis());
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));

        // Closing the accumulator makes the batch ready, so the shutdown loop sends it.
        sender.initiateClose();
        CompletableFuture<Void> finished = new CompletableFuture<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                sender.run();
                                finished.complete(null);
                            } catch (Throwable t) {
                                finished.completeExceptionally(t);
                            }
                        },
                        "graceful-close-wakeup-test");
        thread.start();
        try {
            retry(Duration.ofSeconds(10), () -> assertThat(pendingRequestSize(tb1)).isOne());
            // With nothing left to send, the sender waits for the next ready check.
            retry(
                    Duration.ofSeconds(10),
                    () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));

            finishRequest(tb1, 0, createProduceLogResponse(tb1, 0, 1));
            assertThat(future.get(10, TimeUnit.SECONDS)).isNull();
            finished.get(10, TimeUnit.SECONDS);
            assertThat(accumulator.hasIncomplete()).isFalse();
        } finally {
            sender.forceClose();
            thread.join(10000);
        }
    }

    @Test
    void testForceCloseAbortsInFlightAndUndrainedBatches() throws Exception {
        CompletableFuture<Exception> inFlight = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> inFlight.complete(e));
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(1);
        CompletableFuture<Exception> undrained = new CompletableFuture<>();
        appendToAccumulator(tb1, row(2, "b"), (tb, leo, e) -> undrained.complete(e));
        assertThat(accumulator.hasUnDrained()).isTrue();

        sender.forceClose();
        sender.run();

        for (CompletableFuture<Exception> future : Arrays.asList(inFlight, undrained)) {
            assertThat(future).isDone();
            assertThat(future.get())
                    .isInstanceOf(FlussRuntimeException.class)
                    .hasMessageContaining("force closed");
        }
        assertThat(sender.numOfInFlightBatches(tb1)).isZero();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testCanRetryWithoutIdempotence() throws Exception {
        // do a successful retry.
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(1);
        assertThat(future.isDone()).isFalse();

        ApiMessage firstRequest = getRequest(tb1, 0);
        assertThat(firstRequest).isInstanceOf(ProduceLogRequest.class);
        assertThat(hasIdempotentRecords(tb1, (ProduceLogRequest) firstRequest)).isFalse();
        // first complete with retriable error.
        finishRequest(tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        sender.runOnce();
        assertThat(future.isDone()).isFalse();

        // second retry complete.
        finishRequest(tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender.runOnce();
        assertThat(future.isDone()).isTrue();
        assertThat(future.get()).isNull();
    }

    @Test
    void testIdempotenceWithMultipleInflightBatch() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send first ProduceLogRequest.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(2);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isFalse();

        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce(); // receive response 0.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();
        assertThat(future2.isDone()).isFalse();

        finishIdempotentProduceLogRequest(1, tb1, 0, createProduceLogResponse(tb1, 1L, 2L));
        sender1.runOnce(); // receive response 1.
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
        assertThat(future2.isDone()).isTrue();
        assertThat(future2.get()).isNull();
    }

    @Test
    void testIdempotenceWithMaxInflightBatch() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        for (int i = 0; i < MAX_INFLIGHT_REQUEST_PER_BUCKET - 1; i++) {
            CompletableFuture<Exception> future = new CompletableFuture<>();
            appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
            sender1.runOnce();
            assertThat(idempotenceManager.inflightBatchSize(tb1)).isEqualTo(i + 1);
            assertThat(idempotenceManager.canSendMoreRequests(tb1)).isTrue();
        }

        // add one batch to make the inflight request size equal to max.
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.inflightBatchSize(tb1))
                .isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
        assertThat(idempotenceManager.canSendMoreRequests(tb1)).isFalse();

        // add one more batch, it will not be drained from accumulator.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.inflightBatchSize(tb1))
                .isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
        assertThat(accumulator.ready(metadataUpdater.getCluster()).readyNodes.size()).isEqualTo(1);

        // finish the first batch, the latest batch will be drained from the accumulator.
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce(); // receive response 0.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));
        assertThat(idempotenceManager.inflightBatchSize(tb1))
                .isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
        assertThat(accumulator.ready(metadataUpdater.getCluster()).readyNodes.size()).isEqualTo(0);
    }

    @Test
    void testWaitsWhenReadyBucketsCannotBeDrained() throws Exception {
        sender.destroyResources();
        // A batch timeout far beyond the test's waits: a ready check that drains nothing ends only
        // when the sender is woken up.
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        sender =
                setupWithIdempotenceState(
                        idempotenceManager,
                        Integer.MAX_VALUE,
                        (int) Duration.ofHours(1).toMillis());
        // A flush in progress makes every queued batch ready whatever its age.
        accumulator.beginFlush();

        // 1. fill the in-flight limit of the bucket.
        for (int i = 0; i < MAX_INFLIGHT_REQUEST_PER_BUCKET; i++) {
            appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> {});
            sender.runOnce();
        }
        assertThat(pendingRequestSize(tb1)).isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
        assertThat(idempotenceManager.canSendMoreRequests(tb1)).isFalse();

        // 2. the next batch is ready but its bucket cannot take another in-flight request.
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> {});
        CompletableFuture<Void> finished = new CompletableFuture<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                sender.runOnce();
                                finished.complete(null);
                            } catch (Throwable t) {
                                finished.completeExceptionally(t);
                            }
                        },
                        "undrainable-ready-check-test");
        thread.start();
        try {
            // The sender waits instead of returning to check the same state again.
            retry(
                    Duration.ofSeconds(10),
                    () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));
            assertThat(finished).isNotDone();
            assertThat(pendingRequestSize(tb1)).isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);

            // 3. a completed batch frees an in-flight slot and wakes the sender.
            finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0, 1));
            finished.get(10, TimeUnit.SECONDS);

            // 4. the queued batch is now drained and sent.
            sender.runOnce();
            assertThat(pendingRequestSize(tb1)).isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
            assertThat(idempotenceManager.inflightBatchSize(tb1))
                    .isEqualTo(MAX_INFLIGHT_REQUEST_PER_BUCKET);
        } finally {
            sender.forceClose();
            thread.join(10000);
        }
    }

    @Test
    void testIdempotenceWithInflightBatchesExceedMaxInflightBatch() throws Exception {
        // When more than 5 batches (MAX_INFLIGHT_REQUEST_PER_BUCKET) of data are incorrectly
        // returned with retriable error, we can still continue to send requests, but only for the
        // one with the smallest batchSequence (first batchSequence) among the failed requests.
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender = setupWithIdempotenceState(idempotenceManager);
        sender.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // 1. send five batches first to full MAX_INFLIGHT_REQUEST_PER_BUCKET.
        for (int i = 0; i < MAX_INFLIGHT_REQUEST_PER_BUCKET; i++) {
            CompletableFuture<Exception> future = new CompletableFuture<>();
            appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
            assertThat(idempotenceManager.canSendMoreRequests(tb1)).isTrue();
            sender.runOnce(); // runOnce to send request.
        }
        assertThat(idempotenceManager.inflightBatchSize(tb1)).isEqualTo(5);
        assertThat(idempotenceManager.canSendMoreRequests(tb1)).isFalse();

        // 2. try to append more data into accumulator, it will not be drained from accumulator.
        for (int i = 0; i < 1000; i++) {
            CompletableFuture<Exception> future = new CompletableFuture<>();
            appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
        }
        // No batches can be drained from accumulator as the inflight request size is max in
        // IdempotenceManager.
        Set<Integer> readyNodes = accumulator.ready(metadataUpdater.getCluster()).readyNodes;
        assertThat(readyNodes.isEmpty()).isFalse();
        Map<Integer, List<ReadyWriteBatch>> drained =
                accumulator.drain(metadataUpdater.getCluster(), readyNodes, Integer.MAX_VALUE);
        assertThat(drained.isEmpty()).isTrue();

        // try to send, no request will send.
        assertThat(pendingRequestSize(tb1)).isEqualTo(5);
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isEqualTo(5);

        // 3. try to finish already send requests with retriable error.
        for (int i = 0; i < MAX_INFLIGHT_REQUEST_PER_BUCKET; i++) {
            finishIdempotentProduceLogRequest(
                    i, tb1, 0, createProduceLogResponse(tb1, Errors.STORAGE_EXCEPTION));
        }
        assertThat(pendingRequestSize(tb1)).isEqualTo(0);

        // 4. try to re-send many iterators.
        for (int i = 0; i < 20; i++) {
            // add more data into accumulator to make sure accumulator.ready() not return
            // empty.
            for (int j = 0; j < 50; j++) {
                CompletableFuture<Exception> future = new CompletableFuture<>();
                appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));
            }

            // already have five batches in idempotenceManager inflight batches.
            assertThat(idempotenceManager.canSendMoreRequests(tb1)).isFalse();
            readyNodes = accumulator.ready(metadataUpdater.getCluster()).readyNodes;
            assertThat(readyNodes.isEmpty()).isFalse();
            drained =
                    accumulator.drain(metadataUpdater.getCluster(), readyNodes, Integer.MAX_VALUE);
            if (i == 0) {
                // for first batch (retried first batch), we can send.
                assertThat(drained.isEmpty()).isFalse();
                List<ReadyWriteBatch> writeBatches = new ArrayList<>(drained.values()).get(0);
                assertThat(writeBatches.size()).isEqualTo(1);
                assertThat(writeBatches.get(0).writeBatch().batchSequence()).isEqualTo(0);
            } else {
                // for other batches, we will wait the result of the first batch and cannot be send.
                assertThat(drained.isEmpty()).isTrue();
            }
        }
    }

    @Test
    void testIdempotenceWithMultipleInflightBatchesRetriedInOrder() throws Exception {
        // Send multiple in flight requests, retry them all one at a time, in the correct order.
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send first ProduceLogRequest.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();

        // Send third ProduceLogRequest.
        CompletableFuture<Exception> future3 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future3.complete(e));
        sender1.runOnce();

        // finish batch one with retriable error.
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        sender1.runOnce(); // receive response 0

        // Queue the forth request, it shouldn't sent until the first 3 complete.
        CompletableFuture<Exception> future4 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future4.complete(e));
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        sender1.runOnce(); // re send request 1, receive response 2

        finishIdempotentProduceLogRequest(
                2, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        sender1.runOnce(); // receive response 3

        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();
        sender1.runOnce(); // Do nothing, we are reduced to one in flight request during retries.

        // the batch for request 4 shouldn't have been drained, and hence the batch sequence should
        // not have been incremented.
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(3);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        sender1.runOnce(); // receive response 1
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();

        sender1.runOnce(); // send request 2
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(1);

        finishIdempotentProduceLogRequest(1, tb1, 0, createProduceLogResponse(tb1, 1L, 2L));
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        sender1.runOnce(); // receive response 2
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
        assertThat(future2.isDone()).isTrue();
        assertThat(future2.get()).isNull();

        sender1.runOnce(); // send request 3
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(2);

        finishIdempotentProduceLogRequest(2, tb1, 0, createProduceLogResponse(tb1, 2L, 3L));
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(1);
        sender1.runOnce(); // receive response 3
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(2));
        assertThat(future3.isDone()).isTrue();
        assertThat(future3.get()).isNull();

        finishIdempotentProduceLogRequest(3, tb1, 0, createProduceLogResponse(tb1, 3L, 4L));
        sender1.runOnce(); // receive response 4
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(3));
        assertThat(future4.isDone()).isTrue();
        assertThat(future4.get()).isNull();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
    }

    @Test
    void testRetryAfterResettingInFlightBatchSequence() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send the first ProduceLogRequest.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        // Send the second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();

        // response 0 with retrievable error which will reEnqueue the batch.
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        // response 1 with UnknownWriterIdException which will reset writer
        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.UNKNOWN_WRITER_ID_EXCEPTION));
        retry(
                Duration.ofMinutes(1),
                () -> { // after response 1 is received, the writer will be reset
                    assertThat(idempotenceManager.hasInflightBatches(tb1)).isFalse();
                    assertThat(
                                    accumulator.getReadyDeque(
                                            PhysicalTablePath.of(DATA1_TABLE_PATH),
                                            tb1.getBucket()))
                            .hasSize(1);
                    assertThat(
                                    accumulator
                                            .getReadyDeque(
                                                    PhysicalTablePath.of(DATA1_TABLE_PATH),
                                                    tb1.getBucket())
                                            .peek()
                                            .batchSequence())
                            .isEqualTo(0);
                });
        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isTrue();

        // resend the first ProduceLogRequest.
        sender1.runOnce();
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce();
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(future1.isDone()).isTrue();
    }

    @Test
    void testCorrectHandlingOfOutOfOrderResponses() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send first ProduceLogRequest.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(2);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();
        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isFalse();

        // first finish second ProduceLogRequest with the out-of-order exception.
        finishIdempotentProduceLogRequest(
                1, tb1, 1, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));

        sender1.runOnce(); // receive response 1.
        Deque<WriteBatch> queuedBatches =
                accumulator.getReadyDeque(PhysicalTablePath.of(DATA1_TABLE_PATH), tb1.getBucket());

        // Make sure that we are queueing the second batch first.
        assertThat(queuedBatches.size()).isEqualTo(1);
        assertThat(queuedBatches.peek().batchSequence()).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // receive response 0
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        // Make sure we requeued both batches in the correct order.
        assertThat(queuedBatches.size()).isEqualTo(2);
        assertThat(queuedBatches.peek().batchSequence()).isEqualTo(0);
        assertThat(queuedBatches.peekLast().batchSequence()).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();
        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isFalse();
        sender1.runOnce(); // send request 0
        sender1.runOnce(); // don't do anything, only one inflight allowed once we are retrying.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Make sure that the requests are sent in order, even though the previous responses were
        // not in order.
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce(); // receive response 0.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();

        // send request 1.
        finishIdempotentProduceLogRequest(1, tb1, 0, createProduceLogResponse(tb1, 1L, 2L));
        sender1.runOnce(); // receive response 1.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
        assertThat(future2.isDone()).isTrue();
        assertThat(future2.get()).isNull();
    }

    @Test
    void testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send first ProduceLogRequest.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(2);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();
        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isFalse();

        // first finish second ProduceLogRequest with success.
        finishIdempotentProduceLogRequest(1, tb1, 1, createProduceLogResponse(tb1, 1L, 2L));
        sender1.runOnce(); // receive response 1
        assertThat(future2.isDone()).isTrue();
        assertThat(future2.get()).isNull();
        assertThat(future1.isDone()).isFalse();
        Deque<WriteBatch> queuedBatches =
                accumulator.getReadyDeque(PhysicalTablePath.of(DATA1_TABLE_PATH), tb1.getBucket());

        assertThat(queuedBatches.size()).isEqualTo(0);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));

        // then finish second ProduceLogRequest with error.
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        // Make sure we requeued both batches in the correct order.
        assertThat(queuedBatches.size()).isEqualTo(1);
        assertThat(queuedBatches.peek().batchSequence()).isEqualTo(0);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
        sender1.runOnce(); // resend request 1.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));

        // Make sure we handle the out of order successful responses correctly.
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce(); // receive response 0.
        assertThat(queuedBatches.size()).isEqualTo(0);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();
    }

    /**
     * Tests that when a batch's response is lost (e.g., due to request timeout) but the batch was
     * successfully written on the server, and subsequent batches with higher sequence numbers are
     * acknowledged, the client should treat the retried batch as already committed instead of
     * entering an infinite retry loop with {@link
     * org.apache.fluss.exception.OutOfOrderSequenceException}.
     *
     * <p>Detailed scenario:
     *
     * <ol>
     *   <li>Send batch1(seq=0) ~ batch5(seq=4). All 5 batches are successfully written on the
     *       server (server {@code lastBatchSeq=4}).
     *   <li>batch2~5 (seq=1~4) responses return normally. Client {@code lastAckedBatchSequence=4}.
     *   <li>Send batch6(seq=5) and ack successfully. Server {@code lastBatchSeq=5}.
     *   <li>batch1(seq=0) response is lost due to {@code REQUEST_TIME_OUT}. batch1 is re-enqueued
     *       for retry.
     *   <li>Client retries batch1(seq=0). Since server {@code lastBatchSeq=5} and {@code 0 != 5+1},
     *       server returns {@code OUT_OF_ORDER_SEQUENCE_EXCEPTION}.
     *   <li>Client detects {@code batch1.seq(0) <= lastAckedBatchSequence(5)}: batch1 is already
     *       committed. Client completes batch1 successfully without further retries.
     * </ol>
     */
    @Test
    void testCorrectHandlingOfOutOfOrderResponsesWhenResponseLostButSubsequentBatchesSucceeded()
            throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // Send batch1 (seq=0): its response will be lost later.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(future1.isDone()).isFalse();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send batch2~5 (seq=1~4) and collect their futures.
        int numFollowingBatches = 4;
        List<CompletableFuture<Exception>> followingFutures = new ArrayList<>();
        for (int i = 0; i < numFollowingBatches; i++) {
            CompletableFuture<Exception> future = new CompletableFuture<>();
            followingFutures.add(future);
            appendToAccumulator(tb1, row(i + 2, "b"), (tb, leo, e) -> future.complete(e));
            sender1.runOnce();
            assertThat(future.isDone()).isFalse();
        }
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(5);

        // batch2~5 (seq=1~4) responses return normally.
        for (int seq = 1; seq <= numFollowingBatches; seq++) {
            finishIdempotentProduceLogRequest(
                    seq, tb1, 1, createProduceLogResponse(tb1, seq, seq + 1L));
            assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(seq));
            assertThat(followingFutures.get(seq - 1).isDone()).isTrue();
            assertThat(followingFutures.get(seq - 1).get()).isNull();
        }

        // Send batch6 (seq=5) and ack successfully.
        // Now server lastBatchSeq=5. batch1 (seq=0) is still waiting response.
        CompletableFuture<Exception> future6 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(6, "f"), (tb, leo, e) -> future6.complete(e));
        sender1.runOnce(); // drain and send batch6 (seq=5)
        finishIdempotentProduceLogRequest(5, tb1, 1, createProduceLogResponse(tb1, 5L, 6L));
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(5));
        assertThat(future6.isDone()).isTrue();
        assertThat(future6.get()).isNull();

        // All 6 batches are written successfully on the server (server lastBatchSeq=5).
        // batch1 (seq=0) response is lost, simulated by REQUEST_TIME_OUT.
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.REQUEST_TIME_OUT));
        assertThat(future1.isDone()).isFalse();

        // Now retry batch1 (seq=0). Server lastBatchSeq=5, so 0 != 5+1,
        // server returns OUT_OF_ORDER_SEQUENCE_EXCEPTION.
        sender1.runOnce(); // send retried batch1
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));

        // The client should detect that batch1.seq(0) <= lastAckedBatchSequence(5),
        // meaning batch1 was already committed on the server (its response was just lost).
        // It should complete batch1 successfully instead of entering an infinite retry loop.
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();
        // lastAckedBatchSequence should remain at 5 (not changed by completing already-committed
        // batch1)
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(5));
        // No more inflight batches
        assertThat(sender1.numOfInFlightBatches(tb1)).isEqualTo(0);
    }

    /**
     * A late (reordered) out-of-order response must be retried, not treated as fatal, when the
     * acked sequence has advanced while the batch was in flight.
     *
     * <p>Scenario: seq0 and seq1 are both in flight (each sent when {@code lastAcked=-1}). Response
     * reordering delivers seq0's success first, advancing {@code lastAcked} to 0. seq1's
     * out-of-order response then arrives late; it reflects a superseded server state. Since seq1
     * was sent when {@code lastAcked=-1}, which is now behind the current {@code lastAcked=0}, the
     * writer must retry seq1 instead of resetting.
     */
    @Test
    void testStaleOutOfOrderResponseIsRetriedInsteadOfResettingWriter() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        long writerId = idempotenceManager.writerId();

        // Send seq0 and seq1; both are sent while lastAcked is not present (-1).
        CompletableFuture<Exception> future0 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future0.complete(e));
        sender1.runOnce();
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(2, "b"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(2);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Reordered responses: seq0 succeeds first, advancing lastAcked to 0.
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce();
        assertThat(future0.get()).isNull();
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));

        // seq1's out-of-order response arrives late. It is stale (seq1 was sent at lastAcked=-1,
        // now behind lastAcked=0), so the writer must retry it, not reset.
        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.writerId()).isEqualTo(writerId);
        assertThat(future1.isDone()).isFalse();

        // The retried seq1 succeeds once the server observes the advanced state.
        sender1.runOnce();
        finishIdempotentProduceLogRequest(1, tb1, 0, createProduceLogResponse(tb1, 1L, 2L));
        sender1.runOnce();
        assertThat(future1.get()).isNull();
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
    }

    /**
     * A genuine out-of-order response (no progress since the batch was sent) must still reset the
     * writer.
     *
     * <p>Scenario: seq0 is acknowledged so {@code lastAcked=0}. seq1 is then sent while {@code
     * lastAcked=0} (no in-flight predecessor). seq1 gets an out-of-order response with no
     * advancement since it was sent, indicating an unrecoverable regression, so the writer resets.
     */
    @Test
    void testGenuineOutOfOrderResponseResetsWriter() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();

        // Establish lastAcked = 0.
        CompletableFuture<Exception> future0 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future0.complete(e));
        sender1.runOnce();
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce();
        assertThat(future0.get()).isNull();
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));

        // Send seq1 while lastAcked is already 0 (no in-flight predecessor).
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(2, "b"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();

        // seq1 gets an out-of-order response with no progress since it was sent: genuine
        // regression -> the writer is reset. Do not run the sender again before asserting, since
        // the next iteration would re-initialize a fresh writer id.
        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        assertThat(future1.get()).isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(idempotenceManager.isWriterIdValid()).isFalse();
    }

    /**
     * The send-time acked-sequence snapshot must be refreshed on every send attempt: after a stale
     * out-of-order response is retried, a subsequent out-of-order response with no new
     * acknowledgement in between must reset the writer (it is no longer stale). This guards against
     * regressing the snapshot to a capture-once semantic.
     *
     * <p>Scenario: seq0 and seq1 are in flight (each sent at {@code lastAcked=-1}). seq0 succeeds
     * ({@code lastAcked=0}). seq1's first (stale) out-of-order response is retried and the resend
     * refreshes seq1's snapshot to 0. A second out-of-order response for seq1, with no new ack,
     * then finds {@code 0 > 0} false and resets the writer.
     */
    @Test
    void testSendTimeSnapshotIsRefreshedOnRetrySoRepeatedOutOfOrderResets() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        long writerId = idempotenceManager.writerId();

        // Send seq0 and seq1; both are sent while lastAcked is not present (-1).
        CompletableFuture<Exception> future0 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future0.complete(e));
        sender1.runOnce();
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(2, "b"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();

        // seq0 succeeds first, advancing lastAcked to 0.
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce();
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));

        // First (stale) seq1 out-of-order: sent at lastAcked=-1 < current 0 -> retried, writer
        // kept. The following runOnce resends seq1, refreshing its send-time snapshot to 0.
        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.writerId()).isEqualTo(writerId);
        assertThat(future1.isDone()).isFalse();

        // Second seq1 out-of-order with no new ack: the refreshed snapshot is now 0, so the
        // response is no longer stale (0 > 0 is false) and the writer is reset.
        finishIdempotentProduceLogRequest(
                1, tb1, 0, createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        assertThat(future1.get()).isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(idempotenceManager.isWriterIdValid()).isFalse();
    }

    @Test
    void testCorrectHandlingOfDuplicateSequenceError() throws Exception {
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        // first finish second ProduceLogRequest with success.
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();

        // Send second ProduceLogRequest.
        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(2);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isNotPresent();
        assertThat(future1.isDone()).isFalse();
        assertThat(future2.isDone()).isFalse();

        // first finish second ProduceLogRequest with success.
        finishIdempotentProduceLogRequest(1, tb1, 1, createProduceLogResponse(tb1, 1000L, 1001L));
        sender.runOnce(); // receive response 1
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));

        // then finish second ProduceLogRequest with  duplicate batch sequence error.
        finishIdempotentProduceLogRequest(
                0, tb1, 0, createProduceLogResponse(tb1, Errors.DUPLICATE_SEQUENCE_EXCEPTION));
        sender.runOnce(); // receive response 0.

        // Make sure that the last ack'd sequence doesn't change.
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(1));
    }

    @Test
    void testSequenceNumberIncrement() throws Exception {
        int maxRetries = 10;
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        Sender sender1 = setupWithIdempotenceState(idempotenceManager, maxRetries, 0);
        sender1.runOnce();
        assertThat(idempotenceManager.isWriterIdValid()).isTrue();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(0);

        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        sender1.runOnce();
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        sender1.runOnce();
        assertThat(idempotenceManager.nextSequence(tb1)).isEqualTo(1);
        assertThat(idempotenceManager.lastAckedBatchSequence(tb1)).isEqualTo(Optional.of(0));
        assertThat(future1.isDone()).isTrue();
        assertThat(future1.get()).isNull();
    }

    @Test
    void testSendWhenDestinationIsNullInMetadata() throws Exception {
        long offset = 0;
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future.complete(e));

        int leaderNode = metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb1);
        // now, remove leader node ,so that send destination
        // server node is null
        Cluster oldCluster = metadataUpdater.getCluster();
        Map<Integer, ServerNode> aliveTabletServersById =
                new HashMap<>(oldCluster.getAliveTabletServers());
        aliveTabletServersById.remove(leaderNode);
        Cluster newCluster =
                new Cluster(
                        aliveTabletServersById,
                        oldCluster.getCoordinatorServer(),
                        oldCluster.getBucketLocationsByPath(),
                        oldCluster.getTableIdByPath(),
                        oldCluster.getPartitionIdByPath(),
                        Collections.emptyMap(),
                        Collections.emptyMap());

        metadataUpdater.updateCluster(newCluster);

        sender.runOnce();
        // should be no inflight batches
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(0);

        // the bucket location should be empty for the bucket since we'll invalid it
        // when send to a null destination
        assertThat(metadataUpdater.getCluster().getBucketLocation(tb1)).isEmpty();

        // update with old cluster to mock a metadata update
        metadataUpdater.updateCluster(oldCluster);

        // send again, should send successfully
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(1);

        finishRequest(tb1, 0, createProduceLogResponse(tb1, offset, 1));

        // send again, should send nothing since no batch in queue
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isEqualTo(0);
        assertThat(future.get()).isNull();
    }

    @Test
    void testProduceLogRpcFailureOnlyFailsOwnedTableBatches() throws Exception {
        TablePath secondTablePath = TablePath.of("test_db_2", "test_log_table_2");
        TableInfo secondTableInfo =
                TableInfo.of(
                        secondTablePath,
                        DATA2_TABLE_ID,
                        1,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis());
        resetTableInfosWith(secondTableInfo);

        TableBucket secondTableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        CompletableFuture<Exception> firstFuture = new CompletableFuture<>();
        CompletableFuture<Exception> secondFuture = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> firstFuture.complete(e));
        appendToAccumulator(
                secondTableInfo,
                secondTableBucket,
                row(2, "b"),
                (tb, leo, e) -> secondFuture.complete(e));

        sender.runOnce();
        assertThat(pendingWriteRequestTableIds(tb1))
                .containsExactlyInAnyOrder(DATA1_TABLE_ID, DATA2_TABLE_ID);

        failRequest(
                tb1,
                findRequestIndex(tb1, DATA1_TABLE_ID),
                new AuthorizationException("first table is not authorized"));

        assertThat(firstFuture.get()).isInstanceOf(AuthorizationException.class);
        assertThat(secondFuture.isDone()).isFalse();
        assertThat(sender.numOfInFlightBatches(secondTableBucket)).isEqualTo(1);
        assertThat(pendingWriteRequestTableIds(tb1)).containsExactly(DATA2_TABLE_ID);

        finishRequest(
                tb1,
                findRequestIndex(tb1, DATA2_TABLE_ID),
                createProduceLogResponse(secondTableBucket, 0L, 1L));
        assertThat(secondFuture.get()).isNull();
        assertThat(sender.numOfInFlightBatches(secondTableBucket)).isEqualTo(0);
    }

    @Test
    void testRetryPutKeyWithSchemaNotExistException() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);

        BinaryRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        int[] pkIndex = DATA1_SCHEMA_PK.getPrimaryKeyIndexes();
        byte[] key = new CompactedKeyEncoder(DATA1_ROW_TYPE, pkIndex).encodeKey(row);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        bucketAssigner.setBucketId(0);
        accumulator.append(
                WriteRecord.forUpsert(
                        DATA1_TABLE_INFO_PK,
                        PhysicalTablePath.of(DATA1_TABLE_PATH_PK),
                        row,
                        key,
                        key,
                        WriteFormat.COMPACTED_KV,
                        null),
                (tb, leo, e) -> future.complete(e),
                metadataUpdater.getCluster());
        sender.runOnce();
        finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, SCHEMA_NOT_EXIST));
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(0);

        // retry to put kv request again
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(1);
        finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, 1));
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(0);
        assertThat(future.get()).isNull();
    }

    @Test
    void testPutKvPressureResponseAppliesBucketThrottle() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendKvToAccumulator(
                tableBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> future.complete(e));

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(1);

        PutKvResponse response = createPutKvResponse(tableBucket, 1, 0.5f);
        assertThat(response.getBucketsRespsList().get(0).hasPressure()).isTrue();
        finishRequest(tableBucket, 0, response);

        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(0);
        assertThat(future.get()).isNull();
        assertThat(accumulator.isThrottled(tableBucket)).isTrue();
    }

    @Test
    void testLowerKvPressureWakesSenderWaitingOnPreviousDeadline() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> first = appendDiskTestRecord(true, tableBucket, 1);
        sender.runOnce();
        CompletableFuture<Exception> second = appendDiskTestRecord(true, tableBucket, 2);
        sender.runOnce();
        CompletableFuture<Exception> queued = appendDiskTestRecord(true, tableBucket, 3);

        // The first response installs a 2430 ms gate (3000 * 0.9^2) while another request remains
        // in flight and the third batch waits in the accumulator.
        finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, 1L, 0.9f));
        assertThat(first.get()).isNull();

        CompletableFuture<Void> finished = new CompletableFuture<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                sender.runOnce();
                                finished.complete(null);
                            } catch (Throwable t) {
                                finished.completeExceptionally(t);
                            }
                        },
                        "kv-pressure-wakeup-test");
        thread.start();
        try {
            retry(
                    Duration.ofSeconds(10),
                    () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));

            // Latest-wins pressure shortens the KV gate to about 30 ms. The response must wake the
            // sender from its old 2430 ms wait after completing the corresponding in-flight batch.
            finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, 2L, 0.1f));
            assertThat(second.get()).isNull();
            finished.get(1, TimeUnit.SECONDS);
            assertThat(queued).isNotDone();

            // One iteration consumes any remaining 30 ms gate; the next sends the queued batch.
            sender.runOnce();
            sender.runOnce();
            assertThat(pendingRequestSize(tableBucket)).isOne();
            finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, 3L));
            assertThat(queued.get()).isNull();
        } finally {
            sender.wakeup();
            thread.join(10000);
            accumulator.abortAllBatches(new RuntimeException("test cleanup"));
        }
    }

    @Test
    void testPutKvStorageBackpressureResponseAppliesRetryBackoff() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendKvToAccumulator(
                tableBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> future.complete(e));

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(1);
        finishRequest(
                tableBucket,
                0,
                createPutKvResponse(tableBucket, Errors.STORAGE_BACKPRESSURE_EXCEPTION));

        assertThat(accumulator.isThrottled(tableBucket)).isTrue();
        assertThat(future.isDone()).isFalse();

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(0);
        assertThat(pendingRequestSize(tableBucket)).isEqualTo(0);
    }

    @Test
    void testHistoricalPartitionThrottleAppliesRetryBackoff() throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock(System.currentTimeMillis());
        clock = manualClock;
        TableInfo tableInfo = createHistoricalTableInfo();
        PhysicalTablePath originalPath = PhysicalTablePath.of(tableInfo.getTablePath(), "20000101");
        PhysicalTablePath historicalPath =
                PhysicalTablePath.of(tableInfo.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket historicalBucket = new TableBucket(tableInfo.getTableId(), 22L, 0);
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(tableInfo.getTablePath(), tableInfo));
        Cluster cluster =
                partitionedCluster(
                        tableInfo, Collections.singletonMap(historicalPath, historicalBucket));
        metadataUpdater.updateCluster(cluster);
        IdempotenceManager idempotenceManager = createIdempotenceManager(true);
        idempotenceManager.setWriterId(0L);
        sender = setupWithIdempotenceState(idempotenceManager, Integer.MAX_VALUE, 0);
        accumulator.routeWritesTo(
                tableInfo, originalPath, historicalPath, historicalBucket.getPartitionId());

        CompletableFuture<Exception> future = appendKvRecord(tableInfo, originalPath, 1, cluster);
        sender.runOnce();

        TestTabletServerGateway gateway = node1Gateway();
        gateway.response(
                0,
                makePutKvResponse(
                        Collections.singletonList(
                                PutKvResultForBucket.historicalFailure(
                                        historicalBucket,
                                        Errors.HISTORICAL_PARTITION_THROTTLED.toApiError(),
                                        originalPath.getPartitionName()))));

        assertThat(accumulator.isThrottled(historicalBucket)).isTrue();
        assertThat(future).isNotDone();

        manualClock.advanceTime(2999, TimeUnit.MILLISECONDS);
        sender.runOnce();
        assertThat(gateway.pendingRequestSize()).isZero();

        manualClock.advanceTime(1, TimeUnit.MILLISECONDS);
        sender.runOnce();
        assertThat(gateway.pendingRequestSize()).isOne();
        PutKvRequest retryRequest = (PutKvRequest) gateway.getRequest(0);
        List<PutKvDataForBucket> retryData = toPutKvDataForBuckets(retryRequest);
        assertThat(retryData).hasSize(1);
        assertThat(retryData.get(0).originalPartitionName())
                .isEqualTo(originalPath.getPartitionName());
        assertThat(retryData.get(0).records().batchSequence()).isZero();
        gateway.response(
                0,
                makePutKvResponse(
                        Collections.singletonList(
                                PutKvResultForBucket.historicalSuccess(
                                        historicalBucket, 1L, originalPath.getPartitionName()))));
        assertThat(future.get()).isNull();
    }

    @Test
    void testPutKvStorageExceptionResponseRetriesInsteadOfFailing() throws Exception {
        // Rolling-upgrade anchor: an old client receives the server-side downgraded
        // KV_STORAGE_EXCEPTION (instead of the unknown error code 72, which would map to the
        // non-retriable UNKNOWN_SERVER_ERROR) and must retry the batch instead of failing it.
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        appendKvToAccumulator(
                tableBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> future.complete(e));

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(1);
        finishRequest(
                tableBucket, 0, createPutKvResponse(tableBucket, Errors.KV_STORAGE_EXCEPTION));

        // The batch is re-enqueued for retry rather than completed with an exception.
        assertThat(future.isDone()).isFalse();

        // Generic retry backoff is disabled by this test fixture. Unlike
        // STORAGE_BACKPRESSURE_EXCEPTION, no policy-specific gate is installed, so the retried
        // batch is sent again immediately and completes once the server recovers.
        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tableBucket)).isEqualTo(1);
        finishRequest(tableBucket, 0, createPutKvResponse(tableBucket, 1L));
        assertThat(future.get()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPutKvRpcFailuresRetryOnlyOwnedTableBatches(boolean diskRejected) throws Exception {
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        sender.destroyResources();
        sender = setupWithIdempotenceState();
        TablePath secondTablePath = TablePath.of("test_db_2", "test_pk_table_2");
        TableInfo secondTableInfo =
                TableInfo.of(
                        secondTablePath,
                        DATA2_TABLE_ID,
                        1,
                        DATA1_TABLE_DESCRIPTOR_PK,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis());
        resetTableInfosWith(secondTableInfo);

        TableBucket firstTableBucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        TableBucket secondTableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        CompletableFuture<Exception> firstFuture = new CompletableFuture<>();
        CompletableFuture<Exception> secondFuture = new CompletableFuture<>();
        appendKvToAccumulator(
                firstTableBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}),
                (tb, leo, e) -> firstFuture.complete(e));
        appendKvToAccumulator(
                secondTableInfo,
                secondTableBucket,
                compactedRow(DATA1_ROW_TYPE, new Object[] {2, "b"}),
                (tb, leo, e) -> secondFuture.complete(e));

        sender.runOnce();
        assertThat(pendingWriteRequestTableIds(tb1))
                .containsExactlyInAnyOrder(DATA1_TABLE_ID_PK, DATA2_TABLE_ID);
        Cluster clusterBeforeFailures = metadataUpdater.getCluster();

        failRequest(
                tb1,
                findRequestIndex(tb1, DATA1_TABLE_ID_PK),
                diskRejected
                        ? new DiskWriteLockedException("disk full")
                        : new NetworkException("first table request failed"));
        assertThat(accumulator.diskWriteBackoffRemainingMs(firstTableBucket))
                .isEqualTo(diskRejected ? 1000L : 0L);
        assertThat(accumulator.diskWriteBackoffRemainingMs(secondTableBucket)).isZero();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(1L);
        assertThat(sender.numOfInFlightBatches(firstTableBucket)).isEqualTo(0);
        assertThat(sender.numOfInFlightBatches(secondTableBucket)).isEqualTo(1);

        failRequest(
                tb1,
                findRequestIndex(tb1, DATA2_TABLE_ID),
                new NetworkException("second table request failed"));
        assertThat(firstFuture.isDone()).isFalse();
        assertThat(secondFuture.isDone()).isFalse();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(2L);
        assertThat(sender.numOfInFlightBatches(secondTableBucket)).isEqualTo(0);

        metadataUpdater.updateCluster(clusterBeforeFailures);
        if (diskRejected) {
            sender.runOnce();
            assertThat(pendingWriteRequestTableIds(tb1)).containsExactly(DATA2_TABLE_ID);
            manualClock.advanceTime(Duration.ofSeconds(1));
        }
        sender.runOnce();
        assertThat(pendingWriteRequestTableIds(tb1))
                .containsExactlyInAnyOrder(DATA1_TABLE_ID_PK, DATA2_TABLE_ID);

        finishRequest(
                tb1,
                findRequestIndex(tb1, DATA1_TABLE_ID_PK),
                createPutKvResponse(firstTableBucket, 1L));
        finishRequest(
                tb1,
                findRequestIndex(tb1, DATA2_TABLE_ID),
                createPutKvResponse(secondTableBucket, 1L));
        assertThat(firstFuture.get()).isNull();
        assertThat(secondFuture.get()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSendWhenTableIdChanges(boolean diskRejected) throws Exception {
        CompletableFuture<Exception> future1 = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "a"), (tb, leo, e) -> future1.complete(e));
        if (diskRejected) {
            sender.runOnce();
            failRequest(tb1, 0, new DiskWriteLockedException("disk full"));
            assertThat(accumulator.diskWriteBackoffRemainingMs(tb1)).isPositive();
        }
        TableInfo newTableInfo =
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        DATA2_TABLE_ID,
                        1,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis());
        TableBucket newTableBucket = new TableBucket(newTableInfo.getTableId(), tb1.getBucket());
        assertThat(accumulator.diskWriteBackoffRemainingMs(newTableBucket)).isZero();

        metadataUpdater.updateTableInfos(Collections.singletonMap(DATA1_TABLE_PATH, newTableInfo));
        sender.runOnce();
        Exception exception = future1.get();
        assertThat(exception).isNotNull();
        assertThat(exception).isExactlyInstanceOf(TableNotExistException.class);
        assertThat(exception.getMessage())
                .contains(
                        String.format(
                                "Table '%s' has been dropped and re-created with a new table ID (old: %s, new: %s)",
                                DATA1_TABLE_PATH, DATA1_TABLE_ID, newTableInfo.getTableId()));

        CompletableFuture<Exception> future2 = new CompletableFuture<>();
        appendToAccumulator(
                newTableInfo, newTableBucket, row(1, "a"), (tb, leo, e) -> future2.complete(e));
        sender.runOnce();
        finishRequest(newTableBucket, 0, createProduceLogResponse(newTableBucket, 0, 1));
        assertThat(future2.get()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartitionCreationFailureStopsCurrentAndFutureAppends(boolean batchRegistered)
            throws Exception {
        CompletableFuture<Exception> completion = new CompletableFuture<>();
        if (batchRegistered) {
            appendToAccumulator(tb1, row(1, "pending"), (tb, leo, e) -> completion.complete(e));
        }
        TooManyPartitionsException failure =
                new TooManyPartitionsException("Partition limit reached");
        sender.recordFatalError(failure);
        assertThat(sender.isRunning()).isFalse();
        assertThat(sender.getFatalError()).isSameAs(failure);
        assertThatThrownBy(() -> appendToAccumulator(tb1, row(1, "late"), (tb, leo, e) -> {}))
                .hasMessageContaining("Writer closed");
        sender.runOnce();
        if (batchRegistered) {
            assertThat(completion.get(10, TimeUnit.SECONDS)).isSameAs(failure);
        }
        assertThat(accumulator.hasIncomplete()).isFalse();
        assertThat(accumulator.hasUnDrained()).isFalse();
    }

    @Test
    void testInvalidBucketRoutingStopsQueuedAndInflightWrites() throws Exception {
        TableBucket tb2 = new TableBucket(DATA1_TABLE_ID, 1);
        CompletableFuture<Exception> first = new CompletableFuture<>();
        CompletableFuture<Exception> inflight = new CompletableFuture<>();
        CompletableFuture<Exception> queued = new CompletableFuture<>();
        appendToAccumulator(tb1, row(1, "v1"), (tb, leo, e) -> first.complete(e));
        sender.runOnce();
        appendToAccumulator(tb2, row(2, "other bucket"), (tb, leo, e) -> inflight.complete(e));
        sender.runOnce();
        appendToAccumulator(tb1, row(1, "v2"), (tb, leo, e) -> queued.complete(e));
        TestTabletServerGateway secondGateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb2));
        finishRequest(tb1, 0, createProduceLogResponse(tb1, Errors.INVALID_BUCKET_ROUTING));
        assertThat(sender.isRunning()).isFalse();
        assertThatThrownBy(() -> appendToAccumulator(tb1, row(1, "retry"), (tb, leo, e) -> {}))
                .hasMessageContaining("Writer closed");
        // A success arriving after rejection but before sender cleanup must not complete v2.
        secondGateway.response(0, createProduceLogResponse(tb2, 0, 1));
        assertThat(inflight).isNotDone();
        sender.runOnce();
        assertThat(first.get()).isInstanceOf(InvalidBucketRoutingException.class);
        assertThat(inflight.get()).isInstanceOf(InvalidBucketRoutingException.class);
        assertThat(queued.get()).isInstanceOf(InvalidBucketRoutingException.class);
        assertThat(sender.numOfInFlightBatches(tb1)).isZero();
        assertThat(sender.numOfInFlightBatches(tb2)).isZero();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    private TestingMetadataUpdater initializeMetadataUpdater() {
        Map<TablePath, TableInfo> tableInfos = new HashMap<>();
        tableInfos.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        tableInfos.put(DATA1_TABLE_PATH_PK, DATA1_TABLE_INFO_PK);
        return new TestingMetadataUpdater(tableInfos);
    }

    private void resetTableInfosWith(TableInfo tableInfo) {
        Map<TablePath, TableInfo> tableInfos = new HashMap<>();
        tableInfos.put(DATA1_TABLE_PATH, DATA1_TABLE_INFO);
        tableInfos.put(DATA1_TABLE_PATH_PK, DATA1_TABLE_INFO_PK);
        tableInfos.put(tableInfo.getTablePath(), tableInfo);
        metadataUpdater.updateTableInfos(tableInfos);
    }

    private static TableInfo createHistoricalTableInfo() {
        return createPartitionedTableInfo(AutoPartitionTimeUnit.DAY, 7, true);
    }

    private static TableInfo createHistoricalTableInfo(
            AutoPartitionTimeUnit timeUnit, int numToRetain) {
        return createHistoricalTableInfo(timeUnit, numToRetain, true);
    }

    private static TableInfo createHistoricalTableInfo(
            AutoPartitionTimeUnit timeUnit, int numToRetain, boolean primaryKey) {
        return createPartitionedTableInfo(timeUnit, numToRetain, true, primaryKey);
    }

    private static TableInfo createPartitionedTableInfo(
            AutoPartitionTimeUnit timeUnit, int numToRetain, boolean historicalPartitionEnabled) {
        return createPartitionedTableInfo(timeUnit, numToRetain, historicalPartitionEnabled, true);
    }

    private static TableInfo createPartitionedTableInfo(
            AutoPartitionTimeUnit timeUnit,
            int numToRetain,
            boolean historicalPartitionEnabled,
            boolean primaryKey) {
        Schema.Builder schemaBuilder =
                Schema.newBuilder().column("id", DataTypes.INT()).column("dt", DataTypes.STRING());
        if (primaryKey) {
            schemaBuilder.primaryKey("id", "dt");
        }
        Schema schema = schemaBuilder.build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("dt")
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT, timeUnit)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, numToRetain)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .property(
                                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED,
                                historicalPartitionEnabled)
                        .build();
        return TableInfo.of(
                DATA1_TABLE_PATH_PK,
                DATA1_TABLE_ID_PK,
                1,
                descriptor,
                DEFAULT_REMOTE_DATA_DIR,
                1L,
                1L);
    }

    private static TestingMetadataUpdater missingPartitionMetadataUpdater(
            TableInfo tableInfo, PhysicalTablePath missingPath) {
        return new TestingMetadataUpdater(
                Collections.singletonMap(tableInfo.getTablePath(), tableInfo)) {
            @Override
            public void updatePhysicalTableMetadata(Set<PhysicalTablePath> physicalTablePaths) {
                throw new PartitionNotExistException("Partition does not exist.");
            }

            @Override
            public boolean checkAndUpdatePartitionMetadata(PhysicalTablePath physicalTablePath) {
                if (physicalTablePath.equals(missingPath)) {
                    // A cached ID suppresses the refresh that would detect the deleted partition.
                    if (getCluster().getPartitionId(physicalTablePath).isPresent()) {
                        return true;
                    }
                    throw new PartitionNotExistException("Partition does not exist.");
                }
                return getCluster().getPartitionId(physicalTablePath).isPresent();
            }
        };
    }

    private static Cluster partitionedCluster(
            TableInfo tableInfo, Map<PhysicalTablePath, TableBucket> tableBucketsByPath) {
        Map<TableOrPartition, Integer> bucketCounts = new HashMap<>();
        for (TableBucket bucket : tableBucketsByPath.values()) {
            bucketCounts.put(
                    TableOrPartition.ofPartition(bucket.getPartitionId()),
                    tableInfo.getNumBuckets());
        }
        return partitionedCluster(tableInfo, tableBucketsByPath, bucketCounts);
    }

    private static Cluster partitionedCluster(
            TableInfo tableInfo,
            Map<PhysicalTablePath, TableBucket> tableBucketsByPath,
            Map<TableOrPartition, Integer> bucketCountByTableOrPartition) {
        int[] replicas = new int[] {TestingMetadataUpdater.NODE1.id()};
        Map<PhysicalTablePath, List<BucketLocation>> bucketLocationsByPath = new HashMap<>();
        Map<PhysicalTablePath, Long> partitionIdsByPath = new HashMap<>();
        tableBucketsByPath.forEach(
                (physicalTablePath, tableBucket) -> {
                    bucketLocationsByPath.put(
                            physicalTablePath,
                            Collections.singletonList(
                                    new BucketLocation(
                                            physicalTablePath,
                                            tableBucket,
                                            TestingMetadataUpdater.NODE1.id(),
                                            replicas)));
                    partitionIdsByPath.put(physicalTablePath, tableBucket.getPartitionId());
                });
        return new Cluster(
                Collections.singletonMap(
                        TestingMetadataUpdater.NODE1.id(), TestingMetadataUpdater.NODE1),
                TestingMetadataUpdater.COORDINATOR,
                bucketLocationsByPath,
                Collections.singletonMap(tableInfo.getTablePath(), tableInfo.getTableId()),
                partitionIdsByPath,
                bucketCountByTableOrPartition,
                Collections.emptyMap());
    }

    private CompletableFuture<Exception> appendKvRecord(
            TableInfo tableInfo, PhysicalTablePath physicalTablePath, int id, Cluster cluster)
            throws Exception {
        accumulator.checkAndCacheHistoricalPartitionEnabled(tableInfo);
        BinaryRow row =
                compactedRow(
                        tableInfo.getRowType(),
                        new Object[] {id, physicalTablePath.getPartitionName()});
        byte[] key =
                new CompactedKeyEncoder(
                                tableInfo.getRowType(),
                                tableInfo.getSchema().getPrimaryKeyIndexes())
                        .encodeKey(row);
        CompletableFuture<Exception> future = new CompletableFuture<>();
        bucketAssigner.setBucketId(0);
        accumulator.append(
                WriteRecord.forUpsert(
                        tableInfo,
                        physicalTablePath,
                        row,
                        key,
                        key,
                        WriteFormat.COMPACTED_KV,
                        null),
                (tableBucket, logEndOffset, error) -> future.complete(error),
                cluster);
        return future;
    }

    private void appendToAccumulator(TableBucket tb, GenericRow row, WriteCallback writeCallback)
            throws Exception {
        appendToAccumulator(DATA1_TABLE_INFO, tb, row, writeCallback);
    }

    private void appendToAccumulator(
            TableInfo tableInfo, TableBucket tb, GenericRow row, WriteCallback writeCallback)
            throws Exception {
        bucketAssigner.setBucketId(tb.getBucket());
        accumulator.append(
                WriteRecord.forArrowAppend(
                        tableInfo, PhysicalTablePath.of(tableInfo.getTablePath()), row, null),
                writeCallback,
                metadataUpdater.getCluster());
    }

    private void appendKvToAccumulator(
            TableBucket tableBucket, BinaryRow row, WriteCallback writeCallback) throws Exception {
        appendKvToAccumulator(DATA1_TABLE_INFO_PK, tableBucket, row, writeCallback);
    }

    private void appendKvToAccumulator(
            TableInfo tableInfo,
            TableBucket tableBucket,
            BinaryRow row,
            WriteCallback writeCallback)
            throws Exception {
        int[] pkIndex = DATA1_SCHEMA_PK.getPrimaryKeyIndexes();
        byte[] key = new CompactedKeyEncoder(DATA1_ROW_TYPE, pkIndex).encodeKey(row);
        bucketAssigner.setBucketId(tableBucket.getBucket());
        accumulator.append(
                WriteRecord.forUpsert(
                        tableInfo,
                        PhysicalTablePath.of(tableInfo.getTablePath()),
                        row,
                        key,
                        key,
                        WriteFormat.COMPACTED_KV,
                        null),
                writeCallback,
                metadataUpdater.getCluster());
    }

    private TestTabletServerGateway node1Gateway() {
        return (TestTabletServerGateway)
                metadataUpdater.newTabletServerClientForNode(TestingMetadataUpdater.NODE1.id());
    }

    private ApiMessage getRequest(TableBucket tb, int index) {
        TestTabletServerGateway gateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb));
        return gateway.getRequest(index);
    }

    private void finishRequest(TableBucket tb, int index, ApiMessage response) {
        TestTabletServerGateway gateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb));
        gateway.response(index, response);
    }

    private int pendingRequestSize(TableBucket tb) {
        TestTabletServerGateway gateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb));
        return gateway.pendingRequestSize();
    }

    private int findRequestIndex(TableBucket referenceBucket, long tableId) {
        int requestCount = pendingRequestSize(referenceBucket);
        for (int index = 0; index < requestCount; index++) {
            if (getWriteRequestTableId(getRequest(referenceBucket, index)) == tableId) {
                return index;
            }
        }
        throw new IllegalStateException("No pending write request for table " + tableId);
    }

    private List<Long> pendingWriteRequestTableIds(TableBucket referenceBucket) {
        List<Long> tableIds = new ArrayList<>();
        int requestCount = pendingRequestSize(referenceBucket);
        for (int index = 0; index < requestCount; index++) {
            tableIds.add(getWriteRequestTableId(getRequest(referenceBucket, index)));
        }
        return tableIds;
    }

    private static long getWriteRequestTableId(ApiMessage request) {
        if (request instanceof ProduceLogRequest) {
            return ((ProduceLogRequest) request).getTableId();
        }
        if (request instanceof PutKvRequest) {
            return ((PutKvRequest) request).getTableId();
        }
        throw new IllegalArgumentException(
                "Expected a write request but found " + request.getClass().getName());
    }

    private void failRequest(TableBucket referenceBucket, int index, Throwable throwable) {
        TestTabletServerGateway gateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, referenceBucket));
        gateway.failRequest(index, throwable);
    }

    private void finishIdempotentProduceLogRequest(
            int batchSequence, TableBucket tb, int index, ProduceLogResponse response) {
        TestTabletServerGateway gateway =
                (TestTabletServerGateway)
                        metadataUpdater.newTabletServerClientForNode(
                                metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb));
        ApiMessage request = getRequest(tb1, index);
        assertThat(request).isInstanceOf(ProduceLogRequest.class);
        assertThat(hasIdempotentRecords(tb1, (ProduceLogRequest) request)).isTrue();
        assertBatchSequenceEquals(tb1, (ProduceLogRequest) request, batchSequence);
        gateway.response(index, response);
    }

    private ProduceLogResponse createProduceLogResponse(
            TableBucket tb, long baseOffset, long endOffset) {
        return makeProduceLogResponse(
                Collections.singletonList(
                        new ProduceLogResultForBucket(tb, baseOffset, endOffset)));
    }

    private ProduceLogResponse createProduceLogResponse(TableBucket tb, Errors error) {
        return makeProduceLogResponse(
                Collections.singletonList(new ProduceLogResultForBucket(tb, error.toApiError())));
    }

    private PutKvResponse createPutKvResponse(TableBucket tb, long endOffset) {
        return makePutKvResponse(
                Collections.singletonList(new PutKvResultForBucket(tb, endOffset)));
    }

    private PutKvResponse createPutKvResponse(TableBucket tb, long endOffset, float pressure) {
        return makePutKvResponse(
                Collections.singletonList(new PutKvResultForBucket(tb, endOffset, pressure)));
    }

    private PutKvResponse createPutKvResponse(TableBucket tb, Errors error) {
        return makePutKvResponse(
                Collections.singletonList(new PutKvResultForBucket(tb, error.toApiError())));
    }

    @ParameterizedTest
    @CsvSource({
        "false,false,false",
        "false,false,true",
        "false,true,false",
        "false,true,true",
        "true,false,false",
        "true,false,true",
        "true,true,false",
        "true,true,true"
    })
    void testDiskWriteLockedRetries(boolean kv, boolean rpcFailure, boolean idempotent)
            throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        IdempotenceManager manager = createIdempotenceManager(idempotent);
        manager.setWriterId(42L);
        sender = setupWithIdempotenceState(manager, 6, 0);
        TableBucket bucket = kv ? new TableBucket(DATA1_TABLE_ID_PK, 0) : tb1;
        CompletableFuture<Exception> result = appendDiskTestRecord(kv, bucket, 1);
        sender.runOnce();
        byte[] originalPayload = diskTestPayload(kv, bucket, getRequest(tb1, 0));
        for (long delay : new long[] {1000, 2000, 4000, 8000, 10000, 10000}) {
            ApiMessage request = getRequest(tb1, 0);
            assertThat(diskTestPayload(kv, bucket, request)).isEqualTo(originalPayload);
            if (!kv && idempotent) {
                assertThat(
                                getProduceLogRecords((ProduceLogRequest) request, bucket)
                                        .batchIterator()
                                        .next()
                                        .writerId())
                        .isEqualTo(42L);
                assertBatchSequenceEquals(bucket, (ProduceLogRequest) request, 0);
            }
            if (rpcFailure) {
                failRequest(
                        tb1, 0, new CompletionException(new DiskWriteLockedException("disk full")));
            } else {
                finishRequest(
                        tb1,
                        0,
                        kv
                                ? createPutKvResponse(bucket, Errors.DISK_WRITE_LOCKED)
                                : createProduceLogResponse(bucket, Errors.DISK_WRITE_LOCKED));
            }
            assertThat(result).isNotDone();
            assertThat(accumulator.ready(metadataUpdater.getCluster()).nextReadyCheckDelayMs)
                    .isEqualTo(delay);
            sender.wakeup();
            sender.runOnce();
            assertThat(pendingRequestSize(tb1)).isZero();
            manualClock.advanceTime(Duration.ofMillis(delay - 1));
            sender.wakeup();
            sender.runOnce();
            assertThat(pendingRequestSize(tb1)).isZero();
            manualClock.advanceTime(Duration.ofMillis(1));
            sender.runOnce();
            assertThat(pendingRequestSize(tb1)).isOne();
        }
        finishRequest(
                tb1,
                0,
                kv ? createPutKvResponse(bucket, 1L) : createProduceLogResponse(bucket, 0L, 1L));
        assertThat(result.get()).isNull();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isEqualTo(6L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNotEnoughReplicasUsesRetriableWriteBackoff(boolean idempotent) throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        IdempotenceManager manager = createIdempotenceManager(idempotent);
        manager.setWriterId(42L);
        sender = setupWithIdempotenceState(manager, Integer.MAX_VALUE, 0, Duration.ofMillis(100));
        CompletableFuture<Exception> result = appendDiskTestRecord(false, tb1, 1);
        sender.runOnce();

        finishRequest(tb1, 0, createProduceLogResponse(tb1, Errors.NOT_ENOUGH_REPLICAS_EXCEPTION));

        assertThat(result).isNotDone();
        assertThat(accumulator.retriableWriteBackoffRemainingMs(tb1)).isEqualTo(100);
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isOne();

        // Consume the response wakeup. The re-enqueued batch remains blocked by the retry gate.
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isZero();
        manualClock.advanceTime(Duration.ofMillis(99));
        sender.wakeup();
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isZero();

        manualClock.advanceTime(Duration.ofMillis(1));
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isOne();
        finishRequest(tb1, 0, createProduceLogResponse(tb1, 0L, 1L));
        assertThat(result.get()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDiskWriteLockedFailsWhenRetryIsNotAllowed(boolean writerIdChanged) throws Exception {
        sender.destroyResources();
        clock = new ManualClock();
        IdempotenceManager manager = createIdempotenceManager(writerIdChanged);
        manager.setWriterId(42L);
        sender = setupWithIdempotenceState(manager, writerIdChanged ? 5 : 0, 0);
        CompletableFuture<Exception> result = appendDiskTestRecord(false, tb1, 1);
        sender.runOnce();
        if (writerIdChanged) {
            manager.setWriterId(43L);
        }
        failRequest(tb1, 0, new DiskWriteLockedException("disk full"));
        assertThat(result.get())
                .isInstanceOf(
                        writerIdChanged
                                ? UnknownWriterIdException.class
                                : DiskWriteLockedException.class);
        assertThat(accumulator.diskWriteBackoffCount()).isZero();
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isZero();
        assertThat(accumulator.hasUnDrained()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLateKvSuccessDoesNotClearDiskBackoff(boolean idempotent) throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        IdempotenceManager manager = createIdempotenceManager(idempotent);
        manager.setWriterId(42L);
        sender = setupWithIdempotenceState(manager);
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 0);
        CompletableFuture<Exception> first = appendDiskTestRecord(true, bucket, 1);
        sender.runOnce();
        CompletableFuture<Exception> second = appendDiskTestRecord(true, bucket, 2);
        sender.runOnce();
        finishRequest(tb1, 1, createPutKvResponse(bucket, Errors.DISK_WRITE_LOCKED));
        finishRequest(tb1, 0, createPutKvResponse(bucket, 1L, 0f));
        assertThat(first.get()).isNull();
        assertThat(second).isNotDone();
        assertThat(accumulator.diskWriteBackoffRemainingMs(bucket)).isEqualTo(1000);
        sender.wakeup();
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isZero();
        manualClock.advanceTime(Duration.ofSeconds(1));
        sender.runOnce();
        finishRequest(tb1, 0, createPutKvResponse(bucket, 2L));
        assertThat(second.get()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"append", "retry", "close"})
    void testDiskBackoffWaitCanBeWokenByHealthyWorkOrClose(String cause) throws Exception {
        boolean close = cause.equals("close");
        boolean retryResponse = cause.equals("retry");
        sender.destroyResources();
        clock = new ManualClock();
        sender = setupWithIdempotenceState();
        CompletableFuture<Exception> blocked = appendDiskTestRecord(false, tb1, 1);
        sender.runOnce();
        failRequest(tb1, 0, new DiskWriteLockedException("disk full"));
        TableBucket healthy = new TableBucket(DATA1_TABLE_ID, 1);
        if (retryResponse) {
            appendDiskTestRecord(false, healthy, 2);
            sender.runOnce();
        }
        // Consume the retry wakeup, then enter a real wait in a controlled sender thread.
        sender.runOnce();
        CompletableFuture<Void> finished = new CompletableFuture<>();
        Thread thread =
                new Thread(
                        () -> {
                            try {
                                sender.runOnce();
                                finished.complete(null);
                            } catch (Throwable t) {
                                finished.completeExceptionally(t);
                            }
                        },
                        "disk-backoff-wakeup-test");
        thread.start();
        try {
            retry(
                    Duration.ofSeconds(10),
                    () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));
            if (close) {
                sender.forceClose();
            } else if (retryResponse) {
                failRequest(healthy, 0, new TimeoutException("retry healthy bucket"));
            } else {
                appendDiskTestRecord(false, healthy, 2);
                sender.wakeup(); // WriterClient wakes the sender after appending a new batch.
            }
            finished.get(10, TimeUnit.SECONDS);
            assertThat(blocked).isNotDone();
            assertThat(pendingRequestSize(tb1)).isZero();
            if (!close) {
                sender.runOnce();
                assertThat(pendingRequestSize(healthy)).isOne();
                finishRequest(healthy, 0, createProduceLogResponse(healthy, 0L, 1L));
            }
        } finally {
            sender.wakeup();
            thread.join(10000);
            accumulator.abortAllBatches(new RuntimeException("test cleanup"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testHistoricalLogDiskRejection(boolean rpcFailure) throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        TableInfo info = createHistoricalTableInfo(AutoPartitionTimeUnit.DAY, 7, false);
        PhysicalTablePath original = PhysicalTablePath.of(info.getTablePath(), "20000101");
        PhysicalTablePath historical =
                PhysicalTablePath.of(info.getTablePath(), HISTORICAL_PARTITION_VALUE);
        TableBucket bucket = new TableBucket(info.getTableId(), 22L, 0);
        metadataUpdater =
                new TestingMetadataUpdater(Collections.singletonMap(info.getTablePath(), info));
        metadataUpdater.updateCluster(
                partitionedCluster(info, Collections.singletonMap(historical, bucket)));
        sender = setupWithIdempotenceState();
        accumulator.checkAndCacheHistoricalPartitionEnabled(info);
        accumulator.routeWritesTo(info, original, historical, bucket.getPartitionId());
        CompletableFuture<Exception> result = new CompletableFuture<>();
        bucketAssigner.setBucketId(bucket.getBucket());
        accumulator.append(
                WriteRecord.forArrowAppend(info, original, row(1, "20000101"), null),
                (tb, offset, error) -> result.complete(error),
                metadataUpdater.getCluster());
        sender.runOnce();
        TestTabletServerGateway gateway = node1Gateway();
        if (rpcFailure) {
            gateway.failRequest(0, new DiskWriteLockedException("disk full"));
        } else {
            gateway.response(
                    0,
                    makeProduceLogResponse(
                            Collections.singletonList(
                                    ProduceLogResultForBucket.historicalFailure(
                                            bucket,
                                            Errors.DISK_WRITE_LOCKED.toApiError(),
                                            original.getPartitionName()))));
        }
        sender.wakeup();
        sender.runOnce();
        assertThat(gateway.pendingRequestSize()).isZero();
        manualClock.advanceTime(Duration.ofSeconds(1));
        sender.runOnce();
        ProduceLogRequest request = (ProduceLogRequest) gateway.getRequest(0);
        assertThat(request.getBucketsReqAt(0).getPartitionId()).isEqualTo(bucket.getPartitionId());
        assertThat(request.getBucketsReqAt(0).getOriginalPartitionName())
                .isEqualTo(original.getPartitionName());
        gateway.response(
                0,
                makeProduceLogResponse(
                        Collections.singletonList(
                                ProduceLogResultForBucket.historicalSuccess(
                                        bucket, 0L, 1L, original.getPartitionName()))));
        assertThat(result.get()).isNull();
    }

    private CompletableFuture<Exception> appendDiskTestRecord(
            boolean kv, TableBucket bucket, int key) throws Exception {
        CompletableFuture<Exception> result = new CompletableFuture<>();
        if (kv) {
            appendKvToAccumulator(
                    bucket,
                    compactedRow(DATA1_ROW_TYPE, new Object[] {key, "a"}),
                    (tb, offset, error) -> result.complete(error));
        } else {
            appendToAccumulator(
                    bucket, row(key, "a"), (tb, offset, error) -> result.complete(error));
        }
        return result;
    }

    private byte[] diskTestPayload(boolean kv, TableBucket bucket, ApiMessage request) {
        java.nio.ByteBuffer buffer =
                (kv
                                ? ((PutKvRequest) request).getBucketsReqAt(0).getRecordsSlice()
                                : ((ProduceLogRequest) request)
                                        .getBucketsReqAt(0)
                                        .getRecordsSlice())
                        .nioBuffer();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private Sender setupWithIdempotenceState() {
        return setupWithIdempotenceState(createIdempotenceManager(false));
    }

    private Sender setupWithIdempotenceState(IdempotenceManager idempotenceManager) {
        return setupWithIdempotenceState(idempotenceManager, Integer.MAX_VALUE, 0);
    }

    private Sender setupWithIdempotenceState(
            IdempotenceManager idempotenceManager, int reties, int batchTimeoutMs) {
        return setupWithIdempotenceState(idempotenceManager, reties, batchTimeoutMs, Duration.ZERO);
    }

    private Sender setupWithIdempotenceState(
            IdempotenceManager idempotenceManager,
            int reties,
            int batchTimeoutMs,
            Duration retryBackoff) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(TOTAL_MEMORY_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(BATCH_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(PAGE_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ofMillis(batchTimeoutMs));
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF, retryBackoff);
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF_MAX, retryBackoff);
        bucketAssigner = new TestingBucketAssigner();
        accumulator =
                new RecordAccumulator(
                        conf,
                        idempotenceManager,
                        writerMetricGroup,
                        clock,
                        new ExponentialBackoff(1000, 2, 10000, 0),
                        (tableInfo, path) -> bucketAssigner);
        return new Sender(
                accumulator,
                REQUEST_TIMEOUT,
                MAX_REQUEST_SIZE,
                ACKS_ALL,
                reties,
                metadataUpdater,
                idempotenceManager,
                writerMetricGroup);
    }

    private IdempotenceManager createIdempotenceManager(boolean idempotenceEnabled) {
        return new IdempotenceManager(
                idempotenceEnabled,
                MAX_INFLIGHT_REQUEST_PER_BUCKET,
                metadataUpdater.newRandomTabletServerClient(),
                metadataUpdater);
    }

    private static boolean hasIdempotentRecords(TableBucket tb, ProduceLogRequest request) {
        MemoryLogRecords memoryLogRecords = getProduceLogRecords(request, tb);
        return memoryLogRecords.batchIterator().next().writerId() != NO_WRITER_ID;
    }

    private static void assertBatchSequenceEquals(
            TableBucket tb, ProduceLogRequest request, int expectedBatchSequence) {
        MemoryLogRecords memoryLogRecords = getProduceLogRecords(request, tb);
        assertThat(memoryLogRecords.batchIterator().next().batchSequence())
                .isEqualTo(expectedBatchSequence);
    }

    private static MemoryLogRecords getProduceLogRecords(
            ProduceLogRequest request, TableBucket tableBucket) {
        for (ProduceLogDataForBucket bucketData : toProduceLogDataForBuckets(request)) {
            if (bucketData.tableBucket().equals(tableBucket)) {
                return bucketData.records();
            }
        }
        throw new IllegalArgumentException("No records found for table bucket " + tableBucket);
    }
}
