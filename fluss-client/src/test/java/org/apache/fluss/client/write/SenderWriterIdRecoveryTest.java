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
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DiskWriteLockedException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.TimeoutException;
import org.apache.fluss.exception.UnknownWriterIdException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.ProduceLogDataForBucket;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.client.write.PartitionedTableTestUtils.createHistoricalTableInfo;
import static org.apache.fluss.client.write.PartitionedTableTestUtils.partitionedCluster;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeProduceLogResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.toProduceLogDataForBuckets;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link Sender} recovering an idempotent writer with a new writer ID after the next
 * batch of a bucket is rejected as out of order.
 */
final class SenderWriterIdRecoveryTest {
    private static final int TOTAL_MEMORY_SIZE = 1024 * 1024;
    private static final int MAX_REQUEST_SIZE = 1024 * 1024;
    private static final int BATCH_SIZE = 16 * 1024;
    private static final int PAGE_SIZE = 256;
    private static final int REQUEST_TIMEOUT = 5000;
    private static final short ACKS_ALL = -1;
    private static final int MAX_INFLIGHT_REQUEST_PER_BUCKET = 5;

    private final TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
    private TestingMetadataUpdater metadataUpdater;
    private RecordAccumulator accumulator;
    private TestingBucketAssigner bucketAssigner;
    private Sender sender;
    private TestingWriterMetricGroup writerMetricGroup;
    private Clock clock = SystemClock.getInstance();

    @BeforeEach
    void setup() {
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        writerMetricGroup = TestingWriterMetricGroup.newInstance();
        sender = setupWithIdempotenceState(createIdempotenceManager(true, true));
    }

    @AfterEach
    void teardown() {
        sender.destroyResources();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRecoverSequenceRejectionWithAnotherBucketInFlight(boolean loseOtherResponse)
            throws Exception {
        IdempotenceManager manager = startIdempotentSender(true);
        TableBucket otherBucket = new TableBucket(DATA1_TABLE_ID, 1);
        long oldWriterId = acknowledgeFirstRecord(manager);
        CompletableFuture<Exception> first = sendLogRecord(tb1, 1);
        CompletableFuture<Exception> second = sendLogRecord(tb1, 2);
        CompletableFuture<Exception> other = sendLogRecord(otherBucket, 3);

        rejectSequence(2, 1);
        rejectSequence(1, 0);
        sender.wakeup();
        sender.runOnce();
        assertThat(manager.writerId()).isEqualTo(oldWriterId);
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();
        if (loseOtherResponse) {
            failRequest(otherBucket, 0, new TimeoutException("write response timed out"));
            sender.runOnce();
            assertThat(manager.writerId()).isEqualTo(oldWriterId);
            assertThat(other.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
            assertThat(first.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
            assertThat(second.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
        } else {
            finishRequest(otherBucket, 0, createProduceLogResponse(otherBucket, 0, 1));
            sender.runOnce();
            long newWriterId = writerIdInRequest();
            assertThat(newWriterId).isNotEqualTo(oldWriterId).isNotEqualTo(NO_WRITER_ID);
            finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 1, 2));
            assertThat(first).isCompletedWithValue(null);
            assertThat(second).isNotDone();
            sender.runOnce();
            assertThat(writerIdInRequest()).isEqualTo(newWriterId);
            finishIdempotentProduceLogRequest(1, tb1, 0, createProduceLogResponse(tb1, 2, 3));
            assertThat(second).isCompletedWithValue(null);
            assertThat(other).isCompletedWithValue(null);
        }
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testUnknownWriteOutcomeCannotReplayUnderNewId() throws Exception {
        IdempotenceManager manager = startIdempotentSender(true);
        long oldWriterId = acknowledgeFirstRecord(manager);
        CompletableFuture<Exception> pending = sendLogRecord(tb1, 1);
        failRequest(tb1, 0, new TimeoutException("write response timed out"));
        sender.runOnce();
        assertThat(writerIdInRequest()).isEqualTo(oldWriterId);
        rejectSequence(1, 0);
        assertThat(pending).isDone();
        assertThat(pending.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
    }

    @Test
    void testExhaustedTimeoutOnAnotherBucketStopsRecovery() throws Exception {
        sender.destroyResources();
        IdempotenceManager manager = createIdempotenceManager(true, true);
        sender = setupWithIdempotenceState(manager, 1, MAX_REQUEST_SIZE);
        long oldWriterId = acknowledgeFirstRecord(manager);
        TableBucket otherBucket = new TableBucket(DATA1_TABLE_ID, 1);
        CompletableFuture<Exception> other = sendLogRecord(otherBucket, 1);
        finishRequest(
                otherBucket, 0, createProduceLogResponse(otherBucket, Errors.REQUEST_TIME_OUT));
        sender.runOnce();
        CompletableFuture<Exception> cold = sendLogRecord(tb1, 1);
        rejectSequence(1, 0);
        failRequest(otherBucket, 0, new TimeoutException("retry timed out"));
        sender.runOnce();
        assertThat(other.getNow(null)).isInstanceOf(TimeoutException.class);
        assertThat(cold.getNow(null)).isInstanceOf(TimeoutException.class);
        assertThat(manager.writerId()).isEqualTo(oldWriterId);
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testAcknowledgedRetryCannotFenceOriginalRequest(int sequence) throws Exception {
        IdempotenceManager manager = startIdempotentSender(true);
        if (sequence > 0) {
            acknowledgeFirstRecord(manager);
        }
        CompletableFuture<Exception> pending = sendLogRecord(tb1, sequence);
        long oldWriterId = manager.writerId();
        failRequest(tb1, 0, new TimeoutException("original request may still reach the server"));
        sender.runOnce();
        finishIdempotentProduceLogRequest(
                sequence, tb1, 0, createProduceLogResponse(tb1, sequence, sequence + 1));
        assertThat(pending).isCompletedWithValue(null);
        CompletableFuture<Exception> cold = sendLogRecord(tb1, sequence + 1);
        CompletableFuture<Exception> other = sendLogRecord(new TableBucket(DATA1_TABLE_ID, 1), 7);
        rejectSequence(sequence + 1, 0);
        assertThat(cold.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
        sender.runOnce();
        assertThat(other.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(manager.writerId()).isEqualTo(oldWriterId);
    }

    @Test
    void testRecoveryWaitForUnmatchedResponseIsBounded() throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        IdempotenceManager manager = createIdempotenceManager(true, true);
        sender = setupWithIdempotenceState(manager);
        long oldWriterId = acknowledgeFirstRecord(manager);
        TableBucket otherBucket = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket healthyBucket = new TableBucket(DATA1_TABLE_ID, 2);
        CompletableFuture<Exception> cold = sendLogRecord(tb1, 1);
        CompletableFuture<Exception> other = sendLogRecord(otherBucket, 2);
        // A response that matches no batch leaves the write to the other bucket in flight.
        finishRequest(otherBucket, 0, makeProduceLogResponse(Collections.emptyList()));
        rejectSequence(1, 0);
        assertThat(manager.isRecoveringWriterId()).isTrue();

        CompletableFuture<Exception> healthy = new CompletableFuture<>();
        appendToAccumulator(
                healthyBucket,
                row(3, "a"),
                (tb, offset, rowResult, error) -> healthy.complete(error));
        // The first wait starts the single deadline of this recovery attempt.
        sender.wakeup();
        sender.runOnce();
        manualClock.advanceTime(Duration.ofMillis(REQUEST_TIMEOUT - 1));
        sender.wakeup();
        sender.runOnce();
        assertThat(sender.getFatalError()).isNull();
        assertThat(pendingRequestSize(tb1)).isZero();
        assertThat(healthy).isNotDone();

        manualClock.advanceTime(Duration.ofMillis(1));
        sender.wakeup();
        sender.runOnce();
        assertThat(sender.getFatalError())
                .isInstanceOf(TimeoutException.class)
                .hasCauseInstanceOf(OutOfOrderSequenceException.class);
        for (CompletableFuture<Exception> result : Arrays.asList(cold, other, healthy)) {
            assertThat(result.getNow(null)).isInstanceOf(TimeoutException.class);
        }
        assertThat(manager.writerId()).isEqualTo(oldWriterId);
        assertThat(pendingRequestSize(tb1)).isZero();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testReplayFailsWhenPartitionIsRecreatedBeforeSend() throws Exception {
        sender.destroyResources();
        TableInfo info = createHistoricalTableInfo(AutoPartitionTimeUnit.DAY, 7, false);
        PhysicalTablePath path = PhysicalTablePath.of(info.getTablePath(), "20990101");
        TableBucket oldBucket = new TableBucket(info.getTableId(), 21L, 0);
        TableBucket newBucket = new TableBucket(info.getTableId(), 22L, 0);
        metadataUpdater =
                new TestingMetadataUpdater(Collections.singletonMap(info.getTablePath(), info));
        metadataUpdater.updateCluster(
                partitionedCluster(info, Collections.singletonMap(path, oldBucket)));
        IdempotenceManager manager = createIdempotenceManager(true, true);
        // A drain always admits the first batch, even when it exceeds the one-byte limit.
        sender = setupWithIdempotenceState(manager, Integer.MAX_VALUE, 1);
        accumulator.checkAndCacheHistoricalPartitionEnabled(info);

        CompletableFuture<Exception> acked = appendPartitionLogRecord(info, path, 0);
        sender.runOnce();
        long oldWriterId = manager.writerId();
        respondToPartitionLogRequest(
                oldBucket, oldWriterId, 0, createProduceLogResponse(oldBucket, 0, 1));
        assertThat(acked).isCompletedWithValue(null);

        CompletableFuture<Exception> rejected = appendPartitionLogRecord(info, path, 1);
        sender.runOnce();
        respondToPartitionLogRequest(
                oldBucket,
                oldWriterId,
                1,
                createProduceLogResponse(oldBucket, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        assertThat(rejected).isNotDone();

        // The partition is re-created with a new ID before the rejected batch is replayed. The
        // replay keeps the sequence assigned for the old partition, so it must not be sent.
        PhysicalTablePath otherPath = PhysicalTablePath.of(info.getTablePath(), "20990102");
        TableBucket otherBucket = new TableBucket(info.getTableId(), 23L, 0);
        Map<PhysicalTablePath, TableBucket> targets = new HashMap<>();
        targets.put(path, newBucket);
        targets.put(otherPath, otherBucket);
        metadataUpdater.updateCluster(partitionedCluster(info, targets));
        CompletableFuture<Exception> other = appendPartitionLogRecord(info, otherPath, 3);
        sender.runOnce();
        long newWriterId = manager.writerId();
        assertThat(newWriterId).isNotEqualTo(oldWriterId).isNotEqualTo(NO_WRITER_ID);
        assertThat(rejected.getNow(null)).isInstanceOf(PartitionNotExistException.class);
        assertThat(manager.inflightBatchSize(oldBucket)).isZero();

        // The stale replay must not consume the only slot in this drain, in either bucket order.
        assertThat(node1Gateway().pendingRequestSize()).isOne();
        respondToPartitionLogRequest(
                otherBucket, newWriterId, 0, createProduceLogResponse(otherBucket, 0, 1));
        assertThat(other).isCompletedWithValue(null);

        // The next distinct write starts the new partition's sequence and is not a duplicate.
        CompletableFuture<Exception> next = appendPartitionLogRecord(info, path, 2);
        sender.runOnce();
        respondToPartitionLogRequest(
                newBucket, newWriterId, 0, createProduceLogResponse(newBucket, 0, 1));
        assertThat(next).isCompletedWithValue(null);
        assertThat(sender.getFatalError()).isNull();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    private CompletableFuture<Exception> appendPartitionLogRecord(
            TableInfo info, PhysicalTablePath path, int id) throws Exception {
        CompletableFuture<Exception> result = new CompletableFuture<>();
        bucketAssigner.setBucketId(0);
        accumulator.append(
                WriteRecord.forArrowAppend(info, path, row(id, path.getPartitionName()), null),
                (tb, offset, rowResult, error) -> result.complete(error),
                metadataUpdater.getCluster());
        return result;
    }

    private void respondToPartitionLogRequest(
            TableBucket bucket, long writerId, int sequence, ProduceLogResponse response) {
        TestTabletServerGateway gateway = node1Gateway();
        ProduceLogRequest request = (ProduceLogRequest) gateway.getRequest(0);
        assertThat(request.getBucketsReqsCount()).isOne();
        assertBatchSequenceEquals(bucket, request, sequence);
        assertThat(getProduceLogRecords(request, bucket).batchIterator().next().writerId())
                .isEqualTo(writerId);
        gateway.response(0, response);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testColdRecoveryAfterPreWriteRejection(boolean missingGateway, boolean exhaustRetries)
            throws Exception {
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO)) {
                    private int unavailable = missingGateway ? (exhaustRetries ? 2 : 1) : 0;

                    @Override
                    public TabletServerGateway newTabletServerClientForNode(int serverId) {
                        if (unavailable > 0) {
                            unavailable--;
                            return null;
                        }
                        return super.newTabletServerClientForNode(serverId);
                    }
                };
        Cluster cluster = metadataUpdater.getCluster();
        sender.destroyResources();
        IdempotenceManager manager = createIdempotenceManager(true, true);
        sender = setupWithIdempotenceState(manager, 1, MAX_REQUEST_SIZE);
        CompletableFuture<Exception> first = sendLogRecord(tb1, 0);
        long oldWriterId = manager.writerId();
        if (missingGateway) {
            metadataUpdater.updateCluster(cluster);
        } else {
            failRequest(tb1, 0, new DiskWriteLockedException("disk full"));
        }
        manualClock.advanceTime(Duration.ofSeconds(1));
        sender.runOnce();
        if (exhaustRetries) {
            if (!missingGateway) {
                failRequest(tb1, 0, new DiskWriteLockedException("disk still full"));
            }
            assertThat(first.getNow(null))
                    .isInstanceOf(
                            missingGateway
                                    ? LeaderNotAvailableException.class
                                    : DiskWriteLockedException.class);
            assertThat(sender.getFatalError()).isNull();
            first = sendLogRecord(tb1, 1);
        }
        assertThat(writerIdInRequest()).isEqualTo(oldWriterId);
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0, 1));
        assertThat(first).isCompletedWithValue(null);

        CompletableFuture<Exception> cold = sendLogRecord(tb1, 1);
        rejectSequence(1, 0);
        sender.runOnce();
        assertThat(writerIdInRequest()).isNotEqualTo(oldWriterId);
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 1, 2));
        assertThat(cold).isCompletedWithValue(null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCannotReuseSequenceAfterTimeoutOrAfterSendingSuccessor(boolean sendSuccessor)
            throws Exception {
        sender.destroyResources();
        ManualClock manualClock = new ManualClock();
        clock = manualClock;
        IdempotenceManager manager = createIdempotenceManager(true, true);
        sender = setupWithIdempotenceState(manager, 1, MAX_REQUEST_SIZE);
        CompletableFuture<Exception> first = sendLogRecord(tb1, 1);
        if (sendSuccessor) {
            sendLogRecord(tb1, 2);
            failRequest(tb1, 0, new DiskWriteLockedException("disk full"));
        } else {
            failRequest(tb1, 0, new TimeoutException("missing response"));
        }
        manualClock.advanceTime(Duration.ofSeconds(1));
        sender.runOnce();
        failRequest(tb1, sendSuccessor ? 1 : 0, new DiskWriteLockedException("disk full"));
        assertThat(first.getNow(null)).isInstanceOf(DiskWriteLockedException.class);
        assertThat(sender.getFatalError()).isInstanceOf(DiskWriteLockedException.class);
        sender.runOnce();
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testConcurrentWriterResetFailsRecoveryWithFirstRejection() throws Exception {
        IdempotenceManager manager = startIdempotentSender(true);
        acknowledgeFirstRecord(manager);
        TableBucket secondBucket = new TableBucket(DATA1_TABLE_ID, 1);
        CompletableFuture<Exception> initial = sendLogRecord(secondBucket, 0);
        finishRequest(secondBucket, 0, createProduceLogResponse(secondBucket, 0, 1));
        assertThat(initial).isCompletedWithValue(null);

        CompletableFuture<Exception> first = sendLogRecord(tb1, 1);
        CompletableFuture<Exception> second = sendLogRecord(secondBucket, 2);
        TableBucket thirdBucket = new TableBucket(DATA1_TABLE_ID, 2);
        CompletableFuture<Exception> third = sendLogRecord(thirdBucket, 3);
        ProduceLogResponse firstRejection =
                createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION);
        firstRejection.getBucketsRespAt(0).setErrorMessage("first cold bucket");
        finishRequest(tb1, 0, firstRejection);
        finishRequest(
                secondBucket,
                0,
                createProduceLogResponse(secondBucket, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
        finishRequest(
                thirdBucket,
                0,
                createProduceLogResponse(thirdBucket, Errors.UNKNOWN_WRITER_ID_EXCEPTION));
        sender.runOnce();

        assertThat(third.getNow(null)).isInstanceOf(UnknownWriterIdException.class);
        assertThat(first.getNow(null))
                .isInstanceOf(OutOfOrderSequenceException.class)
                .hasMessage("first cold bucket");
        assertThat(second.getNow(null)).isSameAs(first.getNow(null));
        assertThat(accumulator.hasIncomplete()).isFalse();
    }

    @Test
    void testRequestLevelOutOfOrderCannotTriggerRecovery() throws Exception {
        IdempotenceManager manager = startIdempotentSender(true);
        acknowledgeFirstRecord(manager);
        CompletableFuture<Exception> pending = sendLogRecord(tb1, 1);
        failRequest(tb1, 0, new OutOfOrderSequenceException("RPC failed without a bucket result"));
        assertThat(pending).isDone();
        assertThat(pending.getNow(null)).isInstanceOf(OutOfOrderSequenceException.class);
        sender.runOnce();
        assertThat(pendingRequestSize(tb1)).isZero();
    }

    private long acknowledgeFirstRecord(IdempotenceManager manager) throws Exception {
        CompletableFuture<Exception> first = sendLogRecord(tb1, 0);
        finishIdempotentProduceLogRequest(0, tb1, 0, createProduceLogResponse(tb1, 0, 1));
        assertThat(first).isCompletedWithValue(null);
        return manager.writerId();
    }

    private void rejectSequence(int sequence, int requestIndex) {
        finishIdempotentProduceLogRequest(
                sequence,
                tb1,
                requestIndex,
                createProduceLogResponse(tb1, Errors.OUT_OF_ORDER_SEQUENCE_EXCEPTION));
    }

    private long writerIdInRequest() {
        ProduceLogRequest request = (ProduceLogRequest) getRequest(tb1, 0);
        return getProduceLogRecords(request, tb1).batchIterator().next().writerId();
    }

    private IdempotenceManager startIdempotentSender(boolean recover) {
        sender.destroyResources();
        IdempotenceManager manager = createIdempotenceManager(true, recover);
        sender = setupWithIdempotenceState(manager);
        return manager;
    }

    private CompletableFuture<Exception> sendLogRecord(TableBucket bucket, int value)
            throws Exception {
        CompletableFuture<Exception> result = new CompletableFuture<>();
        appendToAccumulator(
                bucket, row(value, "a"), (tb, offset, rowResult, error) -> result.complete(error));
        sender.runOnce();
        return result;
    }

    private void appendToAccumulator(TableBucket tb, GenericRow row, WriteCallback writeCallback)
            throws Exception {
        bucketAssigner.setBucketId(tb.getBucket());
        accumulator.append(
                WriteRecord.forArrowAppend(
                        DATA1_TABLE_INFO, PhysicalTablePath.of(DATA1_TABLE_PATH), row, null),
                writeCallback,
                metadataUpdater.getCluster());
    }

    private TestTabletServerGateway node1Gateway() {
        return (TestTabletServerGateway)
                metadataUpdater.newTabletServerClientForNode(TestingMetadataUpdater.NODE1.id());
    }

    private TestTabletServerGateway gatewayFor(TableBucket tb) {
        return (TestTabletServerGateway)
                metadataUpdater.newTabletServerClientForNode(
                        metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb));
    }

    private ApiMessage getRequest(TableBucket tb, int index) {
        return gatewayFor(tb).getRequest(index);
    }

    private void finishRequest(TableBucket tb, int index, ApiMessage response) {
        gatewayFor(tb).response(index, response);
    }

    private void failRequest(TableBucket tb, int index, Throwable throwable) {
        gatewayFor(tb).failRequest(index, throwable);
    }

    private int pendingRequestSize(TableBucket tb) {
        return gatewayFor(tb).pendingRequestSize();
    }

    private void finishIdempotentProduceLogRequest(
            int batchSequence, TableBucket tb, int index, ProduceLogResponse response) {
        ProduceLogRequest request = (ProduceLogRequest) getRequest(tb, index);
        assertThat(getProduceLogRecords(request, tb).batchIterator().next().writerId())
                .isNotEqualTo(NO_WRITER_ID);
        assertBatchSequenceEquals(tb, request, batchSequence);
        finishRequest(tb, index, response);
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

    private Sender setupWithIdempotenceState(IdempotenceManager idempotenceManager) {
        return setupWithIdempotenceState(idempotenceManager, Integer.MAX_VALUE, MAX_REQUEST_SIZE);
    }

    private Sender setupWithIdempotenceState(
            IdempotenceManager idempotenceManager, int retries, int maxRequestSize) {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(TOTAL_MEMORY_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(BATCH_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(PAGE_SIZE));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF, Duration.ZERO);
        conf.set(ConfigOptions.CLIENT_WRITER_RETRY_BACKOFF_MAX, Duration.ZERO);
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
                maxRequestSize,
                ACKS_ALL,
                retries,
                metadataUpdater,
                idempotenceManager,
                writerMetricGroup,
                clock);
    }

    private IdempotenceManager createIdempotenceManager(
            boolean idempotenceEnabled, boolean recoverOutOfOrder) {
        return new IdempotenceManager(
                idempotenceEnabled,
                MAX_INFLIGHT_REQUEST_PER_BUCKET,
                metadataUpdater.newRandomTabletServerClient(),
                metadataUpdater,
                recoverOutOfOrder);
    }

    private static void assertBatchSequenceEquals(
            TableBucket tb, ProduceLogRequest request, int expectedBatchSequence) {
        assertThat(getProduceLogRecords(request, tb).batchIterator().next().batchSequence())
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
