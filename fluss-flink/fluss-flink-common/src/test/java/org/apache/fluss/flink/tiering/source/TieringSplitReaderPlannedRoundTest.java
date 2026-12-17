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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.MultiTable;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.DeletionVectorsTooLargeException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.StaleSnapshotException;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory.TestingLakeWriter;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.ManualClock;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.apache.fluss.flink.tiering.source.PlannedRoundTest.answer;
import static org.apache.fluss.flink.tiering.source.PlannedRoundTest.bitmap;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/**
 * Tests for {@link TieringSplitReader} reading planned rounds through their leaders' answers, which
 * a {@link TestTabletServerGateway} serves as scripted by each test.
 */
class TieringSplitReaderPlannedRoundTest extends FlinkTestBase {

    private static final TableDescriptor ONE_BUCKET_PK_TABLE =
            TableDescriptor.builder()
                    .schema(DEFAULT_PK_TABLE_SCHEMA)
                    .distributedBy(1, "id")
                    .build();

    private final ManualClock clock = new ManualClock(0);
    private final TestTabletServerGateway leader =
            new TestTabletServerGateway(false, Collections.emptySet());

    /**
     * The round ends where its leader's answer ends, even past the end it was planned at. The
     * writer gets the versions live at that end and the deletes, without -U records.
     */
    @Test
    void testRoundIsReadThroughItsLeadersAnswer() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        // 0 +I k1, 1 -U k1, 2 +U k1, 3 +I k2, 4 -D k2, 5 +I k3
        upsert(tablePath, row(1, "a"), row(1, "b"), row(2, "c"));
        delete(tablePath, row(2, "c"));
        upsert(tablePath, row(3, "d"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            TieringLogSplit split = plannedRound(tablePath, tableId, 0, 3, -1);
            addSplits(reader, split);

            GetDeletionVectorsRequest request = nextRequest(reader);
            assertThat(request.getTableId()).isEqualTo(tableId);
            assertThat(request.getBucketId()).isZero();
            assertThat(request.getRequestedSnapshotId()).isEqualTo(-1L);
            assertThat(request.hasPartitionId()).isFalse();
            leader.response(0, answer(-1, 0, 6, 0L, 3L));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(6);
            TestingLakeWriter writer = onlyWriter(factory);
            assertThat(writer.isCompleted()).isTrue();
            assertThat(writer.getWrittenRecords()).containsExactly("2+U", "4-D", "5+I");
            // the writer of a table without deletion vectors gets no deletion vector context
            WriterInitContext context = writer.getInitContext();
            assertThat(context.baseSnapshotId()).isEqualTo(-1L);
            assertThat(context.positionIndexDir()).isNull();
            assertThat(context.writerMemoryPool()).isNull();
        }
    }

    /**
     * The writer of a table with deletion vectors gets the round's base, the position index
     * directory, the reader's memory pool and the answer's deletes, even when no record of the
     * round reaches it.
     */
    @Test
    void testWriterOfATableWithDeletionVectorsGetsTheDeletes() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_deletes");
        long tableId = createDeletionVectorTable(tablePath);
        // 0 +I k1, 1 +I k2, tiered on snapshot 5; then 2 -U k1, 3 +U k1, 4 -U k1, 5 +U k1
        upsert(tablePath, row(1, "a"), row(2, "b"));
        upsert(tablePath, row(1, "c"), row(1, "d"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 2, 6, 5));
            nextRequest(reader);
            GetDeletionVectorsResponse answer = answer(5, 2, 6, 3L);
            answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(0L));
            leader.response(0, answer);

            assertThat(fetchResult(reader).failureReason()).isNull();
            TestingLakeWriter writer = onlyWriter(factory);
            assertThat(writer.getWrittenRecords()).containsExactly("5+U");
            assertThat(writer.getPositionDeletes())
                    .containsExactly(entry("f1", Collections.singletonList(0L)));
            WriterInitContext context = writer.getInitContext();
            assertThat(context.baseSnapshotId()).isEqualTo(5L);
            assertThat(context.positionIndexDir())
                    .isEqualTo(
                            FlussPaths.remoteLakeTableSnapshotDir(
                                    FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                    tablePath,
                                    tableId));
            assertThat(context.writerMemoryPool()).isNotNull();

            // a round whose records are all masked still writes its deletes
            addSplits(reader, plannedRound(tablePath, tableId, 4, 6, 6));
            nextRequest(reader);
            answer = answer(6, 4, 6, 5L);
            answer.addLakeDvEntry().setFilePath("f2").setDeletedPositionsBitmap(bitmap(1L, 2L));
            leader.response(0, answer);

            assertThat(fetchResult(reader).failureReason()).isNull();
            TestingLakeWriter deletesOnly = factory.getCreatedLakeWriters().get(1);
            assertThat(deletesOnly.isCompleted()).isTrue();
            assertThat(deletesOnly.getWrittenRecords()).isEmpty();
            assertThat(deletesOnly.getPositionDeletes())
                    .containsExactly(entry("f2", Arrays.asList(1L, 2L)));
            assertThat(deletesOnly.getInitContext().writerMemoryPool())
                    .isSameAs(context.writerMemoryPool());
        }
    }

    /**
     * Deletes for a round without a base fail the round instead of being dropped: neither the empty
     * lake (snapshot -1) nor a snapshot that holds no rows of the bucket yet (5) has rows to
     * delete.
     */
    @ParameterizedTest
    @ValueSource(longs = {-1, 5})
    void testDeletesOfARoundWithoutABaseFailTheRound(long snapshotId) throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_without_base");
        long tableId = createDeletionVectorTable(tablePath);
        upsert(tablePath, row(1, "a"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            // from offset 0, a round has no base, whatever its snapshot
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, snapshotId));
            nextRequest(reader);
            GetDeletionVectorsResponse answer = answer(snapshotId, 0, 1);
            answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(0L));
            leader.response(0, answer);

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("which has no rows of the bucket");
            assertThat(result.logEndOffset()).isEqualTo(-1);
            assertThat(result.writeResult()).isNull();
            assertThat(factory.getCreatedLakeWriters()).isEmpty();
        }
    }

    /**
     * If an answer doesn't match the round, the round is read again from its start with a new
     * answer, and nothing from the earlier attempt is completed. A persistent mismatch fails the
     * round.
     */
    @Test
    void testRoundIsReadAgainOnAMismatch() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_mismatch");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        // 0 +I k1, 1 -U k1, 2 +U k1
        upsert(tablePath, row(1, "a"), row(1, "b"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 3, -1));
            // the answers: first masks the -U, then is for another snapshot, then matches the round
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 3, 1L));
            nextRequest(reader);
            leader.response(0, answer(4, 0, 3));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 3, 0L));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(3);
            List<TestingLakeWriter> writers = factory.getCreatedLakeWriters();
            // the first attempt wrote k1's first version before the masked -U
            assertThat(writers).hasSize(2);
            assertThat(writers.get(0).isCompleted()).isFalse();
            assertThat(writers.get(0).isClosed()).isTrue();
            assertThat(writers.get(1).getWrittenRecords()).containsExactly("2+U");
            assertThat(writers.get(1).isCompleted()).isTrue();

            addSplits(reader, plannedRound(tablePath, tableId, 0, 3, -1));
            for (int attempt = 0; attempt < TieringSplitReader.MAX_ROUND_ATTEMPTS; attempt++) {
                nextRequest(reader);
                leader.response(0, answer(-1, 0, 3, 1L));
            }
            result = fetchResult(reader);
            assertThat(result.failureReason())
                    .contains("did not match its leader's deletion vectors in 3 attempts")
                    .contains("masks offset 1, a -U record");
            assertThat(result.logEndOffset()).isEqualTo(-1);
        }
    }

    /**
     * If a lake writer gets two live rows for one key, as when the mask missed a version, the round
     * is read again like a mismatch, and fails if that persists.
     */
    @Test
    void testDuplicateKeyInTheWriterReadsTheRoundAgain() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_duplicate_key");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        TestingLakeTieringFactory factory =
                new TestingLakeTieringFactory(
                        null, new DuplicatePrimaryKeyException("key 1 came twice"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            for (int attempt = 0; attempt < TieringSplitReader.MAX_ROUND_ATTEMPTS; attempt++) {
                nextRequest(reader);
                leader.response(0, answer(-1, 0, 1));
            }

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason())
                    .contains("did not match its leader's deletion vectors in 3 attempts")
                    .contains("key 1 came twice");
            assertThat(factory.getCreatedLakeWriters())
                    .hasSize(TieringSplitReader.MAX_ROUND_ATTEMPTS)
                    .allSatisfy(writer -> assertThat(writer.isClosed()).isTrue());
        }
    }

    /**
     * A round's own failure, such as a leader past the round's snapshot or a writer that can't
     * complete, fails only its table's round, and the reader moves on to the next table.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFailedRoundFailsOnlyItsTable(boolean failedAnswer) throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_failed");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        TablePath nextPath = tableNames.tablePath(DEFAULT_DB, "next_table");
        long nextTableId = createTable(nextPath, ONE_BUCKET_PK_TABLE);
        TestingLakeTieringFactory factory =
                new TestingLakeTieringFactory(
                        null, failedAnswer ? null : new IOException("cannot complete"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            addSplits(
                    reader,
                    new TieringLogSplit(
                            nextPath, new TableBucket(nextTableId, 0), null, 0, 0, 1, 0, 0L));
            nextRequest(reader);
            if (failedAnswer) {
                leader.failRequest(0, new StaleSnapshotException("snapshot 3 is newer"));
            } else {
                leader.response(0, answer(-1, 0, 1));
            }

            TableBucketWriteResult<TestingWriteResult> failed = fetchResult(reader);
            assertThat(failed.tableBucket()).isEqualTo(new TableBucket(tableId, 0));
            assertThat(failed.failureReason())
                    .contains(failedAnswer ? "snapshot 3 is newer" : "cannot complete");
            assertThat(failed.logEndOffset()).isEqualTo(-1);

            TableBucketWriteResult<TestingWriteResult> next = fetchResult(reader);
            assertThat(next.tableBucket()).isEqualTo(new TableBucket(nextTableId, 0));
            assertThat(next.failureReason()).isNull();
        }
    }

    /**
     * A fetch that fails for now, for example because the leader moved, is retried after a growing
     * backoff, not in a loop.
     */
    @Test
    void testFetchFailingForNowIsFetchedAgainAfterABackoff() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_fetched_again");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            leader.failRequest(0, new NotLeaderOrFollowerException("moved"));
            for (int i = 0; i < 3; i++) {
                assertThat(fetch(reader)).isEmpty();
            }
            assertThat(leader.pendingRequestSize()).isZero();

            // the backoff is 200 ms, then 400 ms, each with up to 20% jitter: past the first
            clock.advanceTime(Duration.ofMillis(240));
            nextRequest(reader);
            leader.failRequest(0, new NotLeaderOrFollowerException("moved again"));
            fetch(reader);
            // still before the second, which is at least 320 ms
            clock.advanceTime(Duration.ofMillis(319));
            assertThat(fetch(reader)).isEmpty();
            assertThat(leader.pendingRequestSize()).isZero();

            // past the second, which is at most 480 ms
            clock.advanceTime(Duration.ofMillis(161));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 1));
            assertThat(fetchResult(reader).logEndOffset()).isEqualTo(1);
        }
    }

    /**
     * Past the time limit, a round that makes no progress for the stall timeout ends without
     * writing. A round whose answer arrives is still written up to its end, because its mask only
     * holds there.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRoundPastTheTimeLimit(boolean answered) throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_past_time_limit");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"), row(2, "b"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            reader.handleTableReachTieringMaxDuration(tableId);
            assertThat(fetch(reader)).isEmpty();

            if (answered) {
                // planned at 1, the round ends at 2, where its answer ends
                leader.response(0, answer(-1, 0, 2));
                TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
                assertThat(result.logEndOffset()).isEqualTo(2);
                assertThat(onlyWriter(factory).getWrittenRecords()).containsExactly("0+I", "1+I");
            } else {
                clock.advanceTime(Duration.ofMillis(TieringSplitReader.STALLED_ROUND_TIMEOUT_MS));
                TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
                assertThat(result.logEndOffset()).isEqualTo(-1);
                assertThat(result.failureReason()).isNull();
                assertThat(factory.getCreatedLakeWriters()).isEmpty();
            }
        }
    }

    /**
     * A round waits to fetch its answer while the most its mask may take doesn't fit next to the
     * answers already held. One answer always fits.
     */
    @Test
    void testAnswersThatDoNotFitWaitForTheRoundsBeforeThem() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_memory");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        upsert(
                tablePath,
                row(1, "a"),
                row(2, "b"),
                row(3, "c"),
                row(4, "d"),
                row(5, "e"),
                row(6, "f"),
                row(7, "g"),
                row(8, "h"));
        Map<Integer, Long> ends =
                admin.listOffsets(tablePath, Arrays.asList(0, 1), new OffsetSpec.LatestSpec())
                        .all()
                        .get();
        assertThat(ends.values()).allSatisfy(end -> assertThat(end).isPositive());
        // planned while the logs seemed to end far away, so each mask may take more than half
        long plannedEnd = 1L << 40;
        assertThat(PlannedRound.maxMaskBytes(plannedRound(tablePath, tableId, 0, plannedEnd, -1)))
                .isGreaterThan(TieringSplitReader.DELETION_VECTORS_MEMORY_BYTES / 2);
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            List<TieringLogSplit> rounds = new ArrayList<>();
            for (int bucket = 0; bucket < 2; bucket++) {
                rounds.add(
                        TieringLogSplit.plannedRound(
                                        tablePath,
                                        new TableBucket(tableId, bucket),
                                        null,
                                        0,
                                        plannedEnd,
                                        -1)
                                .copy(2, bucket, 0L));
            }
            addSplits(reader, rounds.toArray(new TieringLogSplit[0]));
            GetDeletionVectorsRequest first = nextRequest(reader);
            assertThat(fetch(reader)).isEmpty();
            assertThat(leader.pendingRequestSize()).isEqualTo(1);
            leader.response(0, answer(-1, 0, ends.get(first.getBucketId())));
            assertThat(fetchResult(reader).tableBucket().getBucket())
                    .isEqualTo(first.getBucketId());

            GetDeletionVectorsRequest second = nextRequest(reader);
            assertThat(second.getBucketId()).isNotEqualTo(first.getBucketId());
            leader.response(0, answer(-1, 0, ends.get(second.getBucketId())));
            assertThat(fetchResult(reader).logEndOffset())
                    .isEqualTo(ends.get(second.getBucketId()));
        }
    }

    /**
     * A round whose fetch finds its partition gone ends without writing once the partition is
     * confirmed dropped, and its bucket keeps its offset.
     */
    @Test
    void testRoundOfADroppedPartitionEndsWithoutWriting() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_dropped_partition");
        long tableId = createPartitionedTable(tablePath);
        long partitionId = createPartition(tablePath, "p1");
        upsert(tablePath, row(1, "p1"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            TableBucket bucket = new TableBucket(tableId, partitionId, 0);
            addSplits(reader, plannedRound(tablePath, bucket, "p1", 0, 1, -1));
            GetDeletionVectorsRequest request = nextRequest(reader);
            assertThat(request.getPartitionId()).isEqualTo(partitionId);
            admin.dropPartition(tablePath, partition("p1"), false).get();

            // fetched again while the reader's metadata still has the partition
            List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
            waitUntil(
                    () -> {
                        if (leader.pendingRequestSize() > 0) {
                            leader.failRequest(0, new PartitionNotExistException("p1 is gone"));
                        }
                        results.addAll(fetch(reader));
                        clock.advanceTime(Duration.ofSeconds(5));
                        return !results.isEmpty();
                    },
                    Duration.ofMinutes(1),
                    "The round of the dropped partition did not end.");
            assertThat(results).hasSize(1);
            TableBucketWriteResult<TestingWriteResult> result = results.get(0);
            assertThat(result.tableBucket()).isEqualTo(bucket);
            assertThat(result.logEndOffset()).isEqualTo(-1);
            assertThat(result.failureReason()).isNull();
        }
    }

    /**
     * A batch of deletes of absent keys takes an offset but writes no record. The round reads past
     * it as the scanner consumes it.
     */
    @Test
    void testRoundOverOffsetsWithoutRecordsCompletes() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_empty_batch");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        delete(tablePath, row(9, "absent"));
        upsert(tablePath, row(2, "b"));
        long end = latestOffset(tablePath);
        assertThat(end).isEqualTo(3);
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, end, -1));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, end));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(end);
            assertThat(onlyWriter(factory).getWrittenRecords()).containsExactly("0+I", "2+I");
        }
    }

    /**
     * A round whose log can't be read, for example because it expired before it was tiered, fails
     * its table's round. The leader answers a fetch of offsets its log doesn't hold with an
     * out-of-range error.
     */
    @Test
    void testUnreadableLogFailsTheRound() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_unreadable_log");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            addSplits(reader, plannedRound(tablePath, tableId, 100, 110, -1));
            nextRequest(reader);
            leader.response(0, answer(-1, 100, 110));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("Failed to read the log of");
            assertThat(result.logEndOffset()).isEqualTo(-1);
        }
    }

    /**
     * A round read again reads from its start. A fetch that the first attempt left in line, already
     * past a batch without records, must not count as the next attempt's progress. Otherwise the
     * round would end at its end with nothing written.
     */
    @Test
    void testRoundReadAgainDoesNotCountTheFirstAttemptsFetch() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_left_fetch");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        // 0 +I k1, 1 a batch without records, 2 +I k2
        upsert(tablePath, row(1, "a"));
        delete(tablePath, row(9, "absent"));
        upsert(tablePath, row(2, "b"));
        assertThat(latestOffset(tablePath)).isEqualTo(3);
        Configuration conf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        // one record per poll, so the first attempt ends with its fetch still in line
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = ConnectionFactory.createConnection(conf);
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 3, -1));
            // the first answer masks the offset without a record: a mismatch found at the end
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 3, 1L));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 3));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.logEndOffset()).isEqualTo(3);
            List<TestingLakeWriter> writers = factory.getCreatedLakeWriters();
            assertThat(writers).hasSize(2);
            assertThat(writers.get(1).getWrittenRecords()).containsExactly("0+I", "2+I");
        }
    }

    /**
     * While a fetch that found its partition missing waits for its backoff, the reader doesn't ask
     * the coordinator whether the partition was dropped on every poll; it asks once the backoff is
     * over.
     */
    @Test
    void testDroppedPartitionIsCheckedOnceTheBackoffIsOver() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_partition_check");
        long tableId = createPartitionedTable(tablePath);
        long partitionId = createPartition(tablePath, "p1");
        upsert(tablePath, row(1, "p1"));
        AtomicInteger listings = new AtomicInteger();
        try (Connection real = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(
                                countingPartitionListings(real, listings),
                                new TestingLakeTieringFactory())) {
            TableBucket bucket = new TableBucket(tableId, partitionId, 0);
            addSplits(reader, plannedRound(tablePath, bucket, "p1", 0, 1, -1));
            nextRequest(reader);
            leader.failRequest(0, new PartitionNotExistException("the leader lags p1"));
            fetch(reader);
            int before = listings.get();
            for (int i = 0; i < 10; i++) {
                assertThat(fetch(reader)).isEmpty();
            }
            assertThat(listings.get()).isEqualTo(before);

            // past the backoff; the partition exists, so the answer is fetched again
            clock.advanceTime(Duration.ofSeconds(5));
            nextRequest(reader);
            assertThat(listings.get()).isEqualTo(before + 1);
            leader.response(0, answer(-1, 0, 1));
            assertThat(fetchResult(reader).logEndOffset()).isEqualTo(1);
        }
    }

    /** A round of a partition is read to its end through its own subscription. */
    @Test
    void testRoundOfAPartitionIsReadToItsEnd() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_partition");
        long tableId = createPartitionedTable(tablePath);
        long partitionId = createPartition(tablePath, "p1");
        // 0 +I, 1 -U, 2 +U
        upsert(tablePath, row(1, "p1"), row(1, "p1"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            TableBucket bucket = new TableBucket(tableId, partitionId, 0);
            addSplits(reader, plannedRound(tablePath, bucket, "p1", 0, 3, -1));
            GetDeletionVectorsRequest request = nextRequest(reader);
            assertThat(request.getPartitionId()).isEqualTo(partitionId);
            leader.response(0, answer(-1, 0, 3, 0L));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.tableBucket()).isEqualTo(bucket);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(3);
            assertThat(onlyWriter(factory).getWrittenRecords()).containsExactly("2+U");
        }
    }

    /** A round whose answer ends at its start tiers nothing and creates no writer. */
    @Test
    void testAnswerEndingAtItsStartTiersNothing() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_answered_empty");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 1, 2, -1));
            nextRequest(reader);
            leader.response(0, answer(-1, 1, 1));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.writeResult()).isNull();
            assertThat(factory.getCreatedLakeWriters()).isEmpty();
        }
    }

    /**
     * A writer that can't take the round's deletes, as for a data file the base doesn't have, fails
     * the round.
     */
    @Test
    void testDeletesTheWriterCannotTakeFailTheRound() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_bad_deletes");
        long tableId = createDeletionVectorTable(tablePath);
        // 0 +I k1, 1 +I k2, tiered on snapshot 5; then 2 -U k1, 3 +U k1
        upsert(tablePath, row(1, "a"), row(2, "b"));
        upsert(tablePath, row(1, "c"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        factory.setPositionDeletesFailure(
                new TableNoLongerTierableException("snapshot 5 has no data file f1"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 2, 4, 5));
            nextRequest(reader);
            GetDeletionVectorsResponse answer = answer(5, 2, 4);
            answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(0L));
            leader.response(0, answer);

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("snapshot 5 has no data file f1");
            assertThat(result.logEndOffset()).isEqualTo(-1);
            assertThat(onlyWriter(factory).isClosed()).isTrue();
        }
    }

    /** A writer that fails while the round is read fails the round. */
    @Test
    void testWriterFailingWhileReadingFailsTheRound() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_write_fails");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        factory.setWriteFailure(new IOException("disk full"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 1));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("disk full");
            assertThat(result.logEndOffset()).isEqualTo(-1);
            assertThat(onlyWriter(factory).isClosed()).isTrue();
        }
    }

    /** A leader that isn't ready yet is asked again after a backoff, without failing the round. */
    @Test
    void testLeaderNotReadyIsAskedAgain() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_not_ready");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            leader.failRequest(0, new DeletionVectorsNotReadyException("rebuilding"));
            assertThat(fetch(reader)).isEmpty();
            // past the backoff
            clock.advanceTime(Duration.ofSeconds(5));
            nextRequest(reader);
            leader.response(0, answer(-1, 0, 1));
            assertThat(fetchResult(reader).failureReason()).isNull();
        }
    }

    /** An answer too large to serve fails the round instead of being asked for again. */
    @Test
    void testAnswerTooLargeFailsTheRound() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_too_large");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(connection, new TestingLakeTieringFactory())) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            leader.failRequest(0, new DeletionVectorsTooLargeException("the answer is too large"));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("the answer is too large");
            assertThat(leader.pendingRequestSize()).isZero();
        }
    }

    /** A fetcher that throws instead of returning a future fails the round. */
    @Test
    void testFetcherThrowingFailsTheRound() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_fetcher_throws");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader =
                        newReader(
                                connection,
                                new TestingLakeTieringFactory(),
                                (path, request) -> {
                                    throw new IllegalStateException("no gateway");
                                })) {
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("no gateway");
            assertThat(result.logEndOffset()).isEqualTo(-1);
        }
    }

    /** Closing the reader while a round's answer is being fetched doesn't wait for the answer. */
    @Test
    void testClosingWhileAnAnswerIsFetched() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "planned_round_closed");
        long tableId = createTable(tablePath, ONE_BUCKET_PK_TABLE);
        upsert(tablePath, row(1, "a"));
        try (Connection connection = newConnection()) {
            TieringSplitReader<TestingWriteResult> reader =
                    newReader(connection, new TestingLakeTieringFactory());
            addSplits(reader, plannedRound(tablePath, tableId, 0, 1, -1));
            nextRequest(reader);
            reader.close();
            assertThat(leader.pendingRequestSize()).isEqualTo(1);
            // an answer arriving after the close finds nothing to do
            leader.response(0, answer(-1, 0, 1));
        }
    }

    private long createDeletionVectorTable(TablePath tablePath) throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DEFAULT_PK_TABLE_SCHEMA)
                        .distributedBy(1, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build();
        // tables with deletion vectors cannot be created through the API yet
        long tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTable(
                                tablePath,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                descriptor,
                                TableAssignment.builder().add(0, BucketAssignment.of(0)).build(),
                                false);
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(tableId, 0));
        return tableId;
    }

    /** Upserts the rows in one batch, whose changes take consecutive offsets. */
    private static void upsert(TablePath tablePath, InternalRow... rows) throws Exception {
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            for (InternalRow row : rows) {
                writer.upsert(row);
            }
            writer.flush();
        }
    }

    private static void delete(TablePath tablePath, InternalRow row) throws Exception {
        try (Table table = conn.getTable(tablePath)) {
            table.newUpsert().createWriter().delete(row).get();
        }
    }

    private static long latestOffset(TablePath tablePath) throws Exception {
        return admin.listOffsets(
                        tablePath, Collections.singletonList(0), new OffsetSpec.LatestSpec())
                .all()
                .get()
                .get(0);
    }

    private static Connection newConnection() {
        return ConnectionFactory.createConnection(FLUSS_CLUSTER_EXTENSION.getClientConfig());
    }

    private TieringSplitReader<TestingWriteResult> newReader(
            Connection connection, TestingLakeTieringFactory factory) {
        return newReader(
                connection, factory, (tablePath, request) -> leader.getDeletionVectors(request));
    }

    private TieringSplitReader<TestingWriteResult> newReader(
            Connection connection,
            TestingLakeTieringFactory factory,
            BiFunction<
                            TablePath,
                            GetDeletionVectorsRequest,
                            CompletableFuture<GetDeletionVectorsResponse>>
                    fetcher) {
        return new TieringSplitReader<>(
                connection,
                factory,
                Thread.currentThread().getContextClassLoader(),
                Duration.ofMillis(100),
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(
                                new MetricListener().getMetricGroup())),
                null,
                clock,
                fetcher);
    }

    private long createPartitionedTable(TablePath tablePath) throws Exception {
        return createTable(
                tablePath,
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("p", DataTypes.STRING())
                                        .primaryKey("id", "p")
                                        .build())
                        .distributedBy(1, "id")
                        .partitionedBy("p")
                        .build());
    }

    /** Creates partition {@code p} of the table and returns its id. */
    private static long createPartition(TablePath tablePath, String p) throws Exception {
        admin.createPartition(tablePath, partition(p), false).get();
        return admin.listPartitionInfos(tablePath).get().stream()
                .filter(info -> info.getPartitionName().equals(p))
                .findFirst()
                .get()
                .getPartitionId();
    }

    private static PartitionSpec partition(String p) {
        return new PartitionSpec(Collections.singletonMap("p", p));
    }

    /** Returns {@code real} with an admin that counts the listings of partitions. */
    private static Connection countingPartitionListings(Connection real, AtomicInteger listings) {
        Admin realAdmin = real.getAdmin();
        Admin counting =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
                            TablePath tablePath, boolean includeSystem) {
                        listings.incrementAndGet();
                        return realAdmin.listPartitionInfos(tablePath, includeSystem);
                    }
                };
        return new Connection() {
            @Override
            public Configuration getConfiguration() {
                return real.getConfiguration();
            }

            @Override
            public Admin getAdmin() {
                return counting;
            }

            @Override
            public Table getTable(TablePath tablePath) {
                return real.getTable(tablePath);
            }

            @Override
            public MultiTable getMultiTable() {
                return real.getMultiTable();
            }

            @Override
            public void close() {}
        };
    }

    private static TieringLogSplit plannedRound(
            TablePath tablePath, long tableId, long start, long end, long snapshotId) {
        return plannedRound(tablePath, new TableBucket(tableId, 0), null, start, end, snapshotId);
    }

    /** Returns the round of {@code bucket}, as the only split of its table's tiering round. */
    private static TieringLogSplit plannedRound(
            TablePath tablePath,
            TableBucket bucket,
            @Nullable String partitionName,
            long start,
            long end,
            long snapshotId) {
        return TieringLogSplit.plannedRound(
                        tablePath, bucket, partitionName, start, end, snapshotId)
                .copy(1, 0, 0L);
    }

    private static void addSplits(
            TieringSplitReader<TestingWriteResult> reader, TieringLogSplit... splits) {
        List<FlinkTieringSplit> flinkSplits = new ArrayList<>();
        for (TieringLogSplit split : splits) {
            flinkSplits.add(new FlinkTieringSplit(split));
        }
        reader.handleSplitsChanges(new SplitsAddition<>(flinkSplits));
    }

    /** Fetches until the reader asks the leader, and returns the request. */
    private GetDeletionVectorsRequest nextRequest(TieringSplitReader<TestingWriteResult> reader) {
        waitUntil(
                () -> {
                    if (leader.pendingRequestSize() == 0) {
                        assertThat(fetch(reader)).isEmpty();
                    }
                    return leader.pendingRequestSize() > 0;
                },
                Duration.ofMinutes(1),
                "The reader did not ask the leader for its deletion vectors.");
        return (GetDeletionVectorsRequest) leader.getRequest(0);
    }

    /** Fetches until a split finishes, and returns its result. */
    private static TableBucketWriteResult<TestingWriteResult> fetchResult(
            TieringSplitReader<TestingWriteResult> reader) {
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        waitUntil(
                () -> {
                    results.addAll(fetch(reader));
                    return !results.isEmpty();
                },
                Duration.ofMinutes(1),
                "No split finished.");
        assertThat(results).hasSize(1);
        return results.get(0);
    }

    private static List<TableBucketWriteResult<TestingWriteResult>> fetch(
            TieringSplitReader<TestingWriteResult> reader) throws IOException {
        RecordsWithSplitIds<TableBucketWriteResult<TestingWriteResult>> fetched = reader.fetch();
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        while (fetched.nextSplit() != null) {
            TableBucketWriteResult<TestingWriteResult> result = fetched.nextRecordFromSplit();
            if (result != null) {
                results.add(result);
            }
        }
        return results;
    }

    private static TestingLakeWriter onlyWriter(TestingLakeTieringFactory factory) {
        assertThat(factory.getCreatedLakeWriters()).hasSize(1);
        return factory.getCreatedLakeWriters().get(0);
    }
}
