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
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.table.MultiTable;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory.TestingLakeWriter;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.utils.FlussPaths;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.tiering.source.DeletionVectorSplitHandlerTest.bitmap;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link TieringSplitReader} with tables with deletion vectors. */
class TieringSplitReaderDeletionVectorTest extends FlinkTestBase {

    private final DeletionVectorsAdmin deletionVectorsAdmin = new DeletionVectorsAdmin();

    @Test
    void testTierSplitThroughDeletionVectors() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_split");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        // 0 +I k1, 1 +I k2, tiered on snapshot 5; then 2 -U k1, 3 +U k1, 4 -U k1, 5 +U k1
        upsert(tablePath, row(1, "a"), row(2, "b"));
        upsert(tablePath, row(1, "c"), row(1, "d"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, 2, 4, 5));
            waitForRequests(reader, 1);
            assertThat(deletionVectorsAdmin.requests).containsExactly(bucket);
            // the deletion vectors end past the split's planned end, and mask the version at 3
            deletionVectorsAdmin
                    .response(bucket)
                    .complete(
                            new DeletionVectors(
                                    5,
                                    2,
                                    6,
                                    bitmap(3L),
                                    Collections.singletonMap("f1", bitmap(0L))));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(6);
            TestingLakeWriter writer = onlyWriter(factory);
            assertThat(writer.isCompleted()).isTrue();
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
        }
    }

    @Test
    void testTierSplitsOneAtATime() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_splits_one_at_a_time");
        long tableId = createDeletionVectorTable(tablePath, 3);
        // enough rows to put one in every bucket
        InternalRow[] rows = new InternalRow[30];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = row(i, "a");
        }
        upsert(tablePath, rows);
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(
                    reader,
                    split(tablePath, new TableBucket(tableId, 0), 0, 1, -1),
                    split(tablePath, new TableBucket(tableId, 1), 0, 1, -1),
                    split(tablePath, new TableBucket(tableId, 2), 0, 1, -1));
            waitForRequests(reader, 1);
            for (int i = 0; i < 3; i++) {
                assertThat(fetch(reader)).isEmpty();
            }
            assertThat(deletionVectorsAdmin.requests).hasSize(1);

            // deletion vectors ending where the split starts leave nothing to tier
            finishSplit(reader, 0, 0);
            // a split without records before and after one with a record
            finishSplit(reader, 1, 1);
            finishSplit(reader, 2, 0);
            assertThat(deletionVectorsAdmin.requests).hasSize(3).doesNotHaveDuplicates();
            assertThat(onlyWriter(factory).getWrittenRecords()).containsExactly("0+I");
        }
    }

    /**
     * Finishes the split requested as the {@code index}-th, whose deletion vectors end at an
     * offset.
     */
    private void finishSplit(
            TieringSplitReader<TestingWriteResult> reader, int index, long logEndOffset) {
        // the splits of a table start in no particular order
        waitForRequests(reader, index + 1);
        TableBucket bucket = deletionVectorsAdmin.requests.get(index);
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, logEndOffset, null, Collections.emptyMap()));
        TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
        assertThat(result.failureReason()).isNull();
        assertThat(result.tableBucket()).isEqualTo(bucket);
        assertThat(result.logEndOffset()).isEqualTo(logEndOffset == 0 ? -1 : logEndOffset);
    }

    @Test
    void testFailedDeletionVectorsFetchFailsSplit() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_fetch_failed");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, 0, 1, -1));
            waitForRequests(reader, 1);
            deletionVectorsAdmin
                    .response(bucket)
                    .completeExceptionally(new DeletionVectorsNotReadyException("not ready"));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("not ready");
            assertThat(result.writeResult()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(-1);
            assertThat(factory.getCreatedLakeWriters()).isEmpty();
        }
    }

    @Test
    void testUnansweredDeletionVectorsRequestFailsSplit() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_request_unanswered");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection(Duration.ofMillis(200));
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, 0, 1, -1));
            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("did not answer within 200 ms");
            assertThat(result.writeResult()).isNull();
        }
    }

    @Test
    void testExpiredLogOfNewBucketFailsSplit() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_log_expired");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        upsert(tablePath, row(1, "a"), row(2, "b"));
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).truncateFullyAndStartAt(2);
        upsert(tablePath, row(3, "c"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, EARLIEST_OFFSET, 3, -1));
            deletionVectorsAdmin
                    .response(bucket)
                    .complete(new DeletionVectors(-1, 0, 3, null, Collections.emptyMap()));
            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("out of range");
            assertThat(factory.getCreatedLakeWriters()).isEmpty();
        }
    }

    @Test
    void testLakeWriterFailureFailsSplit() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_writer_failed");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        upsert(tablePath, row(1, "a"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        factory.setWriteFailure(new IOException("disk full"));
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, 0, 1, -1));
            waitForRequests(reader, 1);
            deletionVectorsAdmin
                    .response(bucket)
                    .complete(new DeletionVectors(-1, 0, 1, null, Collections.emptyMap()));

            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).contains("disk full");
            assertThat(result.writeResult()).isNull();
            TestingLakeWriter writer = onlyWriter(factory);
            assertThat(writer.isCompleted()).isFalse();
            assertThat(writer.isClosed()).isTrue();
        }
    }

    @Test
    void testSplitIsNotCutShortByTieringMaxDuration() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "dv_max_duration");
        long tableId = createDeletionVectorTable(tablePath, 1);
        TableBucket bucket = new TableBucket(tableId, 0);
        upsert(tablePath, row(1, "a"), row(2, "b"));
        TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
        try (Connection connection = newConnection();
                TieringSplitReader<TestingWriteResult> reader = newReader(connection, factory)) {
            addSplits(reader, split(tablePath, bucket, 0, 2, -1));
            waitForRequests(reader, 1);
            // deletion vectors ending past the records written so far keep the split open
            deletionVectorsAdmin
                    .response(bucket)
                    .complete(new DeletionVectors(-1, 0, 4, null, Collections.emptyMap()));
            waitUntil(
                    () -> {
                        assertThat(fetch(reader)).isEmpty();
                        return factory.getCreatedLakeWriters().size() == 1
                                && onlyWriter(factory).getWrittenRecords().size() == 2;
                    },
                    Duration.ofMinutes(1),
                    "The split's first records were not written.");

            // like a snapshot split, the split goes on past the time limit, to its end
            reader.handleTableReachTieringMaxDuration(tableId);
            assertThat(fetch(reader)).isEmpty();
            upsert(tablePath, row(3, "c"), row(4, "d"));
            TableBucketWriteResult<TestingWriteResult> result = fetchResult(reader);
            assertThat(result.failureReason()).isNull();
            assertThat(result.logEndOffset()).isEqualTo(4);
            TestingLakeWriter writer = onlyWriter(factory);
            assertThat(writer.isCompleted()).isTrue();
            assertThat(writer.getWrittenRecords()).containsExactly("0+I", "1+I", "2+I", "3+I");
        }
    }

    private static long createDeletionVectorTable(TablePath tablePath, int buckets)
            throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(DEFAULT_PK_TABLE_SCHEMA)
                        .distributedBy(buckets, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build();
        TableAssignment.Builder assignment = TableAssignment.builder();
        for (int bucket = 0; bucket < buckets; bucket++) {
            assignment.add(bucket, BucketAssignment.of(0));
        }
        // tables with deletion vectors cannot be created through the API yet
        long tableId =
                FLUSS_CLUSTER_EXTENSION
                        .getMetadataManager()
                        .createTable(
                                tablePath,
                                FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                                descriptor,
                                assignment.build(),
                                false);
        for (int bucket = 0; bucket < buckets; bucket++) {
            FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(tableId, bucket));
        }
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

    /** Returns a connection to the cluster whose admin serves the test's deletion vectors. */
    private Connection newConnection() {
        return newConnection(ConfigOptions.CLIENT_REQUEST_TIMEOUT.defaultValue());
    }

    private Connection newConnection(Duration requestTimeout) {
        Configuration conf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, requestTimeout);
        Connection cluster = ConnectionFactory.createConnection(conf);
        return new Connection() {
            @Override
            public Configuration getConfiguration() {
                return cluster.getConfiguration();
            }

            @Override
            public Admin getAdmin() {
                return deletionVectorsAdmin;
            }

            @Override
            public Table getTable(TablePath tablePath) {
                return cluster.getTable(tablePath);
            }

            @Override
            public MultiTable getMultiTable() {
                return cluster.getMultiTable();
            }

            @Override
            public void close() throws Exception {
                cluster.close();
            }
        };
    }

    private static TieringSplitReader<TestingWriteResult> newReader(
            Connection connection, TestingLakeTieringFactory factory) {
        return new TieringSplitReader<>(
                connection,
                factory,
                Thread.currentThread().getContextClassLoader(),
                Duration.ofMillis(100),
                new TieringMetrics(
                        InternalSourceReaderMetricGroup.mock(
                                new MetricListener().getMetricGroup())));
    }

    /** Returns the split of {@code bucket}, as the only split of its bucket in the round. */
    private static TieringLogSplit split(
            TablePath tablePath,
            TableBucket bucket,
            long startingOffset,
            long stoppingOffset,
            long baseLakeSnapshotId) {
        return new TieringLogSplit(
                tablePath,
                bucket,
                null,
                startingOffset,
                stoppingOffset,
                1,
                false,
                0,
                0L,
                baseLakeSnapshotId);
    }

    private static void addSplits(
            TieringSplitReader<TestingWriteResult> reader, TieringLogSplit... splits) {
        List<FlinkTieringSplit> flinkSplits = new ArrayList<>();
        for (TieringLogSplit split : splits) {
            flinkSplits.add(new FlinkTieringSplit(split));
        }
        reader.handleSplitsChanges(new SplitsAddition<>(flinkSplits));
    }

    /** Fetches until the reader has requested the deletion vectors of {@code count} buckets. */
    private void waitForRequests(TieringSplitReader<TestingWriteResult> reader, int count) {
        waitUntil(
                () -> {
                    assertThat(fetch(reader)).isEmpty();
                    return deletionVectorsAdmin.requests.size() >= count;
                },
                Duration.ofMinutes(1),
                "The reader did not request the deletion vectors.");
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

    /** An admin that serves deletion vectors the test completes, and records the requests. */
    private static final class DeletionVectorsAdmin extends TestAdminAdapter {

        private final Map<TableBucket, CompletableFuture<DeletionVectors>> responses =
                new HashMap<>();
        private final List<TableBucket> requests = new ArrayList<>();

        private CompletableFuture<DeletionVectors> response(TableBucket bucket) {
            return responses.computeIfAbsent(bucket, b -> new CompletableFuture<>());
        }

        @Override
        public CompletableFuture<DeletionVectors> getDeletionVectors(
                TablePath tablePath, TableBucket tableBucket, @Nullable Long snapshotId) {
            requests.add(tableBucket);
            return response(tableBucket);
        }
    }
}
