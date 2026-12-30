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
import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory;
import org.apache.fluss.flink.tiering.TestingLakeTieringFactory.TestingLakeWriter;
import org.apache.fluss.flink.tiering.TestingWriteResult;
import org.apache.fluss.flink.tiering.source.metrics.TieringMetrics;
import org.apache.fluss.flink.tiering.source.split.FlinkTieringSplit;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.lake.values.TestingValuesLakeStorage;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.tiering.source.DeletionVectorTestUtils.bitmap;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

/** Tests for {@link TieringSplitReader} with tables with deletion vectors. */
class TieringSplitReaderDeletionVectorTest extends FlinkTestBase {

    private final TestingDeletionVectorsAdmin deletionVectorsAdmin =
            new TestingDeletionVectorsAdmin();
    private final TestingLakeTieringFactory factory = new TestingLakeTieringFactory();
    // read when a split starts, so a test can still change it
    private final Configuration conf = FLUSS_CLUSTER_EXTENSION.getClientConfig();
    private Connection connection;
    private TieringSplitReader<TestingWriteResult> reader;

    @BeforeEach
    void openReader() {
        connection = newConnection();
        reader =
                new TieringSplitReader<>(
                        connection,
                        factory,
                        Thread.currentThread().getContextClassLoader(),
                        Duration.ofMillis(100),
                        new TieringMetrics(
                                InternalSourceReaderMetricGroup.mock(
                                        new MetricListener().getMetricGroup())),
                        null,
                        new TestingValuesLakeStorage());
    }

    @AfterEach
    void closeReader() throws Exception {
        reader.close();
        connection.close();
    }

    @Test
    void testTierSplitThroughDeletionVectors() throws Exception {
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        // 0 +I k1, 1 +I k2, tiered on snapshot 5; then 2 -U k1, 3 +U k1, 4 -U k1, 5 +U k1
        upsert(row(1, "a"), row(2, "b"));
        upsert(row(1, "c"), row(1, "d"));
        // the deletion vectors end past the split's planned end, and mask the version at 3
        deletionVectorsAdmin
                .response(bucket)
                .complete(
                        new DeletionVectors(
                                5, 2, 6, bitmap(3L), Collections.singletonMap("f1", bitmap(0L))));
        addSplits(split(bucket, 2, 4, 5));

        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).isNull();
        assertThat(result.logEndOffset()).isEqualTo(6);
        assertThat(result.baseLakeSnapshotId()).isEqualTo(5L);
        TestingLakeWriter writer = onlyWriter();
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
                                defaultTablePath,
                                bucket.getTableId()));
        assertThat(context.writerMemoryPool()).isNotNull();
    }

    @Test
    void testTierNewPartitionOfTieredTable() throws Exception {
        long tableId =
                createDeletionVectorTable(
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column("name", DataTypes.STRING())
                                                .primaryKey("id", "name")
                                                .build())
                                .partitionedBy("name")
                                .distributedBy(1, "id")
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1),
                        null);
        createPartitions(
                FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                defaultTablePath,
                Collections.singletonList("p1"));
        PartitionInfo partition = admin.listPartitionInfos(defaultTablePath).get().get(0);
        deletionVectorsAdmin.partitions.add(partition);
        TableBucket bucket = new TableBucket(tableId, partition.getPartitionId(), 0);
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
        upsert(row(1, "p1"), row(2, "p1"));
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(5, 0, 2, null, Collections.emptyMap()));
        addSplits(
                new TieringLogSplit(
                        defaultTablePath, bucket, "p1", EARLIEST_OFFSET, 2, 1, false, 0, 0L, 5));

        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).isNull();
        assertThat(result.partitionName()).isEqualTo("p1");
        TestingLakeWriter writer = onlyWriter();
        assertThat(writer.getWrittenRecords()).containsExactly("0+I", "1+I");
        // the table's snapshot, though the partition has no rows in it
        assertThat(writer.getInitContext().baseSnapshotId()).isEqualTo(5L);
    }

    @Test
    void testTierSplitsOneAtATime() throws Exception {
        long tableId = createDeletionVectorTable(3);
        // enough rows to put one in every bucket
        InternalRow[] rows = new InternalRow[30];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = row(i, "a");
        }
        upsert(rows);
        addSplits(
                split(new TableBucket(tableId, 0), 0, 1, -1),
                split(new TableBucket(tableId, 1), 0, 1, -1),
                split(new TableBucket(tableId, 2), 0, 1, -1));
        waitForRequests(1);
        for (int i = 0; i < 3; i++) {
            assertThat(fetch()).isEmpty();
        }
        assertThat(deletionVectorsAdmin.requests).hasSize(1);

        // deletion vectors ending where the split starts leave nothing to tier
        finishSplit(0, 0);
        // a split without records before and after one with a record
        finishSplit(1, 1);
        finishSplit(2, 0);
        assertThat(deletionVectorsAdmin.requests)
                .extracting(request -> request.bucket)
                .hasSize(3)
                .doesNotHaveDuplicates();
        assertThat(onlyWriter().getWrittenRecords()).containsExactly("0+I");
    }

    /**
     * Finishes the split requested as the {@code index}-th, whose deletion vectors end at an
     * offset.
     */
    private void finishSplit(int index, long logEndOffset) {
        // the splits of a table start in no particular order
        waitForRequests(index + 1);
        TableBucket bucket = deletionVectorsAdmin.requests.get(index).bucket;
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, logEndOffset, null, Collections.emptyMap()));
        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).isNull();
        assertThat(result.tableBucket()).isEqualTo(bucket);
        assertThat(result.logEndOffset()).isEqualTo(logEndOffset == 0 ? -1 : logEndOffset);
    }

    @Test
    void testFailedDeletionVectorsFetchFailsSplit() throws Exception {
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        deletionVectorsAdmin
                .response(bucket)
                .completeExceptionally(new DeletionVectorsNotReadyException("not ready"));
        addSplits(split(bucket, 0, 1, -1));

        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).contains("not ready");
        assertThat(result.writeResult()).isNull();
        assertThat(result.logEndOffset()).isEqualTo(-1);
        assertThat(factory.getCreatedLakeWriters()).isEmpty();
    }

    @Test
    void testUnansweredDeletionVectorsRequestFailsSplit() throws Exception {
        conf.set(ConfigOptions.CLIENT_REQUEST_TIMEOUT, Duration.ofMillis(200));
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        addSplits(split(bucket, 0, 1, -1));

        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).contains("did not answer within 200 ms");
        assertThat(result.writeResult()).isNull();
    }

    @Test
    void testLogScannerFailureFailsSplit() throws Exception {
        // creating the log scanner fails on the option
        String key = ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES.key();
        conf.setString(key, "invalid");
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, 1, null, Collections.emptyMap()));
        addSplits(split(bucket, 0, 1, -1));

        assertThat(fetchResult().failureReason()).contains(key);
    }

    @Test
    void testExpiredLogOfNewBucketFailsSplit() throws Exception {
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        upsert(row(1, "a"), row(2, "b"));
        FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).truncateFullyAndStartAt(2);
        upsert(row(3, "c"));
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, 3, null, Collections.emptyMap()));
        addSplits(split(bucket, EARLIEST_OFFSET, 3, -1));

        assertThat(fetchResult().failureReason()).contains("out of range");
        assertThat(factory.getCreatedLakeWriters()).isEmpty();
    }

    @Test
    void testLakeWriterFailureFailsSplit() throws Exception {
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        upsert(row(1, "a"));
        factory.setWriteFailure(new IOException("disk full"));
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, 1, null, Collections.emptyMap()));
        addSplits(split(bucket, 0, 1, -1));

        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).contains("disk full");
        assertThat(result.writeResult()).isNull();
        TestingLakeWriter writer = onlyWriter();
        assertThat(writer.isCompleted()).isFalse();
        assertThat(writer.isClosed()).isTrue();
    }

    @Test
    void testSplitIsNotCutShortByTieringMaxDuration() throws Exception {
        TableBucket bucket = new TableBucket(createDeletionVectorTable(1), 0);
        upsert(row(1, "a"), row(2, "b"));
        // deletion vectors ending past the records written so far keep the split open
        deletionVectorsAdmin
                .response(bucket)
                .complete(new DeletionVectors(-1, 0, 4, null, Collections.emptyMap()));
        addSplits(split(bucket, 0, 2, -1));
        waitUntil(
                () -> {
                    assertThat(fetch()).isEmpty();
                    return factory.getCreatedLakeWriters().size() == 1
                            && onlyWriter().getWrittenRecords().size() == 2;
                },
                Duration.ofMinutes(1),
                "The split's first records were not written.");

        // like a snapshot split, the split goes on past the time limit, to its end
        reader.handleTableReachTieringMaxDuration(bucket.getTableId());
        assertThat(fetch()).isEmpty();
        upsert(row(3, "c"), row(4, "d"));
        TableBucketWriteResult<TestingWriteResult> result = fetchResult();
        assertThat(result.failureReason()).isNull();
        assertThat(result.logEndOffset()).isEqualTo(4);
        TestingLakeWriter writer = onlyWriter();
        assertThat(writer.isCompleted()).isTrue();
        assertThat(writer.getWrittenRecords()).containsExactly("0+I", "1+I", "2+I", "3+I");
    }

    private long createDeletionVectorTable(int buckets) throws Exception {
        TableAssignment.Builder assignment = TableAssignment.builder();
        for (int bucket = 0; bucket < buckets; bucket++) {
            assignment.add(bucket, BucketAssignment.of(0));
        }
        long tableId =
                createDeletionVectorTable(
                        TableDescriptor.builder()
                                .schema(DEFAULT_PK_TABLE_SCHEMA)
                                .distributedBy(buckets, "id"),
                        assignment.build());
        for (int bucket = 0; bucket < buckets; bucket++) {
            FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(new TableBucket(tableId, bucket));
        }
        return tableId;
    }

    private long createDeletionVectorTable(
            TableDescriptor.Builder descriptor, @Nullable TableAssignment assignment) {
        // tables with deletion vectors cannot be created through the API yet
        return FLUSS_CLUSTER_EXTENSION
                .getMetadataManager()
                .createTable(
                        defaultTablePath,
                        FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                        descriptor
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION,
                                        KvValueLayout.TAGGED.version())
                                .build(),
                        assignment,
                        false);
    }

    /** Upserts the rows in one batch, whose changes take consecutive offsets. */
    private void upsert(InternalRow... rows) throws Exception {
        writeRows(conn, defaultTablePath, Arrays.asList(rows), false);
    }

    /** Returns a connection to the cluster whose admin serves the test's deletion vectors. */
    private Connection newConnection() {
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

    /** Returns the split of {@code bucket}, as the only split of its bucket in the round. */
    private TieringLogSplit split(
            TableBucket bucket, long startingOffset, long stoppingOffset, long baseLakeSnapshotId) {
        return new TieringLogSplit(
                defaultTablePath,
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

    private void addSplits(TieringLogSplit... splits) {
        List<FlinkTieringSplit> flinkSplits = new ArrayList<>();
        for (TieringLogSplit split : splits) {
            flinkSplits.add(new FlinkTieringSplit(split));
        }
        reader.handleSplitsChanges(new SplitsAddition<>(flinkSplits));
    }

    /** Fetches until the reader has requested the deletion vectors of {@code count} buckets. */
    private void waitForRequests(int count) {
        waitUntil(
                () -> {
                    assertThat(fetch()).isEmpty();
                    return deletionVectorsAdmin.requests.size() >= count;
                },
                Duration.ofMinutes(1),
                "The reader did not request the deletion vectors.");
    }

    /** Fetches until a split finishes, and returns its result. */
    private TableBucketWriteResult<TestingWriteResult> fetchResult() {
        List<TableBucketWriteResult<TestingWriteResult>> results = new ArrayList<>();
        waitUntil(
                () -> {
                    results.addAll(fetch());
                    return !results.isEmpty();
                },
                Duration.ofMinutes(1),
                "No split finished.");
        assertThat(results).hasSize(1);
        return results.get(0);
    }

    private List<TableBucketWriteResult<TestingWriteResult>> fetch() throws IOException {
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

    private TestingLakeWriter onlyWriter() {
        assertThat(factory.getCreatedLakeWriters()).hasSize(1);
        return factory.getCreatedLakeWriters().get(0);
    }
}
