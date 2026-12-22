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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.client.admin.FlussAdmin;
import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.utils.TestingRpcClient;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.DeletionVectorsTooLargeException;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorSplitPlanner}. */
class DeletionVectorSplitPlannerTest {

    private static final TablePath TABLE_PATH = TablePath.of("db", "t");
    private static final Map<Long, String> NO_PARTITIONS = Collections.emptyMap();
    private static final byte[] DV_1 = {1};
    private static final byte[] DV_2 = {2};

    private final TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
    private final SnapshotLakeSource lakeSource = new SnapshotLakeSource();

    @Test
    void testPlanBucketsOnTheSnapshotOfTheirDeletionVectors() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        TableBucket bucket2 = new TableBucket(1L, 2);
        lakeSource.add(4L, 0, "old-0").add(4L, 1, "old-1");
        lakeSource.add(5L, 0, "new-0a").add(5L, 0, "new-0b").add(5L, 1, "new-1");
        lakeSource.add(5L, 2, "new-2");
        // the lake source's filters skip the file "pruned"
        Map<String, byte[]> lakeDeletionVectors = new HashMap<>();
        lakeDeletionVectors.put("new-0b", DV_1);
        lakeDeletionVectors.put("pruned", DV_2);
        admin.respond(bucket0, new DeletionVectors(5L, 10, 20, DV_2, lakeDeletionVectors));
        // the leader of bucket 1 is still on the previous snapshot
        admin.respond(bucket1, new DeletionVectors(4L, 7, 9, null, Collections.emptyMap()));
        // everything of bucket 2 is in the lake
        admin.respond(bucket2, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));

        assertThat(plan(bucket0, bucket1, bucket2))
                .containsExactly(
                        "0 new-0a null",
                        "0 new-0b [1]",
                        "0 log 10-20 [2]",
                        "1 old-1 null",
                        "1 log 7-9 null",
                        "2 new-2 null");
        assertThat(lakeSource.plannedSnapshots).containsExactly(5L, 4L);
        assertThat(admin.requests).containsExactly(bucket0, bucket1, bucket2);
    }

    @Test
    void testPlanBucketsWithoutRowsInLake() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        TableBucket bucket2 = new TableBucket(1L, 2);
        lakeSource.add(5L, 1, "f");
        admin.respond(bucket0, new DeletionVectors(-1L, 0, 6, DV_1, Collections.emptyMap()));
        admin.respond(bucket1, new DeletionVectors(5L, 0, 4, null, Collections.emptyMap()));
        admin.respond(bucket2, new DeletionVectors(-1L, 0, 0, null, Collections.emptyMap()));

        assertThat(plan(bucket0, bucket1, bucket2))
                .containsExactly("0 log 0-6 [1]", "1 log 0-4 null");
        assertThat(lakeSource.plannedSnapshots).isEmpty();
    }

    @Test
    void testPlanPartitionedTable() throws Exception {
        TableBucket bucketOfP1 = new TableBucket(1L, 11L, 0);
        TableBucket bucketOfP2 = new TableBucket(1L, 12L, 0);
        lakeSource.add(5L, 0, "f1", "a", "1").add(5L, 0, "f2", "a", "2").add(5L, 0, "f3", "b", "1");
        for (TableBucket bucket : Arrays.asList(bucketOfP1, bucketOfP2)) {
            admin.respond(bucket, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));
        }
        Map<Long, String> partitionNames = new HashMap<>();
        partitionNames.put(11L, "a$1");
        partitionNames.put(12L, "a$2");

        List<DeletionVectorSplit> splits =
                planner(Duration.ZERO, 100)
                        .plan(Arrays.asList(bucketOfP1, bucketOfP2), partitionNames);
        assertThat(splits)
                .extracting(DeletionVectorSplit::getTableBucket)
                .containsExactly(bucketOfP1, bucketOfP2);
        assertThat(describe(splits)).containsExactly("0 f1 null", "0 f2 null");
    }

    @Test
    void testRetryLeaderThatIsNotReady() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        DeletionVectors empty = new DeletionVectors(-1L, 0, 0, null, Collections.emptyMap());
        admin.fail(bucket0, new DeletionVectorsNotReadyException("not ready"));
        admin.respond(bucket0, empty);
        admin.respond(bucket1, empty);

        assertThat(
                        planner(Duration.ofMinutes(1), 100)
                                .plan(Arrays.asList(bucket0, bucket1), NO_PARTITIONS))
                .isEmpty();
        // only the bucket whose leader was not ready is retried
        assertThat(admin.requests).containsExactly(bucket0, bucket1, bucket0);
    }

    @Test
    void testFailToFetchDeletionVectors() {
        TableBucket bucket = new TableBucket(1L, 0);
        admin.fail(bucket, new DeletionVectorsNotReadyException("not ready"));
        assertThatThrownBy(() -> plan(bucket))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to fetch the deletion vectors of bucket " + bucket)
                .hasCauseInstanceOf(DeletionVectorsNotReadyException.class);

        admin.requests.clear();
        admin.fail(bucket, new DeletionVectorsTooLargeException("too large"));
        assertThatThrownBy(
                        () ->
                                planner(Duration.ofMinutes(1), 100)
                                        .plan(Collections.singletonList(bucket), NO_PARTITIONS))
                .isInstanceOf(IOException.class)
                .hasCauseInstanceOf(DeletionVectorsTooLargeException.class);
        assertThat(admin.requests).hasSize(1);
    }

    @Test
    void testLeaderDoesNotRespond() {
        TableBucket bucket = new TableBucket(1L, 0);
        admin.addResponse(bucket, new CompletableFuture<>());
        assertThatThrownBy(() -> plan(bucket))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("The leader of bucket " + bucket + " did not answer");
    }

    @Test
    void testLimitDeletionVectorsOfRead() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        DeletionVectors twoBytes =
                new DeletionVectors(5L, 1, 1, DV_1, Collections.singletonMap("f", DV_2));
        for (int i = 0; i < 2; i++) {
            admin.respond(bucket0, twoBytes);
            admin.respond(bucket1, twoBytes);
        }
        List<TableBucket> buckets = Arrays.asList(bucket0, bucket1);
        assertThat(planner(Duration.ZERO, 4).plan(buckets, NO_PARTITIONS)).isEmpty();
        assertThatThrownBy(() -> planner(Duration.ZERO, 3).plan(buckets, NO_PARTITIONS))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("take more than 3 bytes");
    }

    @Test
    void testStopFetchingAboveLimit() {
        List<TableBucket> buckets = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            TableBucket bucket = new TableBucket(1L, i);
            buckets.add(bucket);
            admin.respond(bucket, new DeletionVectors(5L, 1, 2, DV_1, Collections.emptyMap()));
        }
        assertThatThrownBy(() -> planner(Duration.ZERO, 3).plan(buckets, NO_PARTITIONS))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("take more than 3 bytes");
        assertThat(admin.requests).hasSizeLessThan(buckets.size());
    }

    @Test
    void testRejectLakeSplitWithoutFileName() {
        TableBucket bucket = new TableBucket(1L, 0);
        lakeSource.add(5L, new TestingLakeSplit(0, Collections.emptyList()));
        admin.respond(bucket, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));
        assertThatThrownBy(() -> plan(bucket))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must read one data file");
    }

    private List<String> plan(TableBucket... buckets) throws Exception {
        return describe(planner(Duration.ZERO, 100).plan(Arrays.asList(buckets), NO_PARTITIONS));
    }

    private DeletionVectorSplitPlanner planner(Duration retryTimeout, long maxBytes) {
        return new DeletionVectorSplitPlanner(
                admin, TABLE_PATH, lakeSource, retryTimeout, new MemorySize(maxBytes));
    }

    private static List<String> describe(List<DeletionVectorSplit> splits) {
        List<String> descriptions = new ArrayList<>();
        for (DeletionVectorSplit split : splits) {
            int bucket = split.getTableBucket().getBucket();
            if (split instanceof DeletionVectorLakeSplit) {
                DeletionVectorLakeSplit lakeSplit = (DeletionVectorLakeSplit) split;
                descriptions.add(
                        String.format(
                                "%d %s %s",
                                bucket,
                                lakeSplit.getLakeSplit().fileNames().get(0),
                                Arrays.toString(lakeSplit.getDeletionVector())));
            } else {
                DeletionVectorLogSplit logSplit = (DeletionVectorLogSplit) split;
                descriptions.add(
                        String.format(
                                "%d log %d-%d %s",
                                bucket,
                                logSplit.getStartOffset(),
                                logSplit.getEndOffset(),
                                Arrays.toString(logSplit.getDeletionVector())));
            }
        }
        return descriptions;
    }

    /** An admin that returns each bucket's responses in turn and records the requests. */
    private static final class TestingDeletionVectorsAdmin extends FlussAdmin {

        private final Map<TableBucket, Queue<CompletableFuture<DeletionVectors>>> responses =
                new HashMap<>();
        private final List<TableBucket> requests = new ArrayList<>();

        private TestingDeletionVectorsAdmin() {
            this(new TestingRpcClient((node, api) -> new CompletableFuture<>()));
        }

        private TestingDeletionVectorsAdmin(TestingRpcClient client) {
            super(client, new MetadataUpdater(client, new Configuration(), Cluster.empty()));
        }

        private void respond(TableBucket bucket, DeletionVectors deletionVectors) {
            addResponse(bucket, CompletableFuture.completedFuture(deletionVectors));
        }

        private void fail(TableBucket bucket, Exception failure) {
            addResponse(bucket, FutureUtils.completedExceptionally(failure));
        }

        private void addResponse(TableBucket bucket, CompletableFuture<DeletionVectors> response) {
            responses.computeIfAbsent(bucket, k -> new ArrayDeque<>()).add(response);
        }

        @Override
        public CompletableFuture<DeletionVectors> getDeletionVectors(
                TablePath tablePath, TableBucket tableBucket, @Nullable Long snapshotId) {
            assertThat(tablePath).isEqualTo(TABLE_PATH);
            assertThat(snapshotId).isNull();
            requests.add(tableBucket);
            return responses.get(tableBucket).remove();
        }
    }

    /** A lake source with the given splits per snapshot, which records the snapshots it plans. */
    private static final class SnapshotLakeSource extends TestingLakeSource {

        private final Map<Long, List<LakeSplit>> splits = new HashMap<>();
        private final List<Long> plannedSnapshots = new ArrayList<>();

        private SnapshotLakeSource add(
                long snapshotId, int bucket, String fileName, String... partition) {
            return add(
                    snapshotId,
                    new TestingLakeSplit(bucket, Arrays.asList(partition)) {
                        @Override
                        public List<String> fileNames() {
                            return Collections.singletonList(fileName);
                        }
                    });
        }

        private SnapshotLakeSource add(long snapshotId, LakeSplit split) {
            splits.computeIfAbsent(snapshotId, k -> new ArrayList<>()).add(split);
            return this;
        }

        @Override
        public Planner<LakeSplit> createPlanner(PlannerContext context) {
            plannedSnapshots.add(context.snapshotId());
            return () -> splits.getOrDefault(context.snapshotId(), Collections.emptyList());
        }
    }
}
