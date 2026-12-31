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
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.lakeSplit;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorAwareSplitPlanner}. */
class DeletionVectorAwareSplitPlannerTest {

    private static final TablePath TABLE_PATH = TablePath.of("db", "t");
    private static final Map<Long, String> NO_PARTITIONS = Collections.emptyMap();
    private static final Map<Long, List<LakeSplit>> NO_PLANNED_SPLITS = Collections.emptyMap();
    private static final byte[] DV_1 = {1};
    private static final byte[] DV_2 = {2};

    private final TestingDeletionVectorsAdmin admin = new TestingDeletionVectorsAdmin();
    private final SnapshotLakeSource lakeSource = new SnapshotLakeSource();

    @Test
    void testPlanBucketsOnTheSnapshotOfTheirDeletionVectors() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        TableBucket bucket2 = new TableBucket(1L, 2);
        lakeSource.add(4L, lakeSplit(0, "old-0")).add(4L, lakeSplit(1, "old-1"));
        lakeSource.add(5L, lakeSplit(0, "new-0a")).add(5L, lakeSplit(0, "new-0b", "new-0c"));
        lakeSource.add(5L, lakeSplit(1, "new-1")).add(5L, lakeSplit(2, "new-2"));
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
                        "0 [new-0a] {}",
                        "0 [new-0b, new-0c] {new-0b=[1]}",
                        "2 [new-2] {}",
                        "1 [old-1] {}",
                        "0 log 10-20 [2]",
                        "1 log 7-9 null");
        assertThat(lakeSource.plannedSnapshots).containsExactly(5L, 4L);
        assertThat(admin.requests).containsExactly(bucket0, bucket1, bucket2);
    }

    @Test
    void testPlanBucketsWithoutRowsInLake() throws Exception {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        TableBucket bucket2 = new TableBucket(1L, 2);
        admin.respond(bucket0, new DeletionVectors(-1L, 0, 6, DV_1, Collections.emptyMap()));
        admin.respond(bucket1, new DeletionVectors(5L, 0, 4, null, Collections.emptyMap()));
        admin.respond(bucket2, new DeletionVectors(-1L, 0, 0, null, Collections.emptyMap()));

        assertThat(plan(bucket0, bucket1, bucket2))
                .containsExactly("0 log 0-6 [1]", "1 log 0-4 null");
        assertThat(lakeSource.plannedSnapshots).containsExactly(5L);
    }

    @Test
    void testPlanPartitionedTable() throws Exception {
        TableBucket bucketOfP1 = new TableBucket(1L, 11L, 0);
        TableBucket bucketOfP2 = new TableBucket(1L, 12L, 0);
        lakeSource.add(5L, lakeSplit(0, Arrays.asList("a", "1"), "f1"));
        lakeSource.add(5L, lakeSplit(0, Arrays.asList("a", "2"), "f2"));
        lakeSource.add(5L, lakeSplit(0, Arrays.asList("b", "1"), "f3"));
        for (TableBucket bucket : Arrays.asList(bucketOfP1, bucketOfP2)) {
            admin.respond(bucket, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));
        }
        Map<Long, String> partitionNames = new HashMap<>();
        partitionNames.put(11L, "a$1");
        partitionNames.put(12L, "a$2");

        List<DeletionVectorAwareSplit> splits =
                planner(Duration.ZERO)
                        .plan(
                                Arrays.asList(bucketOfP1, bucketOfP2),
                                partitionNames,
                                NO_PLANNED_SPLITS);
        assertThat(splits)
                .extracting(DeletionVectorAwareSplit::getTableBucket)
                .containsExactly(bucketOfP1, bucketOfP2);
        assertThat(describe(splits)).containsExactly("0 [f1] {}", "0 [f2] {}");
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
                        planner(Duration.ofMinutes(1))
                                .plan(
                                        Arrays.asList(bucket0, bucket1),
                                        NO_PARTITIONS,
                                        NO_PLANNED_SPLITS))
                .isEmpty();
        // only the bucket whose leader was not ready is retried
        assertThat(admin.requests).containsExactly(bucket0, bucket1, bucket0);
    }

    @Test
    void testLimitConcurrentRequests() throws Exception {
        List<TableBucket> buckets = new ArrayList<>();
        List<CompletableFuture<DeletionVectors>> responses = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            buckets.add(new TableBucket(1L, i));
            responses.add(new CompletableFuture<>());
            admin.addResponse(buckets.get(i), responses.get(i));
        }
        DeletionVectorAwareSplitPlanner planner = planner(Duration.ofMinutes(1));
        FutureTask<List<DeletionVectorAwareSplit>> plan =
                new FutureTask<>(() -> planner.plan(buckets, NO_PARTITIONS, NO_PLANNED_SPLITS));
        new Thread(plan).start();
        DeletionVectors noDeletes = new DeletionVectors(-1L, 0, 0, null, Collections.emptyMap());
        waitForRequests(8);
        // a response makes room for the next request
        responses.get(3).complete(noDeletes);
        waitForRequests(9);
        responses.forEach(response -> response.complete(noDeletes));
        assertThat(plan.get(1, TimeUnit.MINUTES)).isEmpty();
        assertThat(admin.requests).containsExactlyElementsOf(buckets);
    }

    @Test
    void testLeaderIsNotReadyInTime() {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        admin.fail(bucket0, new DeletionVectorsNotReadyException("not ready"));
        admin.respond(bucket1, new DeletionVectors(-1L, 0, 0, null, Collections.emptyMap()));
        assertThatThrownBy(() -> plan(bucket0, bucket1))
                .isInstanceOf(IOException.class)
                .hasMessage(
                        "Timed out after 0 ms while fetching the deletion vectors of table db.t."
                                + " Successfully fetched 1 out of 2 buckets.")
                .hasCauseInstanceOf(DeletionVectorsNotReadyException.class);
    }

    @Test
    void testFailBeforeOtherLeadersRespond() {
        TableBucket bucket0 = new TableBucket(1L, 0);
        TableBucket bucket1 = new TableBucket(1L, 1);
        admin.addResponse(bucket0, new CompletableFuture<>());
        admin.fail(bucket1, new DeletionVectorsTooLargeException("too large"));
        assertThatThrownBy(
                        () ->
                                planner(Duration.ofMinutes(1))
                                        .plan(
                                                Arrays.asList(bucket0, bucket1),
                                                NO_PARTITIONS,
                                                NO_PLANNED_SPLITS))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to fetch the deletion vectors of table db.t: too large")
                .hasCauseInstanceOf(DeletionVectorsTooLargeException.class);
    }

    @Test
    void testStopRequestsAfterFailure() {
        List<TableBucket> buckets = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            TableBucket bucket = new TableBucket(1L, i);
            buckets.add(bucket);
            admin.fail(bucket, new DeletionVectorsTooLargeException("too large"));
        }
        assertThatThrownBy(
                        () ->
                                planner(Duration.ofMinutes(1))
                                        .plan(buckets, NO_PARTITIONS, NO_PLANNED_SPLITS))
                .hasCauseInstanceOf(DeletionVectorsTooLargeException.class);
        assertThat(admin.requests).hasSize(1);
    }

    @Test
    void testLeaderDoesNotRespond() {
        TableBucket bucket = new TableBucket(1L, 0);
        admin.fail(bucket, new DeletionVectorsNotReadyException("not ready"));
        admin.addResponse(bucket, new CompletableFuture<>());
        // the retry gets only the time that is left
        assertThatThrownBy(
                        () ->
                                planner(Duration.ofSeconds(1))
                                        .plan(
                                                Collections.singletonList(bucket),
                                                NO_PARTITIONS,
                                                NO_PLANNED_SPLITS))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("Timed out after 1 s")
                .cause()
                .hasMessageContaining("The leader of bucket " + bucket + " did not respond")
                .hasMessageNotContaining("1000 ms");
    }

    @Test
    void testRejectLakeSplitWithoutFileName() {
        TableBucket bucket = new TableBucket(1L, 0);
        lakeSource.add(5L, new TestingLakeSplit(0, Collections.emptyList()));
        admin.respond(bucket, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));
        assertThatThrownBy(() -> plan(bucket))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no data file names");
    }

    @Test
    void testRejectLakeBucketOutsideOfBucketCount() {
        TableBucket bucket = new TableBucket(1L, 0);
        lakeSource.add(5L, lakeSplit(1, "f1"));
        admin.respond(bucket, new DeletionVectors(5L, 3, 3, null, Collections.emptyMap()));
        assertThatThrownBy(() -> plan(bucket))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("contains bucket 1 outside the enumerated range [0, 1)");
    }

    private void waitForRequests(int count) {
        waitUntil(
                () -> admin.requests.size() == count,
                Duration.ofMinutes(1),
                "Expected " + count + " requests");
    }

    private List<String> plan(TableBucket... buckets) throws Exception {
        return describe(
                planner(Duration.ZERO)
                        .plan(Arrays.asList(buckets), NO_PARTITIONS, NO_PLANNED_SPLITS));
    }

    private DeletionVectorAwareSplitPlanner planner(Duration fetchTimeout) {
        return new DeletionVectorAwareSplitPlanner(admin, TABLE_PATH, lakeSource, fetchTimeout);
    }

    private static List<String> describe(List<DeletionVectorAwareSplit> splits) {
        List<String> descriptions = new ArrayList<>();
        for (DeletionVectorAwareSplit split : splits) {
            int bucket = split.getTableBucket().getBucket();
            if (split instanceof DeletionVectorAwareLakeSplit) {
                DeletionVectorAwareLakeSplit lakeSplit = (DeletionVectorAwareLakeSplit) split;
                descriptions.add(
                        String.format(
                                "%d %s %s",
                                bucket,
                                lakeSplit.getLakeSplit().fileNames(),
                                describe(lakeSplit.getDeletionVectors())));
            } else {
                DeletionVectorAwareLogSplit logSplit = (DeletionVectorAwareLogSplit) split;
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

    private static Map<String, String> describe(Map<String, byte[]> deletionVectors) {
        Map<String, String> descriptions = new TreeMap<>();
        deletionVectors.forEach((file, vector) -> descriptions.put(file, Arrays.toString(vector)));
        return descriptions;
    }

    /** An admin that returns each bucket's responses in turn and records the requests. */
    private static final class TestingDeletionVectorsAdmin extends FlussAdmin {

        private final Map<TableBucket, Queue<CompletableFuture<DeletionVectors>>> responses =
                new HashMap<>();
        private final List<TableBucket> requests = new CopyOnWriteArrayList<>();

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
