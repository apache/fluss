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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.metadata.PartitionMetadata;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.PARTITION_TABLE_ID;
import static org.apache.fluss.record.TestData.PARTITION_TABLE_INFO;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for sticky bucket assignment across equal and overlapping subscriptions. */
class UniformServerBucketAssignorTest {

    private final ServerBucketAssignor assignor = new UniformServerBucketAssignor();

    @Test
    void testHomogeneousInitialAssignmentSpreadsEachTableAcrossMembers() {
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 4));
        tables.put(2L, buckets(2, 4));
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L, 2L));
        subscriptions.put("b", ids(1L, 2L));

        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, Collections.emptyMap()),
                        new ClusterTopologySnapshot(tables));

        assertExactCoverage(result, tables);
        assertThat(result).containsOnlyKeys("a", "b");
        for (Set<TableBucket> assigned : result.values()) {
            assertThat(assigned)
                    .extracting(TableBucket::getTableId)
                    .containsExactlyInAnyOrder(1L, 1L, 2L, 2L);
        }
    }

    @Test
    void testHomogeneousQuotasAndStickinessOnScaleUp() {
        assertThat(assignor.name()).isEqualTo("uniform");
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 4));
        tables.put(2L, buckets(2, 3));
        ClusterTopologySnapshot topology = new ClusterTopologySnapshot(tables);
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L, 2L));
        subscriptions.put("b", ids(1L, 2L));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", tables.get(2L));
        previous.put("b", tables.get(1L));

        // The larger quota already belongs to b. Awarding it by member ID would cause churn.
        assertThat(assignor.assign(new GroupSpec(subscriptions, previous), topology))
                .isEqualTo(previous);
        subscriptions.put("c", ids(1L, 2L));
        Map<String, Set<TableBucket>> result =
                assignor.assign(new GroupSpec(subscriptions, previous), topology);

        assertThat(result.values()).extracting(Set::size).containsExactlyInAnyOrder(3, 2, 2);
        assertThat(result.get("a")).isSubsetOf(tables.get(2L));
        assertThat(result.get("b")).isSubsetOf(tables.get(1L));
        assertThat(result.get("c")).hasSize(2);
        assertExactCoverage(result, tables);
    }

    @Test
    void testMoreMembersThanBucketsPreservesExistingOwner() {
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L));
        subscriptions.put("b", ids(1L));
        subscriptions.put("c", ids(1L));
        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, Collections.singletonMap("c", buckets(1, 1))),
                        new ClusterTopologySnapshot(Collections.singletonMap(1L, buckets(1, 1))));

        assertThat(result).containsOnlyKeys("a", "b", "c");
        assertThat(result.get("a")).isEmpty();
        assertThat(result.get("b")).isEmpty();
        assertThat(result.get("c")).containsExactly(new TableBucket(1, 0));
    }

    @Test
    void testUnownedBucketsGoToLeastLoadedEligibleSubscriber() {
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L, 2L));
        subscriptions.put("b", ids(2L));
        subscriptions.put("c", ids(3L));
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 2));
        tables.put(2L, buckets(2, 2));
        tables.put(3L, buckets(3, 1));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", buckets(1, 2));
        previous.put("b", buckets(2, 1));
        previous.put("c", Collections.singleton(new TableBucket(2, 1)));

        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, previous),
                        new ClusterTopologySnapshot(tables));

        assertThat(result.get("a")).isEqualTo(tables.get(1L));
        assertThat(result.get("b")).isEqualTo(tables.get(2L));
        assertThat(result.get("c")).isEqualTo(tables.get(3L));
    }

    @Test
    void testMoveNewBucketBeforeStickyBucket() {
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L, 2L));
        subscriptions.put("b", ids(1L, 3L));
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 2));
        tables.put(2L, buckets(2, 2));
        tables.put(3L, buckets(3, 2));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", buckets(1, 1));
        previous.put("b", buckets(3, 2));

        // Both members must end up with one bucket of table 1. Only bucket 0 has an old owner.
        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, previous),
                        new ClusterTopologySnapshot(tables));

        assertThat(result.get("a"))
                .containsExactlyInAnyOrder(
                        new TableBucket(1, 0), new TableBucket(2, 0), new TableBucket(2, 1));
        assertThat(result.get("b"))
                .containsExactlyInAnyOrder(
                        new TableBucket(1, 1), new TableBucket(3, 0), new TableBucket(3, 1));
    }

    @Test
    void testBalancingRequiresThreeTransfers() {
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L));
        subscriptions.put("b", ids(1L, 2L));
        subscriptions.put("c", ids(2L, 3L));
        subscriptions.put("d", ids(3L, 4L));
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 3));
        tables.put(2L, buckets(2, 2));
        tables.put(3L, buckets(3, 2));
        tables.put(4L, buckets(4, 1));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", tables.get(1L));
        previous.put("b", tables.get(2L));
        previous.put("c", tables.get(3L));
        previous.put("d", tables.get(4L));

        // Loads are 3, 2, 2, 1. No direct transfer reduces the imbalance.
        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, previous),
                        new ClusterTopologySnapshot(tables));

        assertThat(result.get("a")).extracting(TableBucket::getTableId).containsExactly(1L, 1L);
        assertThat(result.get("b"))
                .extracting(TableBucket::getTableId)
                .containsExactlyInAnyOrder(1L, 2L);
        assertThat(result.get("c"))
                .extracting(TableBucket::getTableId)
                .containsExactlyInAnyOrder(2L, 3L);
        assertThat(result.get("d"))
                .extracting(TableBucket::getTableId)
                .containsExactlyInAnyOrder(3L, 4L);
        assertExactCoverage(result, tables);
    }

    @Test
    void testDirectTransferPreferredOverLongerPath() {
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", ids(1L, 3L));
        subscriptions.put("b", ids(1L, 2L));
        subscriptions.put("c", ids(2L, 3L, 4L));
        Map<Long, Set<TableBucket>> tables = new HashMap<>();
        tables.put(1L, buckets(1, 2));
        tables.put(2L, buckets(2, 2));
        tables.put(3L, buckets(3, 1));
        tables.put(4L, buckets(4, 1));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", buckets(1, 2));
        previous.get("a").addAll(tables.get(3L));
        previous.put("b", tables.get(2L));
        previous.put("c", tables.get(4L));

        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(subscriptions, previous),
                        new ClusterTopologySnapshot(tables));

        assertThat(result.get("a")).isEqualTo(tables.get(1L));
        assertThat(result.get("b")).isEqualTo(tables.get(2L));
        assertThat(result.get("c"))
                .containsExactlyInAnyOrder(new TableBucket(3, 0), new TableBucket(4, 0));
    }

    @Test
    void testSnapshotUsesActivePartitionCountsAndSkipsHistoricalPartition() {
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        cache.updateTableMetadata(new TableMetadata(DATA1_TABLE_INFO, Collections.emptyList()));
        cache.updateTableMetadata(new TableMetadata(PARTITION_TABLE_INFO, Collections.emptyList()));
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "2024", 10L, Collections.emptyList(), 1));
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "2025", 11L, Collections.emptyList(), 2));
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "2025", 12L, Collections.emptyList(), 4));
        cache.updatePartitionMetadata(
                new PartitionMetadata(
                        PARTITION_TABLE_ID,
                        HISTORICAL_PARTITION_VALUE,
                        13L,
                        Collections.emptyList(),
                        2));
        Set<Long> subscribed = ids(DATA1_TABLE_ID, PARTITION_TABLE_ID);
        Map<String, Set<TableBucket>> result =
                assignor.assign(
                        new GroupSpec(
                                Collections.singletonMap("a", subscribed), Collections.emptyMap()),
                        ClusterTopologySnapshot.from(cache.getSnapshot(), subscribed));

        assertThat(result.get("a"))
                .containsExactlyInAnyOrder(
                        new TableBucket(DATA1_TABLE_ID, 0),
                        new TableBucket(DATA1_TABLE_ID, 1),
                        new TableBucket(DATA1_TABLE_ID, 2),
                        new TableBucket(PARTITION_TABLE_ID, 10L, 0),
                        new TableBucket(PARTITION_TABLE_ID, 12L, 0),
                        new TableBucket(PARTITION_TABLE_ID, 12L, 1),
                        new TableBucket(PARTITION_TABLE_ID, 12L, 2),
                        new TableBucket(PARTITION_TABLE_ID, 12L, 3));
    }

    @Test
    void testRecoveredTargetsKeepLiveBucketsWhenPartitionIsRecreated() {
        Set<Long> subscribed = ids(PARTITION_TABLE_ID);
        Map<String, Set<Long>> subscriptions = new HashMap<>();
        subscriptions.put("a", subscribed);
        subscriptions.put("b", subscribed);
        TableBucket retainedA = new TableBucket(PARTITION_TABLE_ID, 10L, 1);
        TableBucket retainedB = new TableBucket(PARTITION_TABLE_ID, 10L, 0);
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put(
                "a",
                new HashSet<>(
                        Arrays.asList(retainedA, new TableBucket(PARTITION_TABLE_ID, 11L, 0))));
        previous.put(
                "b",
                new HashSet<>(
                        Arrays.asList(retainedB, new TableBucket(PARTITION_TABLE_ID, 11L, 1))));

        // The replacement has the same bucket count, but none of its old targets are valid.
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        cache.updateTableMetadata(new TableMetadata(PARTITION_TABLE_INFO, Collections.emptyList()));
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "2024", 10L, Collections.emptyList(), 2));
        cache.updatePartitionMetadata(
                new PartitionMetadata(PARTITION_TABLE_ID, "2025", 12L, Collections.emptyList(), 2));
        ClusterTopologySnapshot topology =
                ClusterTopologySnapshot.from(cache.getSnapshot(), subscribed);
        Map<String, Set<TableBucket>> result =
                assignor.assign(new GroupSpec(subscriptions, previous), topology);

        assertThat(result.get("a")).hasSize(2).contains(retainedA);
        assertThat(result.get("b")).hasSize(2).contains(retainedB);
        assertExactCoverage(result, topology.bucketsByTable());
    }

    @Test
    void testDeletedTableAndDepartedMemberAreExcluded() {
        Map<String, Set<Long>> subscriptions = Collections.singletonMap("a", ids(1L, 2L));
        Map<String, Set<TableBucket>> previous = new HashMap<>();
        previous.put("a", buckets(1, 2));
        previous.put("departed", buckets(2, 1));
        ClusterTopologySnapshot topology =
                new ClusterTopologySnapshot(Collections.singletonMap(2L, buckets(2, 1)));

        assertThat(assignor.assign(new GroupSpec(subscriptions, previous), topology))
                .containsOnlyKeys("a")
                .containsEntry("a", buckets(2, 1));
        assertThat(assignor.assign(new GroupSpec(Collections.emptyMap(), previous), topology))
                .isEmpty();
    }

    private static Set<Long> ids(Long... tableIds) {
        return new HashSet<>(Arrays.asList(tableIds));
    }

    private static Set<TableBucket> buckets(long tableId, int count) {
        return IntStream.range(0, count)
                .mapToObj(id -> new TableBucket(tableId, id))
                .collect(Collectors.toSet());
    }

    private static void assertExactCoverage(
            Map<String, Set<TableBucket>> result, Map<Long, Set<TableBucket>> tables) {
        assertThat(result.values().stream().flatMap(Set::stream))
                .containsExactlyInAnyOrderElementsOf(
                        tables.values().stream().flatMap(Set::stream).collect(Collectors.toList()));
    }
}
