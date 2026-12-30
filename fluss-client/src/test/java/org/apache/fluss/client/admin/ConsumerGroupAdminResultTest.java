/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.admin;

import org.apache.fluss.client.utils.ClientRpcMessageUtils;
import org.apache.fluss.exception.ConsumerGroupIdNotFoundException;
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroup;
import org.apache.fluss.rpc.messages.PbDescribedConsumerGroupMember;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for consumer group Admin API result models. */
class ConsumerGroupAdminResultTest {

    private static final TableBucket TABLE_BUCKET = new TableBucket(1L, null, 0);

    @Test
    void testDescriptionsAggregateIndependentFutures() {
        ConsumerGroupDescription simple =
                new ConsumerGroupDescription(
                        "simple",
                        ConsumerGroupState.EMPTY,
                        -1,
                        -1,
                        null,
                        Collections.emptyList(),
                        true);
        CompletableFuture<ConsumerGroupDescription> ready =
                CompletableFuture.completedFuture(simple);
        CompletableFuture<ConsumerGroupDescription> missing = new CompletableFuture<>();
        Map<String, CompletableFuture<ConsumerGroupDescription>> futures = new LinkedHashMap<>();
        futures.put("simple", ready);
        futures.put("missing", missing);
        DescribeConsumerGroupsResult result = new DescribeConsumerGroupsResult(futures);
        assertThat(result)
                .isEqualTo(new DescribeConsumerGroupsResult(futures))
                .hasSameHashCodeAs(new DescribeConsumerGroupsResult(futures));
        futures.clear();
        assertThat(result.describedGroups()).containsOnlyKeys("simple", "missing");
        assertThat(result.describedGroup("other")).isNull();
        assertThatThrownBy(() -> result.describedGroups().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        CompletableFuture<Map<String, ConsumerGroupDescription>> all = result.all();
        assertThat(all).isNotDone();
        missing.completeExceptionally(new ConsumerGroupIdNotFoundException("missing"));
        assertThatThrownBy(all::join).hasCauseInstanceOf(ConsumerGroupIdNotFoundException.class);
        assertThat(result.describedGroup("simple").join()).isEqualTo(simple);
        assertThat(new DescribeConsumerGroupsResult(futures).all().join()).isEmpty();
        Map<String, ConsumerGroupDescription> success =
                new DescribeConsumerGroupsResult(Collections.singletonMap("simple", ready))
                        .all()
                        .join();
        assertThat(success).containsOnlyKeys("simple").containsEntry("simple", simple);
        assertThatThrownBy(success::clear).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testDescriptionsCopyAssignmentsAndSubscriptions() {
        TablePath path = TablePath.of("db", "source");
        Set<TablePath> tables = new HashSet<>(Collections.singleton(path));
        Set<TableBucket> buckets = new HashSet<>(Collections.singleton(TABLE_BUCKET));
        MemberDescription member =
                new MemberDescription("member", null, null, null, 3, tables, buckets, buckets);
        List<MemberDescription> members = new ArrayList<>(Collections.singletonList(member));
        ConsumerGroupDescription group =
                new ConsumerGroupDescription(
                        "managed", ConsumerGroupState.STABLE, 3, 3, "uniform", members, false);
        tables.clear();
        buckets.clear();
        members.clear();
        assertThat(group.getMembers()).containsExactly(member);
        assertThat(member.getSubscribedTables()).containsExactly(path);
        assertThat(member.getCurrentAssignment()).containsExactly(TABLE_BUCKET);
        assertThat(member.getTargetAssignment()).containsExactly(TABLE_BUCKET);
        assertThatThrownBy(() -> member.getCurrentAssignment().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> member.getTargetAssignment().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> member.getSubscribedTables().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> group.getMembers().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        MemberDescription copy =
                new MemberDescription(
                        "member",
                        null,
                        null,
                        null,
                        3,
                        Collections.singleton(path),
                        Collections.singleton(TABLE_BUCKET),
                        Collections.singleton(TABLE_BUCKET));
        assertThat(member).isEqualTo(copy).hasSameHashCodeAs(copy);
        ConsumerGroupDescription same =
                new ConsumerGroupDescription(
                        "managed",
                        ConsumerGroupState.STABLE,
                        3,
                        3,
                        "uniform",
                        Collections.singletonList(copy),
                        false);
        assertThat(group).isEqualTo(same).hasSameHashCodeAs(same);
        assertThat(group.toString()).contains("managed", "member", "uniform");
    }

    @Test
    void testDecodePartitionedAssignmentAndAbsentOptionalFields() {
        PbDescribedConsumerGroup group =
                new PbDescribedConsumerGroup()
                        .setGroupId("managed")
                        .setGroupState(ConsumerGroupState.RECONCILING.getCode())
                        .setGroupEpoch(4)
                        .setTargetAssignmentEpoch(4);
        PbDescribedConsumerGroupMember member =
                group.addMember().setMemberId("id").setMemberEpoch(3).setMemberState(2);
        member.setTargetAssignment()
                .addTable()
                .setTableId(10L)
                .addPartition()
                .setPartitionId(20L)
                .addBucketId(0);
        ConsumerGroupDescription decoded = ClientRpcMessageUtils.toConsumerGroupDescription(group);
        assertThat(decoded.getMembers())
                .containsExactly(
                        new MemberDescription(
                                "id",
                                null,
                                null,
                                null,
                                3,
                                Collections.emptySet(),
                                Collections.emptySet(),
                                Collections.singleton(new TableBucket(10L, 20L, 0))));
    }

    @Test
    void testListingOptionsAreImmutable() {
        ListConsumerGroupsOptions all = new ListConsumerGroupsOptions();
        Set<ConsumerGroupState> states =
                new HashSet<>(Collections.singleton(ConsumerGroupState.EMPTY));
        ListConsumerGroupsOptions empty = all.inStates(states);
        states.clear();
        assertThat(all.states()).isEmpty();
        assertThat(empty.states()).containsExactly(ConsumerGroupState.EMPTY);
        assertThatThrownBy(() -> empty.states().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(empty.inStates(Collections.emptySet())).isEqualTo(all).hasSameHashCodeAs(all);
        ConsumerGroupListing simple =
                new ConsumerGroupListing("group", ConsumerGroupState.EMPTY, true);
        assertThat(simple)
                .isNotEqualTo(new ConsumerGroupListing("group", ConsumerGroupState.EMPTY, false));
        assertThat(simple.toString()).contains("group", "EMPTY");
    }

    @Test
    void testAlterConsumerGroupOffsetsAggregatesFutures() {
        CompletableFuture<Void> first = CompletableFuture.completedFuture(null);
        CompletableFuture<Void> second = new CompletableFuture<>();
        Map<TableBucket, CompletableFuture<Void>> futures = new LinkedHashMap<>();
        futures.put(TABLE_BUCKET, first);
        futures.put(new TableBucket(2L, null, 0), second);
        AlterConsumerGroupOffsetsResult result = new AlterConsumerGroupOffsetsResult(futures);

        assertThat(result.bucketResult(TABLE_BUCKET)).isSameAs(first);
        assertThat(result.all()).isNotDone();
        second.complete(null);
        assertThat(result.all()).isCompleted();
    }

    @Test
    void testDeleteConsumerGroupsAggregatesFutures() {
        CompletableFuture<Void> first = CompletableFuture.completedFuture(null);
        CompletableFuture<Void> second = new CompletableFuture<>();
        Map<String, CompletableFuture<Void>> futures = new LinkedHashMap<>();
        futures.put("group-1", first);
        futures.put("group-2", second);
        DeleteConsumerGroupsResult result = new DeleteConsumerGroupsResult(futures);

        assertThat(result.deletedGroup("group-1")).isSameAs(first);
        assertThat(result.all()).isNotDone();
        second.complete(null);
        assertThat(result.all()).isCompleted();
        assertThatThrownBy(() -> result.perGroupFutures().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testDeleteConsumerOffsetsAggregatesFutures() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        DeleteConsumerGroupOffsetsResult result =
                new DeleteConsumerGroupOffsetsResult(
                        Collections.singletonMap(TABLE_BUCKET, future));

        assertThat(result.bucketResult(TABLE_BUCKET)).isSameAs(future);
        assertThat(result.all()).isNotDone();
        future.complete(null);
        assertThat(result.all()).isCompleted();
    }

    @Test
    void testAllCompletesExceptionallyWhenAnyFutureFails() {
        CompletableFuture<Void> failure = new CompletableFuture<>();
        failure.completeExceptionally(new RuntimeException("delete failed"));
        Map<String, CompletableFuture<Void>> futures = new HashMap<>();
        futures.put("group-1", CompletableFuture.completedFuture(null));
        futures.put("group-2", failure);
        DeleteConsumerGroupsResult result = new DeleteConsumerGroupsResult(futures);

        assertThat(result.all()).isCompletedExceptionally();
    }

    @Test
    void testUnknownKeyReturnsNullFuture() {
        DeleteConsumerGroupsResult groupsResult =
                new DeleteConsumerGroupsResult(
                        Collections.singletonMap("group-1", new CompletableFuture<Void>()));
        assertThat(groupsResult.deletedGroup("unknown")).isNull();

        DeleteConsumerGroupOffsetsResult offsetsResult =
                new DeleteConsumerGroupOffsetsResult(
                        Collections.singletonMap(TABLE_BUCKET, new CompletableFuture<Void>()));
        assertThat(offsetsResult.bucketResult(new TableBucket(9L, null, 9))).isNull();

        AlterConsumerGroupOffsetsResult alterResult =
                new AlterConsumerGroupOffsetsResult(
                        Collections.singletonMap(TABLE_BUCKET, new CompletableFuture<Void>()));
        assertThat(alterResult.bucketResult(new TableBucket(9L, null, 9))).isNull();
    }

    @Test
    void testOffsetMetadataNormalizesNullMetadata() {
        assertThat(new OffsetMetadata(42L).getMetadata()).isEmpty();
        assertThat(new OffsetMetadata(42L, null).getMetadata()).isEmpty();
        assertThat(new OffsetMetadata(42L, "checkpoint").getMetadata()).isEqualTo("checkpoint");
        assertThat(new OffsetMetadata(42L, "checkpoint"))
                .isEqualTo(new OffsetMetadata(42L, "checkpoint"));
        assertThat(new OffsetMetadata(42L, "a")).isNotEqualTo(new OffsetMetadata(42L, "b"));
    }

    @Test
    void testOffsetMetadataRejectsNegativeOffsetsInBothConstructors() {
        assertThatThrownBy(() -> new OffsetMetadata(-1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("offset");
        assertThatThrownBy(() -> new OffsetMetadata(-2L, "checkpoint"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("offset");
        assertThat(new OffsetMetadata(0L).getOffset()).isZero();
        assertThat(new OffsetMetadata(0L, "checkpoint").getOffset()).isZero();
    }
}
