/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalArray;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.shaded.guava32.com.google.common.base.Strings;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.LEGACY_SCHEMA;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.MEMBERS_TYPE;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.SCHEMA_ID;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.assignment;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.legacyValue;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.managedGroup;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.member;
import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTestUtils.valueDecoder;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for the sys.consumer_offsets schema and key/value encode/decode. */
class ConsumerOffsetSchemaTest {

    private static final RowType ROW_TYPE = ConsumerOffsetSchema.getTableSchema().getRowType();
    private static final List<GroupId> GROUP_IDS =
            asList(
                    GroupId.of("a"),
                    GroupId.of("my-group"),
                    GroupId.of("test-group-123"),
                    GroupId.of("another-group"),
                    GroupId.of("group-with-unicode"),
                    GroupId.of("x"),
                    GroupId.of("g" + Strings.repeat("y", 199)));

    private final ValueDecoder decoder = valueDecoder();
    private final ConsumerOffsetSchema offsetSchema = new ConsumerOffsetSchema();

    @Test
    void testSchemaMatchesFip() {
        assertThat(ConsumerOffsetSchema.getPrimaryKeys())
                .containsExactlyElementsOf(LEGACY_SCHEMA.getPrimaryKeyColumnNames());
        Schema expected =
                Schema.newBuilder()
                        .fromSchema(LEGACY_SCHEMA)
                        .column("group_epoch", DataTypes.INT())
                        .column("target_assignment_epoch", DataTypes.INT())
                        .column("assignor_name", DataTypes.STRING())
                        .column("group_state_timestamp", DataTypes.BIGINT())
                        .column("members", MEMBERS_TYPE)
                        .build();
        assertThat(ConsumerOffsetSchema.getTableSchema()).isEqualTo(expected);
    }

    @Test
    void testGroupMetadataKeyMatchesRowKeyEncoding() {
        GroupId groupId = GroupId.of("my-group");
        KeyEncoder keyEncoder =
                KeyEncoder.ofBucketKeyEncoder(
                        ROW_TYPE, ConsumerOffsetSchema.getPrimaryKeys(), null);
        CompactedRow row = offsetSchema.encodeGroupMetadataRow(groupId);

        assertThat(offsetSchema.encodeGroupMetadataKey(groupId))
                .isEqualTo(keyEncoder.encodeKey(row));
    }

    @Test
    void testOffsetCommitValueRoundTrip() {
        CompactedRow offset = offsetRow(GroupId.of("my-group"), 100L, "wm=5");
        assertStoredRow(
                decode(offset),
                row(1, "my-group", 42L, 7L, 3, 100L, "wm=5", null, null, null, null, null));
    }

    @Test
    void testGroupMetadataRowLayout() {
        ConsumerGroupMetadataRecord record = managedGroup(GroupId.of("managed-group"));
        InternalRow stored = decode(offsetSchema.encodeGroupMetadataRow(record));
        assertStoredRow(stored, managedGroupRow(GenericMap.of()));
    }

    @Test
    void testNullAssignmentEpochsDecodeAsEmpty() {
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(managedGroupRow(null)))
                .isEqualTo(managedGroup(GroupId.of("managed-group")));
    }

    private static GenericRow managedGroupRow(@Nullable GenericMap waitingEpochs) {
        GenericRow orders =
                row(
                        -1L,
                        null,
                        GenericArray.of(0),
                        GenericArray.of(3),
                        GenericArray.of(0, 2),
                        GenericMap.of(0, 3, 3, 2));
        // A null target reuses assigned IDs, while an empty target revokes all buckets.
        GenericRow steady =
                row(
                        99L,
                        "day=1",
                        GenericArray.of(1, 2),
                        GenericArray.of(),
                        null,
                        GenericMap.of(1, 4, 2, 3));
        GenericRow revoked =
                row(
                        100L,
                        "day=2",
                        GenericArray.of(4),
                        GenericArray.of(),
                        GenericArray.of(),
                        GenericMap.of(4, 2));
        GenericRow waiting =
                row(
                        100L,
                        "day=2",
                        GenericArray.of(),
                        GenericArray.of(),
                        GenericArray.of(4),
                        waitingEpochs);
        GenericArray assignments =
                GenericArray.of(
                        row(42L, "db.orders", GenericArray.of(orders)),
                        row(43L, "db.events", GenericArray.of(steady, revoked)));
        GenericArray targets = GenericArray.of(row(43L, "db.events", GenericArray.of(waiting)));
        String[] tables = {"db.orders", "db.events"};
        String[] events = {"db.events"};
        Object[] first = {
            "m1", "instance-1", "c1", "host", 4, 3, 1, 30000, tables, 42L, assignments, null
        };
        Object[] second = {"m2", null, null, null, 5, 4, 2, 10000, events, null, targets, null};
        GenericArray members = GenericArray.of(row(first), row(second));
        Object[] expected = {
            2, "managed-group", -1L, -1L, -1, -1L, null, 6, 5, "uniform", 1700000000000L, members
        };
        return row(expected);
    }

    @Test
    void testGroupMetadataRoundTrip() {
        ConsumerGroupMetadataRecord record = managedGroup(GroupId.of("targets"));
        InternalRow row = decode(offsetSchema.encodeGroupMetadataRow(record));
        ConsumerGroupMetadataRecord decoded = ConsumerOffsetSchema.decodeGroupMetadataRow(row);
        assertThat(decoded).isEqualTo(record).hasSameHashCodeAs(record);
        PersistedBucketSet orders =
                decoded.getMembers().get(0).getAssignments().get(0).getBucketSets().get(0);
        assertThat(orders.getAssignmentEpochs()).isEqualTo(ImmutableMap.of(0, 3, 3, 2));
        PersistedBucketSet waiting =
                decoded.getMembers().get(1).getAssignments().get(0).getBucketSets().get(0);
        assertThat(waiting.getAssignmentEpochs()).isEmpty();
        List<PersistedBucketSet> buckets =
                decoded.getMembers().get(0).getAssignments().get(1).getBucketSets();
        assertThat(buckets.get(0).getTargetIds()).isEqualTo(buckets.get(0).getAssigned());
        assertThat(buckets.get(1).getTargetIds()).isEmpty();
    }

    @Test
    void testAssignmentsGroupByTableIdPathAndPartitionId() {
        TablePath path = TablePath.of("db", "orders");
        PersistedBucketSet current =
                new PersistedBucketSet(
                        7L, "p7", singletonList(3), emptyList(), emptyList(), singletonMap(3, 2));
        PersistedBucketSet pending =
                new PersistedBucketSet(
                        7L, "p7", emptyList(), singletonList(4), emptyList(), singletonMap(4, 1));
        PersistedBucketSet target =
                new PersistedBucketSet(
                        7L, "p7", emptyList(), emptyList(), singletonList(3), emptyMap());
        List<PersistedTableAssignment> assignments =
                asList(
                        assignment(42L, path, current),
                        assignment(42L, path, pending),
                        assignment(42L, path, target),
                        assignment(42L, TablePath.of("db", "renamed"), current),
                        assignment(43L, path, target));
        PersistedMember member = member("worker", path, assignments);
        ConsumerGroupMetadataRecord group =
                ConsumerGroupMetadataRecord.of(
                        GroupId.of("grouped"), 1, 1, "uniform", 5L, singletonList(member));

        InternalRow row = decode(offsetSchema.encodeGroupMetadataRow(group));
        InternalArray tables = row.getArray(11).getRow(0, 12).getArray(10);
        assertThat(tables.size()).isEqualTo(3);
        InternalArray partitions = tables.getRow(0, 3).getArray(2);
        assertThat(partitions.size()).isOne();
        InternalRow merged = partitions.getRow(0, 6);
        assertThat(merged.getArray(2).toIntArray()).containsExactly(3);
        assertThat(merged.getArray(3).toIntArray()).containsExactly(4);
        assertThat(merged.isNullAt(4)).isTrue();
        assertThat(member.getAssignments().get(0).getBucketSets())
                .extracting(PersistedBucketSet::getAssignmentEpochs)
                .containsExactly(ImmutableMap.of(3, 2, 4, 1));
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(row)).isEqualTo(group);
    }

    @Test
    void testMergeRejectsConflictingEpochsForTheSameBucket() {
        PersistedBucketSet first =
                new PersistedBucketSet(
                        7L, "p7", singletonList(3), emptyList(), emptyList(), singletonMap(3, 1));
        PersistedBucketSet later =
                new PersistedBucketSet(
                        7L, "p7", singletonList(3), emptyList(), emptyList(), singletonMap(3, 2));
        assertThat(first).isNotEqualTo(later);
        assertThat(first.merge(first)).isEqualTo(first);
        assertThatThrownBy(() -> first.merge(later)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testTargetOnlyEpochCannotReplacePendingRevocationEpoch() {
        TablePath path = TablePath.of("db", "orders");
        PersistedBucketSet buckets =
                new PersistedBucketSet(
                        -1L,
                        null,
                        singletonList(0),
                        singletonList(3),
                        asList(0, 2),
                        ImmutableMap.of(0, 3, 2, 4));
        PersistedMember member =
                member("worker", path, singletonList(assignment(42L, path, buckets)));
        ConsumerGroupMetadataRecord group =
                ConsumerGroupMetadataRecord.of(
                        GroupId.of("invalid"), 5, 5, "uniform", 5L, singletonList(member));
        assertThatThrownBy(() -> offsetSchema.encodeGroupMetadataRow(group))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Assignment epochs");
    }

    @Test
    void testManagedGroupWithoutMembersRetainsEmptyArray() {
        ConsumerGroupMetadataRecord empty =
                ConsumerGroupMetadataRecord.of(
                        GroupId.of("empty"), 2, 2, "uniform", 5L, emptyList());
        InternalRow row = decode(offsetSchema.encodeGroupMetadataRow(empty));
        assertThat(row.getArray(11).size()).isZero();
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(row)).isEqualTo(empty);
    }

    @Test
    void testSnapshotsDoNotExposeMutableCollections() {
        List<Integer> ids = new ArrayList<>(asList(1, 2));
        Map<Integer, Integer> epochs = new HashMap<>(ImmutableMap.of(1, 4, 2, 3));
        PersistedBucketSet buckets =
                new PersistedBucketSet(-1L, null, ids, emptyList(), ids, epochs);
        ids.clear();
        epochs.clear();
        assertThat(buckets.getAssigned()).containsExactly(1, 2);
        assertThat(buckets.getTargetIds()).containsExactly(1, 2);
        assertThat(buckets.getAssignmentEpochs()).isEqualTo(ImmutableMap.of(1, 4, 2, 3));
        assertThat(buckets.getAssignmentEpochs()).isUnmodifiable();

        GroupId groupId = GroupId.of("snapshot");
        List<PersistedMember> members = new ArrayList<>(managedGroup(groupId).getMembers());
        ConsumerGroupMetadataRecord record =
                ConsumerGroupMetadataRecord.of(groupId, 1, 1, "uniform", 1L, members);
        members.clear();
        assertThat(record.getMembers()).hasSize(2);

        PersistedMember member = record.getMembers().get(0);
        assertThat(buckets.getAssigned()).isUnmodifiable();
        assertThat(record.getMembers()).isUnmodifiable();
        assertThat(member.getSubscribedTables()).isUnmodifiable();
        assertThat(member.getAssignments()).isUnmodifiable();
        assertThat(member.getAssignments().get(0).getBucketSets()).isUnmodifiable();
    }

    @Test
    void testNonPartitionedBucketsCannotHaveAPartitionName() {
        assertThatThrownBy(
                        () ->
                                new PersistedBucketSet(
                                        -1L,
                                        "day=1",
                                        emptyList(),
                                        emptyList(),
                                        emptyList(),
                                        emptyMap()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("partition ID and name");
    }

    @Test
    void testLegacyAndCurrentSimpleGroupRowsDecodeIdentically() {
        GroupId groupId = GroupId.of("simple-group");
        ConsumerGroupMetadataRecord simple = ConsumerGroupMetadataRecord.simple(groupId);
        byte[] legacy = legacyValue(2, groupId.getGroupId(), -1L, -1L, -1, -1L, null);
        InternalRow decoded = decoder.decodeValue(legacy).row;
        assertThat(decoded.getFieldCount()).isEqualTo(7);
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(decoded)).isEqualTo(simple);

        InternalRow current = decode(offsetSchema.encodeGroupMetadataRow(groupId));
        assertStoredRow(
                current,
                row(2, "simple-group", -1L, -1L, -1, -1L, null, null, null, null, null, null));
        assertThat(ConsumerOffsetSchema.decodeGroupMetadataRow(current)).isEqualTo(simple);
    }

    @Test
    void testOmittedAndEmptyMetadataHaveDistinctEncodings() {
        CompactedRow absent =
                offsetSchema.encodeOffsetRow(
                        GroupId.of("g"), 1L, null, 0, new ConsumerOffsetAndMetadata(1L, null));
        int absentSize = absent.getSizeInBytes();
        assertThat(decode(absent).isNullAt(6)).isTrue();

        CompactedRow empty =
                offsetSchema.encodeOffsetRow(
                        GroupId.of("g"), 1L, null, 0, new ConsumerOffsetAndMetadata(1L, ""));
        assertThat(decode(empty).getString(6).toString()).isEmpty();
        assertThat(empty.getSizeInBytes()).isEqualTo(absentSize + 1);
    }

    @Test
    void testNullPartitionIdEncodesAsMinusOneSentinel() {
        // Non-partitioned table: partitionId == null materializes as -1 (PK is NOT NULL).
        CompactedRow row =
                offsetSchema.encodeOffsetRow(
                        GroupId.of("g"), 1L, null, 0, new ConsumerOffsetAndMetadata(5L, ""));
        assertThat(decode(row).getLong(3)).isEqualTo(-1L);

        // Partition id 0 is a valid partition id and must survive the round-trip unchanged.
        CompactedRow zeroPartition =
                offsetSchema.encodeOffsetRow(
                        GroupId.of("g"), 1L, 0L, 0, new ConsumerOffsetAndMetadata(5L, ""));
        assertThat(decode(zeroPartition).getLong(3)).isEqualTo(0L);
    }

    @Test
    void testEncodeOffsetKeyMatchesRowKeyEncoding() {
        GroupId group = GroupId.of("my-group");
        CompactedRow row = offsetRow(group, 100L, "");
        assertThat(offsetSchema.encodeOffsetKey(group, 42L, 7L, 3))
                .isEqualTo(offsetSchema.encodeOffsetKey(row));
    }

    @Test
    void testOffsetCommitPrefixIsBytePrefixOfFullKey() {
        for (GroupId group : GROUP_IDS) {
            byte[] prefix = offsetSchema.encodeOffsetCommitPrefix(group);
            assertThat(prefix).isNotEmpty();
            assertThat(offsetSchema.encodeOffsetKey(group, 1L, null, 0)).startsWith(prefix);
            assertThat(offsetSchema.encodeOffsetKey(group, 2L, 99L, 5)).startsWith(prefix);
        }
    }

    @Test
    void testDifferentGroupsPrefixesDoNotCrossMatch() {
        byte[] prefixA = offsetSchema.encodeOffsetCommitPrefix(GroupId.of("group-a"));
        byte[] keyB = offsetSchema.encodeOffsetKey(GroupId.of("group-b"), 1L, null, 0);
        assertThat(Arrays.copyOf(keyB, prefixA.length)).isNotEqualTo(prefixA);
    }

    @Test
    void testGroupBucketKeyMatchesStandardBucketKeyEncoder() {
        KeyEncoder encoder =
                KeyEncoder.ofBucketKeyEncoder(ROW_TYPE, singletonList("group_id"), null);
        for (GroupId group : GROUP_IDS) {
            assertThat(offsetSchema.encodeGroupBucketKey(group))
                    .as("bucket key for %s", group)
                    .isEqualTo(encoder.encodeKey(offsetRow(group, -1L, "")));
        }
    }

    @Test
    void testOffsetCommitPrefixMatchesRecordTypeAndGroupEncoder() {
        KeyEncoder encoder =
                KeyEncoder.ofBucketKeyEncoder(ROW_TYPE, asList("record_type", "group_id"), null);
        for (GroupId group : GROUP_IDS) {
            assertThat(offsetSchema.encodeOffsetCommitPrefix(group))
                    .as("offset-commit prefix for %s", group)
                    .isEqualTo(encoder.encodeKey(offsetRow(group, -1L, "")));
        }
    }

    @Test
    void testBucketForIsDeterministicAndInRange() {
        int bucketCount = 50;
        for (GroupId group : GROUP_IDS) {
            assertThat(offsetSchema.bucketFor(group, bucketCount))
                    .as("bucket for %s", group)
                    .isBetween(0, bucketCount - 1)
                    .isEqualTo(offsetSchema.bucketFor(group, bucketCount));
        }
    }

    @Test
    void testSharedSchemaEncodesRowsAndKeysAcrossThreads() throws Exception {
        int threads = 8;
        int iterations = 128;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch rowsReady = new CountDownLatch(threads);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                GroupId groupId = GroupId.of("group-" + i);
                byte[] expectedKey = offsetSchema.encodeOffsetKey(groupId, 42L, 7L, 3);
                byte[] expectedPrefix = offsetSchema.encodeOffsetCommitPrefix(groupId);
                futures.add(
                        executor.submit(
                                () -> {
                                    for (int j = 0; j < iterations; j++) {
                                        CompactedRow row = offsetRow(groupId, j, "");
                                        if (j == 0) {
                                            rowsReady.countDown();
                                            assertThat(rowsReady.await(30, TimeUnit.SECONDS))
                                                    .isTrue();
                                        }
                                        assertThat(offsetSchema.encodeOffsetCommitPrefix(groupId))
                                                .isEqualTo(expectedPrefix);
                                        assertThat(offsetSchema.encodeOffsetKey(row))
                                                .isEqualTo(expectedKey);
                                        assertThat(row.getLong(5)).isEqualTo(j);
                                    }
                                    return null;
                                }));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private CompactedRow offsetRow(GroupId groupId, long offset, String metadata) {
        return offsetSchema.encodeOffsetRow(
                groupId, 42L, 7L, 3, new ConsumerOffsetAndMetadata(offset, metadata));
    }

    private InternalRow decode(CompactedRow row) {
        return decoder.decodeValue(ValueEncoder.encodeValue(SCHEMA_ID, row)).row;
    }

    // Compare the physical columns independently of the group decoder, including nested rows.
    private static void assertStoredRow(InternalRow actual, GenericRow expected) {
        assertThat(actual.getFieldCount()).isEqualTo(expected.getFieldCount());
        for (int i = 0; i < expected.getFieldCount(); i++) {
            InternalRow.FieldGetter getter =
                    InternalRow.createDeepFieldGetter(ROW_TYPE.getTypeAt(i), i, true);
            assertThat(getter.getFieldOrNull(actual))
                    .as(ROW_TYPE.getFieldNames().get(i))
                    .isEqualTo(expected.getField(i));
        }
    }
}
