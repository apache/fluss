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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.ConsumerGroupDescription;
import org.apache.fluss.client.admin.MemberDescription;
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.MultiTableRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.MultiTableWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.StaleMemberEpochException;
import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.client.table.writer.MultiTableWriteRecord.forAppend;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises cooperative handoff, committed positions and table generations over real RPCs. */
class ConsumerGroupRebalanceITCase {

    private static final Duration POLL = Duration.ofMillis(50);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setPreserveSystemTables(true)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.OFFSETS_TABLE_NUM_BUCKETS, 1)
                                    .set(ConfigOptions.OFFSETS_TABLE_REPLICATION_FACTOR, 1)
                                    .set(
                                            ConfigOptions.CONSUMER_GROUP_HEARTBEAT_INTERVAL,
                                            Duration.ofMillis(100)))
                    .build();

    private final TestTableNames names = new TestTableNames();
    private final String groupId = names.tableName("rebalance");
    private final TablePath source = names.tablePath("fluss", "source");
    private Connection producer;
    private Admin admin;

    @BeforeEach
    void setUp() {
        producer = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
        admin = producer.getAdmin();
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            admin.close();
        } finally {
            producer.close();
        }
    }

    @Test
    void testSingleTableHandoffWithBufferedRecords() throws Exception {
        long tableId = createTable(source, 4);
        Set<TableBucket> all =
                IntStream.range(0, 4)
                        .mapToObj(id -> new TableBucket(tableId, id))
                        .collect(Collectors.toSet());
        append(source, 0, 64);
        RecordingListener firstEvents;
        RecordingListener secondEvents = new RecordingListener();
        List<Integer> ids = new ArrayList<>();
        try (Connection group = groupConnection(true);
                Table table = group.getTable(source);
                LogScanner first = table.newScan().createLogScanner();
                TypedLogScanner<IdRow> second =
                        table.newScan().createTypedLogScanner(IdRow.class)) {
            firstEvents =
                    new RecordingListener() {
                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsRevoked(Collection<TableBucket> buckets) {
                            super.onBucketsRevoked(buckets);
                            assertThat(first.assignment()).containsAll(buckets);
                            Map<TableBucket, OffsetMetadata> positions =
                                    buckets.stream()
                                            .collect(
                                                    Collectors.toMap(
                                                            bucket -> bucket,
                                                            bucket ->
                                                                    new OffsetMetadata(
                                                                            first.position(
                                                                                    bucket))));
                            // The automatic commit must precede the callback. The owner must still
                            // accept an explicit commit at the old epoch until the callback
                            // returns.
                            assertThat(first.committed(positions.keySet())).isEqualTo(positions);
                            first.commitSync(positions);
                        }
                    };
            first.consume(firstEvents);
            readUntil(first, ids, 64);
            assertThat(first.assignment()).isEqualTo(all);
            assertThat(firstEvents.assigned).containsExactly(all);
            assertThat(first.committed(all)).isEmpty();

            // Leave part of a fetch buffered while the owner requests a transfer. The first
            // scanner's heartbeat must continue even though its application thread is idle.
            append(source, 64, 128);
            readUntil(first, ids, 65);
            assertThat(ids).hasSizeLessThan(128);
            second.consume(secondEvents);
            waitUntil(
                    () -> {
                        assertThat(second.poll(POLL)).isEmpty();
                        Collection<MemberDescription> members = members();
                        return members.size() == 2
                                && members.stream()
                                                .mapToInt(m -> m.getCurrentAssignment().size())
                                                .sum()
                                        == 2;
                    },
                    TIMEOUT,
                    "The owner did not request a cooperative transfer");
            assertThat(firstEvents.revoked).isEmpty();
            assertThat(first.assignment()).isEqualTo(all);

            waitUntil(
                    () -> {
                        first.poll(POLL).forEach(record -> ids.add(record.getRow().getInt(0)));
                        second.poll(POLL).forEach(record -> ids.add(record.getValue().id));
                        return ids.size() >= 128 && second.assignment().size() == 2;
                    },
                    TIMEOUT,
                    "The two scanners did not finish the handoff");
            Set<TableBucket> transferred = second.assignment();
            assertThat(first.assignment()).hasSize(2).doesNotContainAnyElementsOf(transferred);
            assertThat(firstEvents.revoked).containsExactly(transferred);
            assertThat(firstEvents.assigned).containsExactly(all);
            assertThat(secondEvents.assigned).containsExactly(transferred);
            // The periodic commit interval is longer than the test, so retained buckets
            // should still have no committed offset.
            Map<TableBucket, OffsetMetadata> committed = second.committed(all, TIMEOUT);
            assertThat(committed.keySet()).isEqualTo(transferred);
            transferred.forEach(
                    bucket ->
                            assertThat(second.position(bucket))
                                    .isGreaterThanOrEqualTo(committed.get(bucket).getOffset()));
            assertIds(ids, 128);

            second.stopConsume();
            assertThat(second.assignment()).isEmpty();
            assertThat(secondEvents.revoked).containsExactly(transferred);
            waitUntil(
                    () -> {
                        assertThat(first.poll(POLL)).isEmpty();
                        return first.assignment().equals(all);
                    },
                    TIMEOUT,
                    "The remaining scanner did not reacquire the released buckets");
            assertThat(firstEvents.assigned).containsExactly(all, transferred);
            assertThat(firstEvents.revoked).containsExactly(transferred);
            append(source, 128, 192);
            readUntil(first, ids, 192);
            assertIds(ids, 192);
        }
        assertThat(firstEvents.revoked).hasSize(2).last().isEqualTo(all);
        assertThat(members()).isEmpty();
        assertThat(
                        admin.listConsumerGroupOffsets(groupId).get().values().stream()
                                .mapToLong(OffsetMetadata::getOffset)
                                .sum())
                .isEqualTo(192);
    }

    @Test
    void testSeekOnAssignmentAndCommitOnRevocation() throws Exception {
        TableBucket bucket = new TableBucket(createTable(source, 1), 0);
        append(source, 0, 8);
        try (Connection group = groupConnection(false);
                Table table = group.getTable(source);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.consume(
                    new ConsumerRebalanceListener() {
                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsRevoked(Collection<TableBucket> buckets) {
                            assertThat(buckets).containsExactly(bucket);
                            assertThat(scanner.assignment()).containsExactly(bucket);
                            scanner.commitSync();
                        }

                        /** {@inheritDoc} */
                        @Override
                        public void onBucketsAssigned(Collection<TableBucket> buckets) {
                            assertThat(buckets).containsExactly(bucket);
                            scanner.seek(bucket, 2L);
                        }
                    });
            List<Integer> ids = new ArrayList<>();
            readUntil(scanner, ids, 3);
            assertThat(ids).containsExactly(2, 3, 4);
            assertThat(scanner.position(bucket)).isEqualTo(5);
            scanner.commitSync();
            scanner.seekToBeginning(Collections.emptySet());
            assertThat(scanner.position(bucket)).isZero();
            ids.clear();
            readUntil(scanner, ids, 3);
            assertThat(ids).containsExactly(0, 1, 2);
            scanner.seekToEnd(Collections.emptySet());
            assertThat(scanner.position(bucket)).isEqualTo(8);
            assertThat(scanner.committed(scanner.assignment()))
                    .containsEntry(bucket, new OffsetMetadata(5));
            append(source, 8, 9);
            readUntil(scanner, ids, 4);
            assertThat(ids).containsExactly(0, 1, 2, 8);
            scanner.stopConsume();
            assertThat(scanner.assignment()).isEmpty();
            assertThatThrownBy(() -> scanner.position(bucket))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(members()).isEmpty();
            assertThat(admin.listConsumerGroupOffsets(groupId).get())
                    .containsEntry(bucket, new OffsetMetadata(9));
        }
    }

    @Test
    void testMultiTableScannerSwitchesBetweenManualAndManagedConsumption() throws Exception {
        TablePath partitioned = names.tablePath("fluss", "partitioned");
        TableBucket partition = createPartitionedTable(partitioned);
        TableBucket bucket = new TableBucket(createTable(source, 1), 0);
        append(source, 0, 1);
        try (Connection group = groupConnection(false);
                MultiTableLogScanner scanner = multiScanner(group)) {
            scanner.subscribe(source, 0, 0L);
            assertThat(scanner.poll(TIMEOUT))
                    .extracting(MultiTableRecord::logOffset)
                    .containsExactly(0L);
            scanner.commitSync();
            scanner.subscribe(partitioned, partition.getPartitionId(), 0, 0L);
            scanner.unsubscribe(source, 0);
            assertThatThrownBy(() -> scanner.consume(Collections.singleton(source)))
                    .isInstanceOf(IllegalStateException.class);
            scanner.unsubscribe(partitioned, partition.getPartitionId(), 0);
            assertThat(scanner.assignment()).isEmpty();

            append(source, 1, 2);
            scanner.consume(Collections.singleton(source));
            assertThatThrownBy(() -> scanner.subscribe(source, 0, 0L))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(scanner.poll(TIMEOUT))
                    .extracting(MultiTableRecord::logOffset)
                    .containsExactly(1L);
            assertThat(scanner.assignment()).containsExactly(bucket);
            assertThatThrownBy(
                            () ->
                                    scanner.commitSync(
                                            Collections.singletonMap(
                                                    partition, new OffsetMetadata(0L))))
                    .isInstanceOf(StaleMemberEpochException.class);
            scanner.commitSync();
            scanner.stopConsume();
            assertThat(scanner.assignment()).isEmpty();
            assertThat(scanner.subscription()).isEmpty();
            assertThat(members()).isEmpty();

            append(source, 2, 3);
            scanner.subscribeFromCommittedOffset(source, 0);
            assertThat(scanner.poll(TIMEOUT))
                    .extracting(MultiTableRecord::logOffset)
                    .containsExactly(2L);
            scanner.commitSync();
            assertThat(admin.listConsumerGroupOffsets(groupId).get())
                    .containsOnlyKeys(bucket)
                    .containsEntry(bucket, new OffsetMetadata(3L));
            assertThat(members()).isEmpty();
        }
    }

    @Test
    void testMultiTableHandoffAndSubscriptionChange() throws Exception {
        TablePath partitioned = names.tablePath("fluss", "partitioned");
        TableBucket plain = new TableBucket(createTable(source, 1), 0);
        TableBucket partition = createPartitionedTable(partitioned);
        List<TablePath> tables = Arrays.asList(source, partitioned);
        RecordingListener events = new RecordingListener();
        append(source, 0, 1);
        append(partitioned, 1, 2);
        try (Connection group = groupConnection(true);
                MultiTableLogScanner first = multiScanner(group)) {
            first.consume(tables, events);
            assertThat(first.subscription()).containsExactlyInAnyOrderElementsOf(tables);
            List<MultiTableRecord> records = new ArrayList<>();
            waitUntil(
                    () -> {
                        first.poll(POLL).forEach(records::add);
                        return records.size() >= 2;
                    },
                    TIMEOUT,
                    "Both tables should be readable");
            assertThat(first.assignment()).containsExactlyInAnyOrder(plain, partition);
            try (MultiTableLogScanner second = multiScanner(group)) {
                second.consume(tables);
                waitUntil(
                        () -> {
                            assertThat(first.poll(POLL)).isEmpty();
                            assertThat(second.poll(POLL)).isEmpty();
                            return first.assignment().size() == 1
                                    && second.assignment().size() == 1;
                        },
                        TIMEOUT,
                        "The two scanners did not split the tables");
                assertThat(first.assignment()).doesNotContainAnyElementsOf(second.assignment());
                assertThat(events.revoked).containsExactly(second.assignment());
                append(source, 2, 3);
                append(partitioned, 3, 4);
                waitUntil(
                        () -> {
                            first.poll(POLL).forEach(records::add);
                            second.poll(POLL).forEach(records::add);
                            return records.size() >= 4;
                        },
                        TIMEOUT,
                        "Both members should resume at their previous positions");
                assertThat(records)
                        .extracting(r -> r.getRow().getInt(0))
                        .containsExactlyInAnyOrder(0, 1, 2, 3);
            }
            waitUntil(
                    () -> {
                        assertThat(first.poll(POLL)).isEmpty();
                        return first.assignment().size() == 2;
                    },
                    TIMEOUT,
                    "Closing a member should release its assignment");
            assertThat(first.position(plain)).isEqualTo(2);
            assertThat(first.position(partition)).isEqualTo(2);
            first.seekToBeginning(Collections.singleton(partition));
            assertThat(first.position(partition)).isZero();
            assertThat(first.position(plain)).isEqualTo(2);
            first.seekToEnd(Collections.emptySet());
            assertThat(first.position(partition)).isEqualTo(2);
            first.consume(Collections.singleton(partitioned), events);
            waitUntil(
                    () -> {
                        assertThat(first.poll(POLL)).isEmpty();
                        return first.assignment().equals(Collections.singleton(partition));
                    },
                    TIMEOUT,
                    "The subscription change should revoke only the plain table");
            assertThat(first.subscription()).containsExactly(partitioned);
            assertThat(events.revoked).hasSize(2).last().isEqualTo(Collections.singleton(plain));
            first.stopConsume();
            assertThat(first.assignment()).isEmpty();
            assertThat(first.subscription()).isEmpty();
            assertThat(members()).isEmpty();

            first.consume(Collections.singleton(partitioned));
            waitUntil(
                    () -> {
                        assertThat(first.poll(POLL)).isEmpty();
                        return first.assignment().contains(partition);
                    },
                    TIMEOUT,
                    "The scanner did not rejoin after stopConsume()");
            assertThat(first.position(partition)).isEqualTo(2);
            first.consume(Collections.emptyList());
            assertThat(first.assignment()).isEmpty();
            assertThat(first.subscription()).isEmpty();
            assertThat(members()).isEmpty();
        }
    }

    @Test
    void testUnsupportedNonPartitionedRescaleKeepsLiveAssignment() throws Exception {
        TableBucket original = new TableBucket(createTable(source, 1), 0);
        RecordingListener events = new RecordingListener();
        List<Integer> ids = new ArrayList<>();
        append(source, 0, 1);
        try (Connection group = groupConnection(false);
                Table table = group.getTable(source);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.consume(events);
            readUntil(scanner, ids, 1);
            ConsumerGroupDescription before = describe();
            assertThatThrownBy(
                            () ->
                                    admin.alterTable(
                                                    source,
                                                    Collections.singletonList(
                                                            TableChange.modifyBucketCount(3)),
                                                    false)
                                            .get())
                    .rootCause()
                    .isInstanceOf(InvalidAlterTableException.class)
                    .hasMessageContaining("non-partitioned");
            assertThat(admin.getTableInfo(source).get().getBucketCountEpoch())
                    .isEqualTo(table.getTableInfo().getBucketCountEpoch());
            append(source, 1, 2);
            readUntil(scanner, ids, 2);
            assertThat(ids).containsExactly(0, 1);
            assertThat(describe()).isEqualTo(before);
            assertThat(scanner.assignment()).containsExactly(original);
            assertThat(events.assigned).containsExactly(Collections.singleton(original));
            assertThat(events.revoked).isEmpty();
        }
    }

    @Test
    void testPartitionRescaleAndDrop() throws Exception {
        TableBucket retained = createPartitionedTable(source);
        RecordingListener events = new RecordingListener();
        List<Integer> ids = new ArrayList<>();
        append(source, 0, 1);
        try (Connection group = groupConnection(true);
                Table table = group.getTable(source);
                LogScanner scanner = table.newScan().createLogScanner()) {
            scanner.consume(events);
            readUntil(scanner, ids, 1);
            int groupEpoch = describe().getGroupEpoch();
            long epoch = table.getTableInfo().getBucketCountEpoch();
            admin.alterTable(
                            source,
                            Collections.singletonList(TableChange.modifyBucketCount(3)),
                            false)
                    .get();
            assertThat(admin.getTableInfo(source).get().getBucketCountEpoch()).isEqualTo(epoch + 1);
            PartitionInfo added = addPartition(source, "p2");
            assertThat(added.getBucketCount()).isEqualTo(3);
            Set<TableBucket> newBuckets = new HashSet<>();
            // Route one record to each new bucket independently of the writer's hash function.
            try (MultiTableWriter writer =
                    producer.getMultiTable().newMultiTableWrite().createWriter()) {
                for (int bucket = 0; bucket < added.getBucketCount(); bucket++) {
                    newBuckets.add(
                            new TableBucket(retained.getTableId(), added.getPartitionId(), bucket));
                    writer.write(
                                    forAppend(
                                            source,
                                            GenericRow.of(
                                                    bucket + 1, BinaryString.fromString("p2")),
                                            table.getTableInfo().getSchemaId(),
                                            bucket))
                            .get();
                }
            }
            append(source, 4, 5);
            readUntil(scanner, ids, 5);
            assertIds(ids, 5);
            // Changing the default bucket count alone must not rebalance existing partitions.
            assertThat(describe().getGroupEpoch()).isEqualTo(groupEpoch + 1);
            assertThat(scanner.assignment()).hasSize(4).contains(retained).containsAll(newBuckets);
            assertThat(events.assigned)
                    .containsExactly(Collections.singleton(retained), newBuckets);
            assertThat(events.revoked).isEmpty();
            for (TableBucket bucket : newBuckets) {
                assertThat(scanner.position(bucket)).isOne();
            }

            admin.dropPartition(source, partitionSpec("p2"), false).get();
            waitUntil(
                    () -> {
                        assertThat(scanner.poll(POLL)).isEmpty();
                        return scanner.assignment().equals(Collections.singleton(retained))
                                && describe().getState() == ConsumerGroupState.STABLE;
                    },
                    TIMEOUT,
                    "Dropped partition was not released");
            assertThat(describe().getGroupEpoch()).isEqualTo(groupEpoch + 2);
            assertThat(events.revoked).containsExactly(newBuckets);
            assertThat(events.assigned).hasSize(2);
            assertThat(scanner.position(retained)).isEqualTo(2);
            assertThat(members())
                    .singleElement()
                    .satisfies(
                            member ->
                                    assertThat(member.getCurrentAssignment())
                                            .containsExactly(retained));
            append(source, 5, 6);
            readUntil(scanner, ids, 6);
            assertIds(ids, 6);
        }
    }

    @Test
    void testStandbysAcquireNewAndReleasedPartitions() throws Exception {
        TableBucket original = createPartitionedTable(source);
        List<Integer> ids = new ArrayList<>();
        append(source, 0, 1);
        try (Connection group = groupConnection(true);
                Table table = group.getTable(source);
                LogScanner active = table.newScan().createLogScanner();
                LogScanner second = table.newScan().createLogScanner();
                LogScanner third = table.newScan().createLogScanner()) {
            RecordingListener activeEvents = new RecordingListener();
            active.consume(activeEvents);
            readUntil(active, ids, 1);
            second.consume();
            third.consume();
            waitUntil(
                    () -> {
                        assertThat(second.poll(POLL)).isEmpty();
                        assertThat(third.poll(POLL)).isEmpty();
                        ConsumerGroupDescription groupState = describe();
                        return groupState.getMembers().size() == 3
                                && groupState.getState() == ConsumerGroupState.STABLE;
                    },
                    TIMEOUT,
                    "Standbys did not join");
            assertThat(second.assignment()).isEmpty();
            assertThat(third.assignment()).isEmpty();
            assertThat(members())
                    .filteredOn(member -> member.getCurrentAssignment().isEmpty())
                    .hasSize(2);

            int beforeAdd = describe().getGroupEpoch();
            PartitionInfo partition = addPartition(source, "p2");
            TableBucket added =
                    new TableBucket(original.getTableId(), partition.getPartitionId(), 0);
            waitUntil(
                    () -> {
                        assertThat(active.poll(POLL)).isEmpty();
                        assertThat(second.poll(POLL)).isEmpty();
                        assertThat(third.poll(POLL)).isEmpty();
                        return second.assignment().size() + third.assignment().size() == 1
                                && describe().getState() == ConsumerGroupState.STABLE;
                    },
                    TIMEOUT,
                    "No standby picked up the new partition");
            LogScanner promoted = second.assignment().isEmpty() ? third : second;
            LogScanner standby = promoted == second ? third : second;
            assertThat(promoted.assignment()).containsExactly(added);
            assertThat(describe().getGroupEpoch()).isEqualTo(beforeAdd + 1);
            assertThat(active.assignment()).containsExactly(original);
            assertThat(activeEvents.revoked).isEmpty();
            active.stopConsume();
            append(source, 1, 2);
            readUntil(standby, ids, 2);
            assertThat(standby.assignment()).containsExactly(original);
            assertThat(promoted.assignment()).containsExactly(added);
            assertThat(standby.position(original)).isEqualTo(2);
            assertThat(ids).containsExactly(0, 1);
            assertThat(describe().getGroupEpoch()).isEqualTo(beforeAdd + 2);
        }
    }

    @Test
    void testRecreationInvalidatesBoundScanners() throws Exception {
        long original = createTable(source, 2);
        try (Connection group = groupConnection(true);
                Table table = group.getTable(source);
                LogScanner scanner = table.newScan().createLogScanner();
                TypedLogScanner<IdRow> typed = table.newScan().createTypedLogScanner(IdRow.class)) {
            scanner.consume();
            typed.consume();
            waitUntil(
                    () -> {
                        scanner.poll(POLL);
                        typed.poll(POLL);
                        return scanner.assignment().size() == 1 && typed.assignment().size() == 1;
                    },
                    TIMEOUT,
                    "Both scanners should bind to the original table");
            admin.dropTable(source, false).get();
            assertThat(createTable(source, 2)).isNotEqualTo(original);
            awaitInvalidation(() -> scanner.poll(POLL));
            awaitInvalidation(() -> typed.poll(POLL));
            assertThat(scanner.assignment()).isEmpty();
            assertThat(typed.assignment()).isEmpty();
            assertThat(members()).isEmpty();
        }
    }

    @Test
    void testMultiTableRecreationKeepsOtherTableAssigned() throws Exception {
        TablePath other = names.tablePath("fluss", "other");
        TableBucket original = new TableBucket(createTable(source, 1), 0);
        TableBucket retained = new TableBucket(createTable(other, 1), 0);
        RecordingListener events = new RecordingListener();
        append(source, 0, 1);
        append(other, 1, 2);
        try (Connection group = groupConnection(true);
                MultiTableLogScanner scanner = multiScanner(group)) {
            scanner.consume(Arrays.asList(source, other), events);
            List<MultiTableRecord> records = new ArrayList<>();
            waitUntil(
                    () -> {
                        scanner.poll(POLL).forEach(records::add);
                        return records.size() >= 2;
                    },
                    TIMEOUT,
                    "The initial generation was not read");
            scanner.commitSync();
            admin.dropTable(source, false).get();
            TableBucket replacement = new TableBucket(createTable(source, 1), 0);
            assertThat(replacement).isNotEqualTo(original);
            append(source, 2, 3);
            append(other, 3, 4);
            records.clear();
            waitUntil(
                    () -> {
                        scanner.poll(POLL).forEach(records::add);
                        return records.size() >= 2;
                    },
                    TIMEOUT,
                    "The scanner did not pick up the recreated table");
            assertThat(records)
                    .extracting(r -> r.getRow().getInt(0))
                    .containsExactlyInAnyOrder(2, 3);
            assertThat(records)
                    .filteredOn(r -> r.getTablePath().equals(source))
                    .singleElement()
                    .satisfies(
                            r -> {
                                assertThat(r.getTableId()).isEqualTo(replacement.getTableId());
                                assertThat(r.logOffset()).isZero();
                            });
            assertThat(scanner.assignment()).containsExactlyInAnyOrder(replacement, retained);
            assertThat(scanner.position(retained)).isEqualTo(2);
            assertThat(events.revoked).containsExactly(Collections.singleton(original));
            assertThat(events.assigned)
                    .hasSize(2)
                    .last()
                    .isEqualTo(Collections.singleton(replacement));
        }
    }

    private Connection groupConnection(boolean autoCommit) {
        return ConnectionFactory.createConnection(
                CLUSTER.getClientConfig()
                        .set(ConfigOptions.CLIENT_CONSUMER_GROUP_ID, groupId)
                        .set(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED, autoCommit)
                        .set(
                                ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_INTERVAL,
                                Duration.ofHours(1))
                        .set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 3));
    }

    private Collection<MemberDescription> members() throws Exception {
        return describe().getMembers();
    }

    private ConsumerGroupDescription describe() throws Exception {
        return admin.describeConsumerGroups(Collections.singleton(groupId))
                .describedGroup(groupId)
                .get(10, TimeUnit.SECONDS);
    }

    private long createTable(TablePath path, int buckets) throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                        .distributedBy(buckets, "id")
                        .build();
        admin.createTable(path, descriptor, false).get();
        CLUSTER.waitUntilTableReady(path);
        return admin.getTableInfo(path).get().getTableId();
    }

    private TableBucket createPartitionedTable(TablePath path) throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("pt", DataTypes.STRING())
                                        .build())
                        .distributedBy(1)
                        .partitionedBy("pt")
                        .build();
        admin.createTable(path, descriptor, false).get();
        long partitionId = addPartition(path, "p1").getPartitionId();
        return new TableBucket(admin.getTableInfo(path).get().getTableId(), partitionId, 0);
    }

    private PartitionInfo addPartition(TablePath path, String name) throws Exception {
        PartitionSpec spec = partitionSpec(name);
        admin.createPartition(path, spec, false).get();
        CLUSTER.waitUntilTableReady(path);
        return admin.listPartitionInfos(path, spec).get().get(0);
    }

    private static PartitionSpec partitionSpec(String name) {
        return new PartitionSpec(Collections.singletonMap("pt", name));
    }

    private void append(TablePath path, int start, int end) throws Exception {
        try (Table table = producer.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int id = start; id < end; id++) {
                writer.append(
                        table.getTableInfo().isPartitioned()
                                ? GenericRow.of(id, BinaryString.fromString("p1"))
                                : GenericRow.of(id));
            }
            writer.flush();
        }
    }

    private static MultiTableLogScanner multiScanner(Connection connection) {
        return connection.getMultiTable().newMultiTableScan().createLogScanner();
    }

    private static void readUntil(LogScanner scanner, List<Integer> ids, int count) {
        waitUntil(
                () -> {
                    scanner.poll(POLL).forEach(record -> ids.add(record.getRow().getInt(0)));
                    return ids.size() >= count;
                },
                TIMEOUT,
                "Expected at least " + count + " records");
    }

    private static void assertIds(List<Integer> ids, int count) {
        assertThat(ids)
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, count).boxed().collect(Collectors.toList()));
    }

    private static void awaitInvalidation(Runnable poll) {
        waitUntil(
                () -> {
                    try {
                        poll.run();
                        return false;
                    } catch (InvalidTableException expected) {
                        return true;
                    }
                },
                TIMEOUT,
                "The bound scanner did not report the invalidated table");
    }

    /** A nullable field for the typed scanner's POJO converter. */
    public static class IdRow {
        public Integer id;
    }

    private static class RecordingListener implements ConsumerRebalanceListener {
        private final Thread applicationThread = Thread.currentThread();
        private final List<Set<TableBucket>> assigned = new ArrayList<>();
        private final List<Set<TableBucket>> revoked = new ArrayList<>();

        /** {@inheritDoc} */
        @Override
        public void onBucketsRevoked(Collection<TableBucket> buckets) {
            assertThat(Thread.currentThread()).isSameAs(applicationThread);
            revoked.add(new HashSet<>(buckets));
        }

        /** {@inheritDoc} */
        @Override
        public void onBucketsAssigned(Collection<TableBucket> buckets) {
            assertThat(Thread.currentThread()).isSameAs(applicationThread);
            assigned.add(new HashSet<>(buckets));
        }

        /** {@inheritDoc} */
        @Override
        public void onBucketsLost(Collection<TableBucket> buckets) {
            assertThat(buckets)
                    .as("No buckets should be lost during cooperative handoff")
                    .isEmpty();
        }
    }
}
