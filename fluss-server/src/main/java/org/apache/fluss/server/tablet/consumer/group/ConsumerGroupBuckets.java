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
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbAssignedPartitionBuckets;
import org.apache.fluss.rpc.messages.PbAssignedTableBuckets;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema.NON_PARTITIONED_PARTITION_ID;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.fromTablePath;

/** Converts bucket ownership keys to and from heartbeat assignments and persisted bucket sets. */
final class ConsumerGroupBuckets {
    private ConsumerGroupBuckets() {}

    static Set<TableBucket> decode(List<PbAssignedTableBuckets> tables) {
        Set<TableBucket> buckets = new LinkedHashSet<>();
        for (PbAssignedTableBuckets table : tables) {
            for (int bucket : table.getBucketIds()) {
                buckets.add(new TableBucket(table.getTableId(), bucket));
            }
            for (PbAssignedPartitionBuckets partition : table.getPartitionsList()) {
                for (int bucket : partition.getBucketIds()) {
                    buckets.add(
                            new TableBucket(
                                    table.getTableId(), partition.getPartitionId(), bucket));
                }
            }
        }
        return buckets;
    }

    static void encode(
            Set<TableBucket> buckets,
            Map<Long, TablePath> paths,
            Supplier<PbAssignedTableBuckets> addTable) {
        Map<Long, PbAssignedTableBuckets> tables = new HashMap<>();
        Map<Long, PbAssignedPartitionBuckets> partitions = new HashMap<>();
        for (TableBucket bucket : buckets) {
            PbAssignedTableBuckets table =
                    tables.computeIfAbsent(
                            bucket.getTableId(),
                            id ->
                                    addTable.get()
                                            .setTableId(id)
                                            .setTablePath(fromTablePath(paths.get(id))));
            if (bucket.getPartitionId() == null) {
                table.addBucketId(bucket.getBucket());
            } else {
                partitions
                        .computeIfAbsent(
                                bucket.getPartitionId(),
                                id -> table.addPartition().setPartitionId(id))
                        .addBucketId(bucket.getBucket());
            }
        }
    }

    static List<PersistedTableAssignment> snapshot(
            ConsumerGroupMember member,
            Map<Long, TablePath> paths,
            Map<Long, String> partitionNames) {
        Map<Long, Map<Long, BucketIds>> tables = new LinkedHashMap<>();
        for (TableBucket bucket : member.assignedBuckets) {
            BucketIds ids = partition(tables, bucket);
            ids.assigned.add(bucket.getBucket());
            ids.epochs.put(bucket.getBucket(), member.assignmentEpoch(bucket));
        }
        for (TableBucket bucket : member.bucketsPendingRevocation) {
            BucketIds ids = partition(tables, bucket);
            ids.pending.add(bucket.getBucket());
            ids.epochs.put(bucket.getBucket(), member.assignmentEpoch(bucket));
        }
        boolean sameTarget = member.assignedBuckets.equals(member.targetBuckets);
        if (!sameTarget) {
            for (TableBucket bucket : member.targetBuckets) {
                partition(tables, bucket).target.add(bucket.getBucket());
            }
        }

        List<PersistedTableAssignment> assignments = new ArrayList<>(tables.size());
        for (Map.Entry<Long, Map<Long, BucketIds>> table : tables.entrySet()) {
            long tableId = table.getKey();
            List<PersistedBucketSet> sets = new ArrayList<>(table.getValue().size());
            for (Map.Entry<Long, BucketIds> partition : table.getValue().entrySet()) {
                Long id = partition.getKey();
                BucketIds ids = partition.getValue();
                sets.add(
                        new PersistedBucketSet(
                                id == null ? NON_PARTITIONED_PARTITION_ID : id,
                                id == null ? null : partitionNames.get(id),
                                ids.assigned,
                                ids.pending,
                                sameTarget ? ids.assigned : ids.target,
                                ids.epochs));
            }
            assignments.add(new PersistedTableAssignment(tableId, paths.get(tableId), sets));
        }
        return assignments;
    }

    private static BucketIds partition(Map<Long, Map<Long, BucketIds>> tables, TableBucket bucket) {
        return tables.computeIfAbsent(bucket.getTableId(), ignored -> new LinkedHashMap<>())
                .computeIfAbsent(bucket.getPartitionId(), ignored -> new BucketIds());
    }

    private static final class BucketIds {
        final List<Integer> assigned = new ArrayList<>();
        final List<Integer> pending = new ArrayList<>();
        final List<Integer> target = new ArrayList<>();
        final Map<Integer, Integer> epochs = new HashMap<>();
    }
}
