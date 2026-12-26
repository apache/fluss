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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableList;
import org.apache.fluss.utils.types.Tuple2;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A member's assignments for one table ID and path, grouped by partition. */
@Internal
public final class PersistedTableAssignment {
    private final long tableId;
    private final TablePath tablePath;
    private final List<PersistedBucketSet> bucketSets;

    /** Captures one bucket set per partition, including the non-partitioned sentinel. */
    public PersistedTableAssignment(
            long tableId, TablePath tablePath, List<PersistedBucketSet> bucketSets) {
        this.tableId = tableId;
        this.tablePath = checkNotNull(tablePath);
        if (bucketSets.size() < 2) {
            this.bucketSets = ImmutableList.copyOf(bucketSets);
        } else {
            Map<Long, PersistedBucketSet> partitions = new LinkedHashMap<>();
            for (PersistedBucketSet buckets : bucketSets) {
                partitions.merge(buckets.getPartitionId(), buckets, PersistedBucketSet::merge);
            }
            this.bucketSets = ImmutableList.copyOf(partitions.values());
        }
    }

    /** Returns the ID of the table at assignment time. */
    public long getTableId() {
        return tableId;
    }

    /** Returns the table path at assignment time. */
    public TablePath getTablePath() {
        return tablePath;
    }

    /** Returns all partition assignments for the table. */
    public List<PersistedBucketSet> getBucketSets() {
        return bucketSets;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof PersistedTableAssignment)) {
            return false;
        }
        PersistedTableAssignment other = (PersistedTableAssignment) obj;
        return tableId == other.tableId
                && tablePath.equals(other.tablePath)
                && bucketSets.equals(other.bucketSets);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(tableId, tablePath, bucketSets);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "PersistedTableAssignment{tableId="
                + tableId
                + ", tablePath="
                + tablePath
                + ", bucketSets="
                + bucketSets
                + '}';
    }

    // Current, pending and target buckets can arrive separately. Keep both identity and path
    // so a rename or recreation cannot combine assignments from different table snapshots.
    static List<PersistedTableAssignment> groupByTable(List<PersistedTableAssignment> assignments) {
        if (assignments.size() < 2) {
            return ImmutableList.copyOf(assignments);
        }
        Map<Tuple2<Long, TablePath>, List<PersistedBucketSet>> grouped = new LinkedHashMap<>();
        for (PersistedTableAssignment assignment : assignments) {
            grouped.computeIfAbsent(
                            Tuple2.of(assignment.tableId, assignment.tablePath),
                            ignored -> new ArrayList<>())
                    .addAll(assignment.bucketSets);
        }
        if (grouped.size() == assignments.size()) {
            return ImmutableList.copyOf(assignments);
        }
        ImmutableList.Builder<PersistedTableAssignment> result = ImmutableList.builder();
        grouped.forEach(
                (table, buckets) ->
                        result.add(new PersistedTableAssignment(table.f0, table.f1, buckets)));
        return result.build();
    }
}
