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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.cluster.rebalance.RebalancePlan;
import org.apache.fluss.cluster.rebalance.RebalancePlanForBucket;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePartition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The generated rebalance task for this cluster.
 *
 * <p>The latest execution {@link RebalancePlan} and related execution {@link RebalanceStatus} will
 * be stored in {@link ZkData.RebalanceZNode}.
 *
 * @see RebalanceTaskJsonSerde for json serialization and deserialization.
 */
public class RebalanceTask {

    /** The rebalance id to trace rebalace task. */
    private final String rebalanceId;

    /** The rebalance status for the overall rebalance. */
    private final RebalanceStatus rebalanceStatus;

    /** Whether cancellation has been requested and unfinished tasks should only be drained. */
    private final boolean cancelRequested;

    /** Buckets that were explicitly canceled before the task reached its final status. */
    private final Set<TableBucket> canceledBuckets;

    /** A mapping from tableBucket to RebalancePlanForBuckets of none-partitioned table. */
    private final Map<Long, List<RebalancePlanForBucket>> planForBuckets;

    /** A mapping from tableBucket to RebalancePlanForBuckets of partitioned table. */
    private final Map<TablePartition, List<RebalancePlanForBucket>>
            planForBucketsOfPartitionedTable;

    /** The time when this rebalance task was started, or {@code -1} if unset. */
    private final long startedAtMs;

    /** The time when this rebalance task reached a final status, or {@code -1} if unset. */
    private final long completedAtMs;

    public RebalanceTask(
            String rebalanceId,
            RebalanceStatus rebalanceStatus,
            Map<TableBucket, RebalancePlanForBucket> bucketPlan) {
        this(rebalanceId, rebalanceStatus, bucketPlan, false);
    }

    public RebalanceTask(
            String rebalanceId,
            RebalanceStatus rebalanceStatus,
            Map<TableBucket, RebalancePlanForBucket> bucketPlan,
            boolean cancelRequested) {
        this(rebalanceId, rebalanceStatus, bucketPlan, cancelRequested, Collections.emptySet());
    }

    public RebalanceTask(
            String rebalanceId,
            RebalanceStatus rebalanceStatus,
            Map<TableBucket, RebalancePlanForBucket> bucketPlan,
            boolean cancelRequested,
            Set<TableBucket> canceledBuckets) {
        this(rebalanceId, rebalanceStatus, bucketPlan, cancelRequested, canceledBuckets, -1, -1);
    }

    /** Creates a task with the started and completed timestamps, -1 if unset. */
    public RebalanceTask(
            String rebalanceId,
            RebalanceStatus rebalanceStatus,
            Map<TableBucket, RebalancePlanForBucket> bucketPlan,
            boolean cancelRequested,
            Set<TableBucket> canceledBuckets,
            long startedAtMs,
            long completedAtMs) {
        this(
                rebalanceId,
                rebalanceStatus,
                cancelRequested,
                canceledBuckets,
                startedAtMs,
                completedAtMs,
                new HashMap<>(),
                new HashMap<>());

        for (Map.Entry<TableBucket, RebalancePlanForBucket> entry : bucketPlan.entrySet()) {
            TableBucket tableBucket = entry.getKey();
            RebalancePlanForBucket rebalancePlanForBucket = entry.getValue();
            if (tableBucket.getPartitionId() == null) {
                planForBuckets
                        .computeIfAbsent(tableBucket.getTableId(), k -> new ArrayList<>())
                        .add(rebalancePlanForBucket);
            } else {
                TablePartition tp =
                        new TablePartition(tableBucket.getTableId(), tableBucket.getPartitionId());
                planForBucketsOfPartitionedTable
                        .computeIfAbsent(tp, k -> new ArrayList<>())
                        .add(rebalancePlanForBucket);
            }
        }
    }

    private RebalanceTask(
            String rebalanceId,
            RebalanceStatus rebalanceStatus,
            boolean cancelRequested,
            Set<TableBucket> canceledBuckets,
            long startedAtMs,
            long completedAtMs,
            Map<Long, List<RebalancePlanForBucket>> planForBuckets,
            Map<TablePartition, List<RebalancePlanForBucket>> planForBucketsOfPartitionedTable) {
        this.rebalanceId = rebalanceId;
        this.rebalanceStatus = rebalanceStatus;
        this.cancelRequested = cancelRequested;
        this.canceledBuckets = new HashSet<>(canceledBuckets);
        this.startedAtMs = startedAtMs;
        this.completedAtMs = completedAtMs;
        this.planForBuckets = planForBuckets;
        this.planForBucketsOfPartitionedTable = planForBucketsOfPartitionedTable;
    }

    /** Returns a task with updated execution state and the same grouped plan. */
    public RebalanceTask withState(
            RebalanceStatus status,
            boolean cancelRequested,
            Set<TableBucket> canceledBuckets,
            long startedAtMs,
            long completedAtMs) {
        return new RebalanceTask(
                rebalanceId,
                status,
                cancelRequested,
                canceledBuckets,
                startedAtMs,
                completedAtMs,
                planForBuckets,
                planForBucketsOfPartitionedTable);
    }

    public String getRebalanceId() {
        return rebalanceId;
    }

    public RebalanceStatus getRebalanceStatus() {
        return rebalanceStatus;
    }

    public boolean isCancelRequested() {
        return cancelRequested;
    }

    public Set<TableBucket> getCanceledBuckets() {
        return Collections.unmodifiableSet(canceledBuckets);
    }

    /** The time when this rebalance task was started, in epoch milliseconds. -1 if unset. */
    public long getStartedAtMs() {
        return startedAtMs;
    }

    /**
     * The time when this rebalance task reached a final status, in epoch milliseconds. -1 if unset.
     */
    public long getCompletedAtMs() {
        return completedAtMs;
    }

    // The serde reads these groups without mutating them; state copies share the same maps.
    Map<Long, List<RebalancePlanForBucket>> getPlanForBuckets() {
        return planForBuckets;
    }

    Map<TablePartition, List<RebalancePlanForBucket>> getPlanForBucketsOfPartitionedTable() {
        return planForBucketsOfPartitionedTable;
    }

    /** Visits all bucket plans without flattening the grouped plan into a map. */
    public void forEachBucketPlan(Consumer<RebalancePlanForBucket> consumer) {
        planForBuckets.values().forEach(plans -> plans.forEach(consumer));
        planForBucketsOfPartitionedTable.values().forEach(plans -> plans.forEach(consumer));
    }

    public Map<TableBucket, RebalancePlanForBucket> getExecutePlan() {
        Map<TableBucket, RebalancePlanForBucket> executePlan = new HashMap<>();
        forEachBucketPlan(plan -> executePlan.put(plan.getTableBucket(), plan));
        return executePlan;
    }

    @Override
    public String toString() {
        return "RebalancePlan{"
                + "rebalanceId='"
                + rebalanceId
                + ", rebalanceStatus="
                + rebalanceStatus
                + ", cancelRequested="
                + cancelRequested
                + ", canceledBuckets="
                + canceledBuckets
                + ", planForBuckets="
                + planForBuckets
                + ", planForBucketsOfPartitionedTable="
                + planForBucketsOfPartitionedTable
                + ", startedAtMs="
                + startedAtMs
                + ", completedAtMs="
                + completedAtMs
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        RebalanceTask that = (RebalanceTask) o;
        return cancelRequested == that.cancelRequested
                && startedAtMs == that.startedAtMs
                && completedAtMs == that.completedAtMs
                && rebalanceStatus == that.rebalanceStatus
                && Objects.equals(rebalanceId, that.rebalanceId)
                && Objects.equals(canceledBuckets, that.canceledBuckets)
                && Objects.equals(planForBuckets, that.planForBuckets)
                && Objects.equals(
                        planForBucketsOfPartitionedTable, that.planForBucketsOfPartitionedTable);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                rebalanceId,
                rebalanceStatus,
                cancelRequested,
                canceledBuckets,
                planForBuckets,
                planForBucketsOfPartitionedTable,
                startedAtMs,
                completedAtMs);
    }
}
