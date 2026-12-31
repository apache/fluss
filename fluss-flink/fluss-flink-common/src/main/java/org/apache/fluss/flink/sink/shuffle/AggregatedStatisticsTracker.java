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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.HashSet;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

/**
 * AggregatedStatisticsTracker tracks the statistics aggregation received from {@link
 * DataStatisticsOperator} subtasks for every checkpoint.
 *
 * <p>NOTE: This class is inspired from Iceberg project.
 */
@Internal
class AggregatedStatisticsTracker<K> {
    private static final Logger LOG = LoggerFactory.getLogger(AggregatedStatisticsTracker.class);

    private final String operatorName;
    private final int parallelism;
    private final TypeSerializer<DataStatistics<K>> statisticsSerializer;
    private final NavigableMap<Long, Aggregation<K>> aggregationsPerCheckpoint;

    private long lastClosedCheckpointId = -1;

    AggregatedStatisticsTracker(
            String operatorName,
            int parallelism,
            TypeSerializer<DataStatistics<K>> statisticsSerializer) {
        this.operatorName = operatorName;
        this.parallelism = parallelism;
        this.statisticsSerializer = statisticsSerializer;
        this.aggregationsPerCheckpoint = new TreeMap<>();
    }

    void abortCheckpoint(long checkpointId) {
        // Release partial key maps even if subsequent checkpoints also fail.
        aggregationsPerCheckpoint.remove(checkpointId);
        lastClosedCheckpointId = Math.max(lastClosedCheckpointId, checkpointId);
    }

    /**
     * Returns the merged statistics once all subtasks have reported for this checkpoint. Returns
     * null for incomplete checkpoints, duplicate reports and superseded checkpoints.
     */
    @Nullable
    DataStatistics<K> updateAndCheckCompletion(int subtask, StatisticsEvent event) {
        long checkpointId = event.getCheckpointId();
        LOG.debug(
                "Handling statistics event from subtask {} of operator {} for checkpoint {}",
                subtask,
                operatorName,
                checkpointId);

        // An older in-flight checkpoint can still finish after a newer one is aborted.
        if (checkpointId <= lastClosedCheckpointId
                && !aggregationsPerCheckpoint.containsKey(checkpointId)) {
            return null;
        }

        Aggregation<K> aggregation =
                aggregationsPerCheckpoint.computeIfAbsent(
                        checkpointId, ignored -> new Aggregation<>());
        if (!aggregation.reportedSubtasks.add(subtask)) {
            LOG.debug(
                    "Ignore duplicate data statistics from operator {} subtask {} for checkpoint {}.",
                    operatorName,
                    subtask,
                    checkpointId);
            return null;
        }

        DataStatistics<K> dataStatistics =
                StatisticsUtil.deserializeDataStatistics(
                        event.getStatisticsBytes(), statisticsSerializer);
        dataStatistics.result().forEach(aggregation.statistics::add);
        if (aggregation.reportedSubtasks.size() == parallelism) {
            lastClosedCheckpointId = Math.max(lastClosedCheckpointId, checkpointId);
            // clean up aggregations up to the completed checkpoint id
            aggregationsPerCheckpoint.headMap(checkpointId, true).clear();
            return aggregation.statistics;
        }

        return null;
    }

    private static class Aggregation<K> {
        private final Set<Integer> reportedSubtasks = new HashSet<>();
        private final DataStatistics<K> statistics = new DataStatistics<>();
    }
}
