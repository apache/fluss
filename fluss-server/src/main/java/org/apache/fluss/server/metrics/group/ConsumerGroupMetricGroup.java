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

package org.apache.fluss.server.metrics.group;

import org.apache.fluss.metadata.ConsumerGroupState;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.DescriptiveStatisticsHistogram;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MeterView;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.ThreadSafeSimpleCounter;
import org.apache.fluss.metrics.groups.MetricGroup;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** Aggregates group metrics per tablet server without creating a time series per group ID. */
public final class ConsumerGroupMetricGroup {
    private final Map<ConsumerGroupState, AtomicInteger> counts =
            new EnumMap<>(ConsumerGroupState.class);
    private final AtomicInteger members = new AtomicInteger();
    private final Counter transitions = new ThreadSafeSimpleCounter();
    private final Histogram assignmentLatency;
    private final Histogram loadTime;

    ConsumerGroupMetricGroup(MetricGroup group) {
        register(group, ConsumerGroupState.EMPTY, MetricNames.CONSUMER_GROUP_COUNT_EMPTY);
        register(group, ConsumerGroupState.ASSIGNING, MetricNames.CONSUMER_GROUP_COUNT_ASSIGNING);
        register(
                group,
                ConsumerGroupState.RECONCILING,
                MetricNames.CONSUMER_GROUP_COUNT_RECONCILING);
        register(group, ConsumerGroupState.STABLE, MetricNames.CONSUMER_GROUP_COUNT_STABLE);
        group.gauge(MetricNames.CONSUMER_GROUP_MEMBER_COUNT, members::get);
        group.meter(MetricNames.GROUP_EPOCH_TRANSITIONS_PER_SECOND, new MeterView(transitions));
        assignmentLatency =
                group.histogram(
                        MetricNames.ASSIGNMENT_COMPUTE_LATENCY_MS,
                        new DescriptiveStatisticsHistogram(
                                1024, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
        loadTime =
                group.histogram(
                        MetricNames.GROUP_LOAD_TIME_MS,
                        new DescriptiveStatisticsHistogram(
                                1024, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
    }

    /** Updates gauges as a group enters or leaves a state, including load and unload. */
    public void transition(ConsumerGroupState before, ConsumerGroupState after) {
        if (counts.containsKey(before)) {
            counts.get(before).decrementAndGet();
        }
        if (counts.containsKey(after)) {
            counts.get(after).incrementAndGet();
        }
    }

    /** Applies a membership delta to the server-wide count. */
    public void addMembers(int delta) {
        members.addAndGet(delta);
    }

    /** Records a new target assignment following a group epoch increment. */
    public void recordAssignment(long elapsedMs) {
        transitions.inc();
        assignmentLatency.update(elapsedMs);
    }

    /** Records the time taken to load an offsets bucket. */
    public void recordLoad(long elapsedMs) {
        loadTime.update(elapsedMs);
    }

    private void register(MetricGroup group, ConsumerGroupState state, String name) {
        AtomicInteger count = new AtomicInteger();
        counts.put(state, count);
        group.gauge(name, count::get);
    }
}
