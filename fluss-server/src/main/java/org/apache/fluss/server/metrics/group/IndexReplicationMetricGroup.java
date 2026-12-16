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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metrics.CharacterFilter;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.DescriptiveStatisticsHistogram;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MeterView;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.ThreadSafeSimpleCounter;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.registry.MetricRegistry;
import org.apache.fluss.utils.clock.Clock;

import javax.annotation.concurrent.ThreadSafe;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import static org.apache.fluss.metrics.utils.MetricGroupUtils.makeScope;

/** Aggregates one logical index across its local source leaders. */
@Internal
@ThreadSafe
public final class IndexReplicationMetricGroup extends AbstractMetricGroup {
    final String indexName;
    private final IndexVisibility visibility;
    private final Set<Source> sources = ConcurrentHashMap.newKeySet();
    private final Counter completedBytes = new ThreadSafeSimpleCounter();
    private final Histogram requestLatency;

    IndexReplicationMetricGroup(
            MetricRegistry registry,
            TableMetricGroup parent,
            String name,
            IndexVisibility visibility) {
        super(registry, makeScope(parent, "index", name, visibility.name()), parent);
        this.indexName = name;
        this.visibility = visibility;
        meter(MetricNames.INDEX_REPLICATION_COMPLETED_BYTES_RATE, new MeterView(completedBytes));
        requestLatency =
                histogram(
                        MetricNames.INDEX_REPLICATION_REQUEST_LATENCY_MS,
                        new DescriptiveStatisticsHistogram(
                                1024, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
        gauge(
                MetricNames.INDEX_REPLICATION_MAX_LAG_OFFSETS,
                () -> sources.stream().mapToLong(Source::lag).max().orElse(0L));
        gauge(
                MetricNames.INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS,
                () -> sources.stream().mapToLong(Source::noProgressMs).max().orElse(0L));
    }

    Source addSource(Clock clock, LongSupplier hw, long start) {
        Source source = new Source(clock, hw, start);
        sources.add(source);
        return source;
    }

    boolean removeLastSource(Source source) {
        return sources.remove(source) && sources.isEmpty();
    }

    /** Records one RPC, including failures and timeouts. */
    public void recordRequestLatency(long elapsedNanos) {
        requestLatency.update(TimeUnit.NANOSECONDS.toMillis(elapsedNanos));
    }

    /** Returns the logical group name. */
    @Override
    protected String getGroupName(CharacterFilter filter) {
        return "indexReplication";
    }

    /** Adds index identity to the parent table labels. */
    @Override
    protected void putVariables(Map<String, String> variables) {
        variables.put("index", indexName);
        variables.put("index_visibility", visibility.name());
    }

    /** Progress of one active source, including time spent waiting for metadata. */
    @ThreadSafe
    public final class Source {
        private final Clock clock;
        private final LongSupplier hw;
        private volatile LongSupplier offset;
        private volatile long behindSince = Long.MIN_VALUE;

        private Source(Clock clock, LongSupplier hw, long start) {
            this.clock = clock;
            this.hw = hw;
            observeProgress(() -> start);
        }

        /** Returns the group shared by all local leaders of this index. */
        public IndexReplicationMetricGroup group() {
            return IndexReplicationMetricGroup.this;
        }

        /** Switches from the recovery floor to the live cursor. */
        public synchronized void observeProgress(LongSupplier progress) {
            offset = progress;
            onHighWatermarkAdvanced();
        }

        /** Starts timing only when the source first falls behind. */
        public synchronized void onHighWatermarkAdvanced() {
            if (lag() == 0) {
                behindSince = Long.MIN_VALUE;
            } else if (behindSince == Long.MIN_VALUE) {
                behindSince = clock.nanoseconds();
            }
        }

        /** Restarts the timer on progress or clears it when caught up. */
        public synchronized void onProgress(long bytes) {
            completedBytes.inc(bytes);
            behindSince = lag() == 0 ? Long.MIN_VALUE : clock.nanoseconds();
        }

        /** Returns the source WAL watermark for stall diagnostics. */
        public long highWatermark() {
            return hw.getAsLong();
        }

        /** Returns the current replay cursor for stall diagnostics. */
        public long acknowledgedOffset() {
            return offset.getAsLong();
        }

        private long lag() {
            return Math.max(0L, highWatermark() - acknowledgedOffset());
        }

        /** Returns the current lag duration, or zero when caught up. */
        public long noProgressMs() {
            long since = behindSince;
            return since == Long.MIN_VALUE || lag() == 0
                    ? 0L
                    : TimeUnit.NANOSECONDS.toMillis(clock.nanoseconds() - since);
        }
    }
}
