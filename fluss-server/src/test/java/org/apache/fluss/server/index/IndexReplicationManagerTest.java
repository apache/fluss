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

package org.apache.fluss.server.index;

import org.apache.fluss.config.ConfigOption;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.SCHEMA;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.lagGauge;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** Tests index replication configuration and lag metrics. */
class IndexReplicationManagerTest {
    private static final int PAGE = IndexSendBuffer.PAGE_SIZE;
    private final ManualClock clock = new ManualClock();
    private final TabletServerMetricGroup node =
            new TabletServerMetricGroup(NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);

    @AfterEach
    void close() {
        node.close();
    }

    @Test
    void testRejectInvalidReplicationBounds() {
        invalid(ConfigOptions.INDEX_REPLICATION_READER_THREADS, 0);
        invalid(ConfigOptions.INDEX_REPLICATION_SENDER_THREADS, 0);
        invalid(ConfigOptions.INDEX_REPLICATION_SOURCE_MAX_BYTES, new MemorySize(0));
        invalid(
                ConfigOptions.INDEX_REPLICATION_SOURCE_MAX_BYTES,
                new MemorySize(1L + Integer.MAX_VALUE));
        invalid(ConfigOptions.INDEX_REPLICATION_REQUEST_TARGET_BYTES, new MemorySize(0));
        invalid(ConfigOptions.INDEX_REPLICATION_BUFFER_MAX_BYTES, new MemorySize(0));
        invalid(ConfigOptions.INDEX_REPLICATION_BUFFER_MAX_BYTES, new MemorySize(PAGE - 1));
        invalid(ConfigOptions.INDEX_REPLICATION_RETRY_BACKOFF_MAX, Duration.ofMillis(99));
        invalid(
                ConfigOptions.INDEX_REPLICATION_RETRY_BACKOFF_MAX,
                Duration.ofMillis(1L + Integer.MAX_VALUE));
    }

    @Test
    void testOnePageIsEnoughToStart() {
        for (int capacity : new int[] {PAGE, PAGE + 1}) {
            Configuration conf =
                    new Configuration()
                            .set(ConfigOptions.INDEX_REPLICATION_READER_THREADS, 1)
                            .set(
                                    ConfigOptions.INDEX_REPLICATION_BUFFER_MAX_BYTES,
                                    new MemorySize(capacity));
            try (IndexReplicationManager manager = createManager(conf)) {
                assertThat(manager.bufferUsageRatio()).isZero();
            }
        }
    }

    private <T> void invalid(ConfigOption<T> option, T value) {
        assertThatIllegalArgumentException()
                .isThrownBy(
                        () -> {
                            try (IndexReplicationManager ignored =
                                    createManager(new Configuration().set(option, value))) {
                                throw new AssertionError(option.key());
                            }
                        })
                .withMessageContaining(option.key());
    }

    @Test
    void testLagTimerRestartsAfterWatermarkReturnsToCursor() {
        TableMetricGroup table = IndexReplicationTestUtils.createTableMetrics();
        AtomicInteger hw = new AtomicInteger(4);
        IndexReplicationMetricGroup.Source source =
                table.addIndexReplicationSource(SCHEMA.getIndexes().get(0), clock, hw::get, 1);
        Gauge<?> lag = lagGauge(source.group());
        Gauge<?> age = ageGauge(source.group());
        clock.advanceTime(500, TimeUnit.MILLISECONDS);
        assertThat(lag.getValue()).isEqualTo(3L);
        assertThat(age.getValue()).isEqualTo(500L);
        hw.set(1);
        source.onHighWatermarkAdvanced();
        hw.set(2);
        source.onHighWatermarkAdvanced();
        assertThat(age.getValue()).isEqualTo(0L);
        table.close();
    }

    private IndexReplicationManager createManager(Configuration conf) {
        return new IndexReplicationManager(
                conf,
                null,
                null,
                null,
                Runnable::run,
                node,
                clock,
                error -> {
                    throw new AssertionError(error);
                });
    }

    private static Gauge<?> ageGauge(IndexReplicationMetricGroup group) {
        return (Gauge<?>)
                group.getMetrics().get(MetricNames.INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS);
    }
}
