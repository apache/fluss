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
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.index.IndexReplicationManager.MetadataLookup;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.testutils.common.ScheduledTask;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.createLogRecords;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.lagGauge;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.table;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** Tests index replication configuration and deferred leader initialization. */
class IndexReplicationManagerTest {
    private static final int PAGE = IndexSendBuffer.PAGE_SIZE;
    private final ManualClock clock = new ManualClock();
    private final TableInfo main = table(1);
    @TempDir File directory;

    private final Configuration conf =
            new Configuration().set(ConfigOptions.INDEX_REPLICATION_READER_THREADS, 1);
    private final TabletServerMetricGroup node =
            new TabletServerMetricGroup(NOPMetricRegistry.INSTANCE, "cluster", "rack", "host", 0);
    private final Deque<Runnable> retries = new ArrayDeque<>();
    private final FlussScheduler timer =
            new FlussScheduler(1) {
                @Override
                public ScheduledFuture<?> scheduleOnce(String name, Runnable task, long delayMs) {
                    retries.add(task);
                    return new ScheduledTask<>(Executors.callable(task), delayMs);
                }
            };
    private final List<LogTablet> logs = new ArrayList<>();
    private final Map<Long, Map<String, IndexRegistration>> registrations = new HashMap<>();
    private final Map<IndexReplicationSupervisor, TableInfo> leaders = new LinkedHashMap<>();
    private final List<TableInfo> lookups = new ArrayList<>();
    private IndexReplicationManager manager;

    private boolean retryLeaders(MetadataLookup lookup) {
        assertThat(manager.isClosed()).isFalse();
        leaders.forEach((source, table) -> source.retryInitialization(table, 0, lookup));
        return leaders.keySet().stream()
                .anyMatch(IndexReplicationSupervisor::isInitializationPending);
    }

    @AfterEach
    void close() {
        leaders.keySet().forEach(IndexReplicationSupervisor::stop);
        if (manager != null) {
            manager.close();
        }
        logs.forEach(LogTablet::close);
        node.close();
    }

    @Test
    void testLookupScopedToTableSchemaAndRound() throws Exception {
        IndexReplicationSupervisor source = supervisor(main);
        MetadataLookup batch = new MetadataLookup();
        assertThat(batch.resolve(source, main)).isEmpty();
        publish(main);
        assertThat(batch.resolve(source, main)).isEmpty();
        assertThat(lookups).containsExactly(main);
        TableInfo evolved =
                TableInfo.of(
                        main.getTablePath(),
                        main.getTableId(),
                        2,
                        main.toTableDescriptor(),
                        "remote",
                        0,
                        0);
        assertThat(batch.resolve(source, evolved)).isPresent();
        TableInfo recreated =
                TableInfo.of(main.getTablePath(), 2L, 1, main.toTableDescriptor(), "remote", 0, 0);
        assertThat(batch.resolve(source, recreated)).isEmpty();
        assertThat(lookups).containsExactly(main, evolved, recreated);
        lookups.clear();
        assertThat(new MetadataLookup().resolve(source, main)).isPresent();
        assertThat(lookups).containsExactly(main);
    }

    @Test
    void testRetryIsolatesInitializationFailureAndReschedulesPendingSources() throws Exception {
        manager = createManager(conf);
        IndexReplicationSupervisor staleLeader = supervisor(main);
        TableInfo second = table(2);
        TableInfo third = table(3);
        IndexReplicationSupervisor readyLeader = supervisor(second);
        IndexReplicationSupervisor missingRegistration = supervisor(third);
        logs.get(0)
                .appendAsLeader(
                        createLogRecords(
                                0,
                                main.getRowType(),
                                Collections.singletonList(ChangeType.INSERT),
                                Collections.singletonList(new Object[] {1, 2})));
        logs.get(0).updateHighWatermark(1);
        MetadataLookup activation = new MetadataLookup();
        staleLeader.start(main, 0, activation);
        readyLeader.start(second, 0, activation);
        missingRegistration.start(third, 0, activation);
        assertThat(retries).hasSize(1);

        // The stale table resolves successfully but fails the encoder's bucket check.
        TableInfo stale = table(10);
        leaders.put(staleLeader, stale);
        publish(stale);
        publish(second);
        assertThat(new MetadataLookup().resolve(staleLeader, stale)).isPresent();
        lookups.clear();
        clock.advanceTime(500, TimeUnit.MILLISECONDS);
        retries.remove().run();
        assertThat(lookups).containsExactly(stale, second, third);
        assertThat(staleLeader.isInitializationPending()).isTrue();
        assertThat(readyLeader.isInitializationPending()).isFalse();
        assertThat(missingRegistration.isInitializationPending()).isTrue();
        assertThat(retries).hasSize(1);
        TableMetricGroup table = metrics(main);
        IndexReplicationMetricGroup group = table.getIndexReplicationMetricGroup("sync");
        assertThat(lagGauge(group).getValue()).isEqualTo(1L);
        assertThat(ageGauge(group).getValue()).isEqualTo(500L);

        leaders.put(staleLeader, main);
        publish(main);
        publish(third);
        lookups.clear();
        retries.remove().run();
        assertThat(lookups).containsExactly(main, third);
        assertThat(staleLeader.isInitializationPending()).isFalse();
        assertThat(missingRegistration.isInitializationPending()).isFalse();
        assertThat(retries).isEmpty();
        assertThat(table.getIndexReplicationMetricGroup("sync")).isSameAs(group);
        staleLeader.stop();
        assertThat(group.isClosed()).isTrue();
    }

    @Test
    void testQueuedRetryAfterDemotionAndShutdown() throws Exception {
        manager = createManager(conf);
        IndexReplicationSupervisor source = supervisor(main);
        source.start(main, 0, new MetadataLookup());
        source.stop();
        lookups.clear();
        retries.remove().run();
        assertThat(lookups).isEmpty();
        assertThat(retries).isEmpty();

        source.start(main, 0, new MetadataLookup());
        source.stop();
        manager.close();
        lookups.clear();
        retries.remove().run();
        source.start(main, 0, new MetadataLookup());
        assertThat(lookups).isEmpty();
        assertThat(metrics(main).getIndexReplicationMetricGroup("sync")).isNull();
    }

    private TableMetricGroup metrics(TableInfo owner) {
        return node.addTableBucketMetricGroup(
                        PhysicalTablePath.of(owner.getTablePath()),
                        new TableBucket(owner.getTableId(), 0),
                        true)
                .getTableMetricGroup();
    }

    private IndexReplicationSupervisor supervisor(TableInfo owner) throws Exception {
        TableBucket bucket = new TableBucket(owner.getTableId(), 0);
        PhysicalTablePath path = PhysicalTablePath.of(owner.getTablePath());
        LogTablet log =
                LogTablet.create(
                        directory,
                        path,
                        FlussPaths.logTabletDir(directory, path, bucket),
                        conf,
                        new AtomicBoolean(),
                        node,
                        0,
                        timer,
                        owner.getTableConfig(),
                        true,
                        clock,
                        true);
        logs.add(log);
        IndexReplicationSupervisor source =
                new IndexReplicationSupervisor(
                        manager,
                        log,
                        new TestingSchemaGetter(owner.getSchemaId(), owner.getSchema()),
                        (sync, all) -> {},
                        metrics(owner),
                        table -> {
                            lookups.add(table);
                            return registrations.getOrDefault(
                                    table.getTableId(), Collections.emptyMap());
                        },
                        clock);
        leaders.put(source, owner);
        return source;
    }

    private void publish(TableInfo owner) {
        Map<String, IndexRegistration> indexes = new HashMap<>();
        for (Schema.Index index : owner.getSchema().getIndexes()) {
            indexes.put(
                    index.getIndexName(),
                    new IndexRegistration(
                            owner.getTableId(),
                            owner.getTableId() * 10 + indexes.size(),
                            4,
                            Collections.emptyMap(),
                            "remote"));
        }
        registrations.put(owner.getTableId(), indexes);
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
                table.addIndexReplicationSource(
                        main.getSchema().getIndexes().get(0), clock, hw::get, 1);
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
                null,
                Runnable::run,
                node,
                timer,
                clock,
                error -> {
                    throw new AssertionError(error);
                },
                Runnable::run,
                this::retryLeaders);
    }

    private static Gauge<?> ageGauge(IndexReplicationMetricGroup group) {
        return (Gauge<?>)
                group.getMetrics().get(MetricNames.INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS);
    }
}
