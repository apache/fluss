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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecordReadContext.SchemaResolution;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Resolves one source leader's destinations and owns its metric and worker registrations. */
@Internal
@ThreadSafe
public final class IndexReplicationSupervisor {
    /** Receives exclusive synchronous and all-index progress boundaries. */
    @FunctionalInterface
    public interface IndexProgressListener {
        /** Publishes progress for the current leader run. */
        void onProgress(long sync, long all);
    }

    private static final Logger LOG = LoggerFactory.getLogger(IndexReplicationSupervisor.class);
    private final IndexReplicationManager manager;
    private final LogTablet log;
    private final SchemaGetter schemas;
    private final IndexProgressListener listener;
    private final TableBucket bucket;
    private final TableMetricGroup tableMetrics;
    private final RegistrationLookup lookup;
    private final Clock clock;
    private final Map<String, IndexReplicationMetricGroup.Source> metrics =
            new ConcurrentHashMap<>();
    @Nullable private volatile IndexReplicator replicator;
    private volatile boolean initializationPending;

    IndexReplicationSupervisor(
            IndexReplicationManager manager,
            LogTablet log,
            SchemaGetter schemas,
            IndexProgressListener listener,
            TableMetricGroup tableMetrics,
            RegistrationLookup lookup,
            Clock clock) {
        this.manager = manager;
        this.log = log;
        this.schemas = schemas;
        this.listener = listener;
        this.bucket = log.getTableBucket();
        this.tableMetrics = tableMetrics;
        this.lookup = lookup;
        this.clock = clock;
    }

    /** Returns whether this leader still needs to initialize index replication. */
    public boolean isInitializationPending() {
        return initializationPending;
    }

    /**
     * Begins replay, observing lag from the recovery floor even before registration is complete.
     */
    public synchronized void start(
            TableInfo table, long start, IndexReplicationManager.MetadataLookup metadata) {
        if (manager.isClosed()) {
            return;
        }
        stop();
        for (Schema.Index index : table.getSchema().getIndexes()) {
            metrics.put(
                    index.getIndexName(),
                    tableMetrics.addIndexReplicationSource(
                            index, clock, log::getHighWatermark, start));
        }
        initialize(table, start, metadata);
        if (initializationPending) {
            manager.scheduleInitializationRetry();
        }
    }

    /** Isolates initialization failures so other leaders in the same round can proceed. */
    public synchronized void retryInitialization(
            TableInfo table, long start, IndexReplicationManager.MetadataLookup metadata) {
        if (!initializationPending || manager.isClosed()) {
            return;
        }
        try {
            initialize(table, start, metadata);
        } catch (RuntimeException failure) {
            LOG.warn("Failed to initialize index replication for {}", bucket, failure);
            manager.onRetry();
        }
    }

    private void initialize(
            TableInfo table, long start, IndexReplicationManager.MetadataLookup metadata) {
        Optional<Map<String, IndexTableInfo>> resolved = metadata.resolve(this, table);
        if (!resolved.isPresent()) {
            initializationPending = true;
            manager.onRetry();
            return;
        }
        List<IndexReplicationEncoder> encoders =
                IndexReplicationEncoder.createAll(table, bucket, resolved.get());
        LogRecordReadContext context =
                LogRecordReadContext.createReadContext(
                        table, false, SchemaResolution.DYNAMIC, null, schemas, null);
        IndexReplicator source;
        try {
            source = manager.createReplicator(log, encoders, metrics, context, start, listener);
        } catch (RuntimeException | Error failure) {
            context.close();
            throw failure;
        }
        try {
            manager.register(source);
        } catch (RuntimeException | Error failure) {
            source.close();
            throw failure;
        }
        replicator = source;
        initializationPending = false;
    }

    @FunctionalInterface
    interface RegistrationLookup {
        Map<String, IndexRegistration> get(TableInfo table) throws Exception;
    }

    Optional<Map<String, IndexTableInfo>> resolveIndexTables(TableInfo table) {
        try {
            Map<String, IndexRegistration> registrations = lookup.get(table);
            Map<String, IndexTableInfo> tables = new HashMap<>();
            for (Schema.Index index : table.getSchema().getIndexes()) {
                String name = index.getIndexName();
                Optional<IndexTableInfo> info =
                        Optional.ofNullable(registrations.get(name))
                                .flatMap(
                                        registration -> registration.toIndexTableInfo(table, name));
                if (!info.isPresent()) {
                    return Optional.empty();
                }
                tables.put(name, info.get());
            }
            return Optional.of(tables);
        } catch (Exception failure) {
            LOG.warn(
                    "Deferring index replication for {} until registrations are available",
                    bucket,
                    failure);
            return Optional.empty();
        }
    }

    /** Wakes the reader for newly committed WAL. */
    public void onHighWatermarkAdvanced() {
        metrics.values().forEach(IndexReplicationMetricGroup.Source::onHighWatermarkAdvanced);
        IndexReplicator source = replicator;
        if (source != null) {
            source.wakeup();
        }
    }

    /** Reports sources with sustained lag. */
    public void logIfStalled() {
        metrics.forEach(
                (name, source) -> {
                    long elapsed = source.noProgressMs();
                    if (elapsed >= 60000L) {
                        LOG.warn(
                                "Index replication stalled for {} index {}: HW={}, acknowledged={}, no-progress time={} ms",
                                bucket,
                                name,
                                source.highWatermark(),
                                source.acknowledgedOffset(),
                                elapsed);
                    }
                });
    }

    /** Stops scheduling and retires outstanding windows before removing metric sources. */
    public synchronized void stop() {
        initializationPending = false;
        IndexReplicator source = replicator;
        replicator = null;
        if (source != null) {
            // Fence polls before removing the waiters of a partially published read.
            try {
                source.close();
            } finally {
                manager.unregister(source);
            }
        }
        metrics.values().forEach(tableMetrics::removeIndexReplicationSource);
        metrics.clear();
    }
}
