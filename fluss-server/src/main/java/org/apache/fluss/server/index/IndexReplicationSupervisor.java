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
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Owns the replicator and metrics for one source leader. */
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
    private final Clock clock;
    private final Map<String, IndexReplicationMetricGroup.Source> metrics =
            new ConcurrentHashMap<>();
    @Nullable private volatile IndexReplicator replicator;

    IndexReplicationSupervisor(
            IndexReplicationManager manager,
            LogTablet log,
            SchemaGetter schemas,
            IndexProgressListener listener,
            TableMetricGroup tableMetrics,
            Clock clock) {
        this.manager = manager;
        this.log = log;
        this.schemas = schemas;
        this.listener = listener;
        this.bucket = log.getTableBucket();
        this.tableMetrics = tableMetrics;
        this.clock = clock;
    }

    /** Starts replay from the recovered all-index acknowledgement boundary. */
    public synchronized void start(
            TableInfo table, long start, Map<String, IndexTableInfo> indexTables) {
        if (manager.isClosed()) {
            return;
        }
        stop();
        List<IndexReplicationEncoder> encoders =
                IndexReplicationEncoder.createAll(table, bucket, indexTables);
        LogRecordReadContext context =
                LogRecordReadContext.createReadContext(
                        table, false, SchemaResolution.DYNAMIC, null, schemas, null);
        try {
            for (Schema.Index index : table.getSchema().getIndexes()) {
                metrics.put(
                        index.getIndexName(),
                        tableMetrics.addIndexReplicationSource(
                                index, clock, log::getHighWatermark, start));
            }
            replicator = manager.createReplicator(log, encoders, metrics, context, start, listener);
            manager.register(replicator);
        } catch (RuntimeException | Error failure) {
            if (replicator == null) {
                context.close();
            }
            stop();
            throw failure;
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
