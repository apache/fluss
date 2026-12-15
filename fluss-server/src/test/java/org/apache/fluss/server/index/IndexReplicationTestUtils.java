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

import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.SystemClock;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;

/** Fixtures shared by index data plane tests. */
final class IndexReplicationTestUtils {
    static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("v", DataTypes.INT())
                    .primaryKey("id")
                    .index("sync", "v")
                    .index(
                            "async",
                            IndexType.SECONDARY,
                            Arrays.asList("v", "id"),
                            IndexVisibility.ASYNC,
                            null)
                    .index("second", "v", "id")
                    .build();

    private IndexReplicationTestUtils() {}

    static TableInfo table(long id) {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .distributedBy(1)
                        .schema(SCHEMA)
                        .build()
                        .withReplicationFactor(1);
        return TableInfo.of(TablePath.of("db", "main" + id), id, 1, descriptor, "remote", 0, 0);
    }

    static TableMetricGroup createTableMetrics() {
        return new TableMetricGroup(
                NOPMetricRegistry.INSTANCE,
                TablePath.of("db", "main"),
                true,
                TestingMetricGroups.TABLET_SERVER_METRICS);
    }

    static Gauge<?> lagGauge(IndexReplicationMetricGroup group) {
        return (Gauge<?>) group.getMetrics().get(MetricNames.INDEX_REPLICATION_MAX_LAG_OFFSETS);
    }

    static IndexReplicationMetricGroup.Source addSource(TableMetricGroup table) {
        return table.addIndexReplicationSource(
                SCHEMA.getIndexes().get(0), SystemClock.getInstance(), () -> 0L, 0L);
    }

    static IndexReplicationWindow createWindow(
            TableBucket source, long end, IndexReplicationWindow.CompletionListener listener) {
        return createWindow(source, end, addSource(createTableMetrics()).group(), listener);
    }

    static IndexReplicationWindow createWindow(
            TableBucket source,
            long end,
            IndexReplicationMetricGroup metrics,
            IndexReplicationWindow.CompletionListener listener) {
        return new IndexReplicationWindow(
                source,
                end,
                new IndexReplicationRetryState(
                        new ExponentialBackoff(10, 2, 100, 0), SystemClock.getInstance()),
                metrics,
                listener);
    }

    static IndexSourceReader localLogReader(IndexSourceReader.LocalLogSource read) {
        return localLogReader(4, read);
    }

    static IndexSourceReader localLogReader(long end, IndexSourceReader.LocalLogSource read) {
        return localLogReader(new TableBucket(1L, 0), end, read);
    }

    static IndexSourceReader localLogReader(
            TableBucket bucket, long end, IndexSourceReader.LocalLogSource read) {
        return new IndexSourceReader(
                bucket,
                () -> end,
                () -> 0,
                read,
                () -> {
                    throw new AssertionError();
                },
                Runnable::run,
                new IndexSourceReader.RemoteSessions(1));
    }

    static LogRecordBatch batch(long offset) throws Exception {
        return wal(offset, 1, 2).batchIterator().next();
    }

    static MemoryLogRecords wal(long offset, Integer... values) throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (Integer value : values) {
            rows.add(new Object[] {value});
        }
        return createLogRecords(
                offset,
                RowType.of(DataTypes.INT()),
                Collections.nCopies(values.length, ChangeType.INSERT),
                rows);
    }

    static MemoryLogRecords createLogRecords(
            long offset, RowType type, List<ChangeType> changes, List<Object[]> rows)
            throws Exception {
        return createBasicMemoryLogRecords(
                type,
                1,
                offset,
                0L,
                CURRENT_LOG_MAGIC_VALUE,
                NO_WRITER_ID,
                NO_BATCH_SEQUENCE,
                changes,
                rows,
                LogFormat.INDEXED,
                DEFAULT_COMPRESSION);
    }
}
