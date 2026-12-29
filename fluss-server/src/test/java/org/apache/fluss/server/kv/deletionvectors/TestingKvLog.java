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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.kv.KvLogReader;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.function.ThrowingConsumer;

import java.io.Closeable;
import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;

/** The log of an Iceberg table's bucket. The table's encoded keys are the UTF-8 bytes of a key. */
final class TestingKvLog implements Closeable {

    static final TableInfo TABLE_INFO =
            TableInfo.of(
                    TablePath.of("db", "deletion_vectors"),
                    1,
                    1,
                    TableDescriptor.builder()
                            .schema(
                                    Schema.newBuilder()
                                            .column("k", DataTypes.STRING())
                                            .primaryKey("k")
                                            .build())
                            .distributedBy(1, "k")
                            .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                            .build(),
                    DEFAULT_REMOTE_DATA_DIR,
                    0,
                    0);

    private final LogTablet log;

    TestingKvLog(File dir) throws Exception {
        PhysicalTablePath path = PhysicalTablePath.of(TABLE_INFO.getTablePath());
        this.log =
                LogTablet.create(
                        dir,
                        path,
                        LogTestUtils.makeRandomLogTabletDir(
                                dir,
                                path.getDatabaseName(),
                                TABLE_INFO.getTableId(),
                                path.getTableName()),
                        new Configuration(),
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        new FlussScheduler(1),
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);
    }

    /** Appends a batch with one change for each of {@code keys}. */
    void append(ChangeType changeType, String... keys) throws Exception {
        log.appendAsLeader(
                createBasicMemoryLogRecords(
                        TABLE_INFO.getRowType(),
                        TABLE_INFO.getSchemaId(),
                        0,
                        0,
                        CURRENT_LOG_MAGIC_VALUE,
                        NO_WRITER_ID,
                        NO_BATCH_SEQUENCE,
                        Collections.nCopies(keys.length, changeType),
                        Arrays.stream(keys)
                                .map(key -> new Object[] {key})
                                .collect(Collectors.toList()),
                        LogFormat.ARROW,
                        DEFAULT_COMPRESSION));
    }

    void updateHighWatermark(long highWatermark) {
        log.updateHighWatermark(highWatermark);
    }

    /** Creates a reader that runs {@code afterBatch} after every batch. */
    KvLogReader newReader(Runnable afterBatch) {
        return new KvLogReader(
                log,
                null, // the whole log is local
                new TestingSchemaGetter(TABLE_INFO.getSchemaId(), TABLE_INFO.getSchema()),
                TABLE_INFO.getTableConfig(),
                Integer.MAX_VALUE,
                1,
                1) {
            @Override
            public long readBatches(
                    long startOffset,
                    long endOffset,
                    FetchIsolation fetchIsolation,
                    File tempDir,
                    ThrowingConsumer<LogRecordBatch, Exception> batchConsumer)
                    throws Exception {
                return super.readBatches(
                        startOffset,
                        endOffset,
                        fetchIsolation,
                        tempDir,
                        batch -> {
                            batchConsumer.accept(batch);
                            afterBatch.run();
                        });
            }
        };
    }

    @Override
    public void close() {
        log.close();
    }
}
