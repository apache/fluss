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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;
import org.apache.fluss.utils.crc.Crc32C;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.lastOffsetDeltaOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests admission of deduplicating Arrow log batches. */
class DeduplicatingKvTabletTest {
    private static final int SCHEMA_ID = 1;

    @TempDir private File logDir;
    @TempDir private File kvDir;
    private final FlussScheduler scheduler = new FlussScheduler(1);
    private final RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    private LogTablet log;
    private KvTablet tablet;
    private TableInfo table;

    @BeforeEach
    void setUp() throws Exception {
        TablePath path = TablePath.of("testDb", "dedup");
        PhysicalTablePath physicalPath = PhysicalTablePath.of(path);
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        Configuration conf = new Configuration();
        TableBucket bucket = new TableBucket(0L, 0);
        File tabletDir = FlussPaths.logTabletDir(logDir, physicalPath, bucket);
        Files.createDirectories(tabletDir.toPath());
        log =
                LogTablet.create(
                        logDir,
                        physicalPath,
                        tabletDir,
                        conf,
                        new AtomicBoolean(),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);
        table =
                TableInfo.of(
                        path,
                        log.getTableBucket().getTableId(),
                        SCHEMA_ID,
                        TableDescriptor.builder()
                                .schema(schema)
                                .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                .distributedBy(1)
                                .build(),
                        null,
                        0L,
                        0L);
        TableConfig tableConfig = table.getTableConfig();
        TestingSchemaGetter schemas = new TestingSchemaGetter(SCHEMA_ID, schema);
        tablet =
                KvTablet.create(
                        physicalPath,
                        log.getTableBucket(),
                        log,
                        kvDir,
                        conf,
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        allocator,
                        new TestingMemorySegmentPool(10 * 1024),
                        tableConfig.getKvFormat(),
                        RowMerger.create(tableConfig, tableConfig.getKvFormat(), schemas),
                        DEFAULT_COMPRESSION,
                        schemas,
                        tableConfig.getChangelogImage(),
                        KvManager.getDefaultRateLimiter(),
                        new AutoIncrementManager(
                                schemas, path, tableConfig, new TestingSequenceGeneratorFactory()),
                        SystemClock.getInstance(),
                        tableConfig);
    }

    @AfterEach
    void tearDown() throws Exception {
        IOUtils.closeAll(
                tablet == null ? null : tablet::close,
                log == null ? null : log::close,
                scheduler::shutdown,
                allocator);
    }

    @Test
    void testDeduplicatingAppendRejectsNonDenseOffsets() throws Exception {
        MemoryLogRecords records = inputBatch();
        byte magic = CURRENT_LOG_MAGIC_VALUE;
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes);
        MemorySegment segment = MemorySegment.wrap(bytes);
        segment.putInt(lastOffsetDeltaOffset(magic), 0);
        int crcStart = schemaIdOffset(magic);
        segment.putInt(
                crcOffset(magic), (int) Crc32C.compute(bytes, crcStart, bytes.length - crcStart));
        MemoryLogRecords malformed = MemoryLogRecords.pointToBytes(bytes);
        malformed.batchIterator().next().ensureValid();

        assertThatThrownBy(() -> tablet.appendDeduplicatingLog(malformed, table, 1))
                .isInstanceOf(InvalidTableException.class)
                .hasMessage("ProduceLog batch lastOffsetDelta must match record count.");
        assertThat(log.localLogEndOffset()).isZero();
    }

    @Test
    void testDeduplicatingAppendRejectsClosedTablet() throws Exception {
        tablet.appendDeduplicatingLog(inputBatch(), table, 1);
        long logEndOffset = log.localLogEndOffset();
        tablet.close();

        assertThatThrownBy(() -> tablet.appendDeduplicatingLog(inputBatch(), table, 1))
                .isInstanceOf(KvStorageException.class)
                .hasMessage("KV tablet " + log.getTableBucket() + " is already closed.");
        assertThat(log.localLogEndOffset()).isEqualTo(logEndOffset);
        assertThat(allocator.getAllocatedMemory()).isZero();
    }

    private MemoryLogRecords inputBatch() throws Exception {
        return createRecordsWithoutBaseLogOffset(
                table.getRowType(),
                SCHEMA_ID,
                0L,
                0L,
                CURRENT_LOG_MAGIC_VALUE,
                Arrays.asList(new Object[] {1}, new Object[] {2}),
                LogFormat.ARROW,
                true);
    }
}
