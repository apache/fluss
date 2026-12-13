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

package org.apache.fluss.server.log;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.ChangeTypeVector;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchFormat;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogTestBase;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.bytesview.MemorySegmentBytesView;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.ManualClock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.FlussPaths.logTabletDir;
import static org.apache.fluss.utils.FlussPaths.offsetFromFile;
import static org.apache.fluss.utils.FlussPaths.writerSnapshotFile;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LogTablet}. */
final class LogTabletTest extends LogTestBase {
    private @TempDir File tempDir;
    private LogTablet logTablet;
    private FlussScheduler scheduler;
    private File logDir;

    // TODO add more tests refer to kafka's UnifiedLogTest.

    @BeforeEach
    public void setup() throws Exception {
        super.before();
        logDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir,
                        DATA1_TABLE_PATH.getDatabaseName(),
                        DATA1_TABLE_ID,
                        DATA1_TABLE_PATH.getTableName());
        scheduler = new FlussScheduler(1);
        scheduler.startup();
        logTablet =
                LogTablet.create(
                        tempDir,
                        PhysicalTablePath.of(DATA1_TABLE_PATH),
                        logDir,
                        conf,
                        new AtomicBoolean(
                                conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        false,
                        SystemClock.getInstance(),
                        true);
    }

    @AfterEach
    public void teardown() throws Exception {
        scheduler.shutdown();
    }

    @Test
    void testLogStartOffsetExcludingLakeIgnoresEmptyLocalTail() throws Exception {
        logTablet.updateLakeLogStartOffset(0L);
        logTablet.updateRemoteLogOffsets(10L, 20L, 20L);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(logTablet.localLogEndOffset());
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(10L);
        logTablet.appendAsLeader(genMemoryLogRecordsByObject(DATA1));
        assertThat(logTablet.localLogEndOffset()).isEqualTo(10L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isZero();
        logTablet.truncateFullyAndStartAt(20L);
        assertThat(logTablet.logStartOffset()).isZero();
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(10L);
        logTablet.updateRemoteLogOffsets(Long.MAX_VALUE, -1L, 20L);
        assertThat(logTablet.logStartOffsetExcludingLake()).isEqualTo(20L);
    }

    @Test
    void testRemoteLogOffsetsCanResetAfterEmptyManifest() {
        logTablet.updateRemoteLogOffsets(0L, 10L, 10L);
        assertThat(logTablet.canFetchFromRemoteLog(0L)).isTrue();
        assertThat(logTablet.canFetchFromRemoteLog(10L)).isFalse();

        logTablet.updateRemoteLogOffsets(Long.MAX_VALUE, -1L, 10L);
        assertThat(logTablet.canFetchFromRemoteLog(0L)).isFalse();
        assertThat(logTablet.canFetchFromRemoteLog(10L)).isFalse();

        // A new non-empty range can become readable after the empty state.
        logTablet.updateRemoteLogOffsets(10L, 20L, 20L);
        assertThat(logTablet.canFetchFromRemoteLog(0L)).isFalse();
        assertThat(logTablet.canFetchFromRemoteLog(10L)).isTrue();
        assertThat(logTablet.canFetchFromRemoteLog(20L)).isFalse();
    }

    @Test
    void testMinRetainOffsetIsMonotonicWithConcurrentUpdates() throws Exception {
        File kvLogDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir,
                        DATA1_TABLE_PATH.getDatabaseName(),
                        DATA1_TABLE_ID,
                        DATA1_TABLE_PATH.getTableName());
        LogTablet kvLogTablet =
                LogTablet.create(
                        tempDir,
                        PhysicalTablePath.of(DATA1_TABLE_PATH),
                        kvLogDir,
                        conf,
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        true,
                        SystemClock.getInstance(),
                        true);
        int updateThreadCount = 32;
        ExecutorService executor = Executors.newFixedThreadPool(updateThreadCount);
        CountDownLatch ready = new CountDownLatch(updateThreadCount);
        CountDownLatch start = new CountDownLatch(1);
        try {
            for (int i = 1; i <= updateThreadCount; i++) {
                final long minRetainOffset = i;
                executor.execute(
                        () -> {
                            ready.countDown();
                            try {
                                start.await();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                            kvLogTablet.updateMinRetainOffset(minRetainOffset);
                        });
            }

            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();

            assertThat(kvLogTablet.getMinRetainOffset()).isEqualTo(updateThreadCount);
            kvLogTablet.updateMinRetainOffset(1L);
            assertThat(kvLogTablet.getMinRetainOffset()).isEqualTo(updateThreadCount);
        } finally {
            executor.shutdownNow();
            kvLogTablet.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testLakeProgressReleasesOnlyHistoricalLogSegments(boolean historicalPartition)
            throws Exception {
        PhysicalTablePath physicalPath =
                PhysicalTablePath.of(
                        DATA1_TABLE_PATH,
                        historicalPartition ? HISTORICAL_PARTITION_VALUE : "20240101");
        File kvLogDir = logTabletDir(tempDir, physicalPath, new TableBucket(DATA1_TABLE_ID, 1L, 0));
        LogTablet kvLogTablet =
                LogTablet.create(
                        tempDir,
                        physicalPath,
                        kvLogDir,
                        conf,
                        new AtomicBoolean(false),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        2,
                        true,
                        SystemClock.getInstance(),
                        true);
        try {
            for (int i = 0; i < 4; i++) {
                kvLogTablet.appendAsLeader(genMemoryLogRecordsByObject(DATA1));
                kvLogTablet.roll(Optional.empty());
            }
            kvLogTablet.updateHighWatermark(40L);
            kvLogTablet.updateRemoteLogOffsets(0L, 20L, 20L);
            assertThat(kvLogTablet.getSegments()).hasSize(5);

            // Only complete segments covered by lake progress can be released. The segment
            // starting at 10 still contains records needed for recovery from offset 15.
            kvLogTablet.updateLakeLogEndOffset(15L);
            assertThat(kvLogTablet.getMinRetainOffset()).isEqualTo(historicalPartition ? 15L : 0L);
            assertThat(kvLogTablet.localLogStartOffset()).isEqualTo(historicalPartition ? 10L : 0L);

            // Lake progress cannot release a segment that has not been uploaded to remote log.
            kvLogTablet.updateLakeLogEndOffset(30L);
            assertThat(kvLogTablet.localLogStartOffset()).isEqualTo(historicalPartition ? 20L : 0L);
            kvLogTablet.updateLakeLogEndOffset(30L);
            kvLogTablet.updateLakeLogEndOffset(10L);
            assertThat(kvLogTablet.getMinRetainOffset()).isEqualTo(historicalPartition ? 30L : 0L);

            // Once uploads catch up, preserve the configured two most recent local segments.
            kvLogTablet.updateRemoteLogOffsets(0L, 40L, 40L);
            assertThat(kvLogTablet.getSegments()).hasSize(historicalPartition ? 2 : 5);
            assertThat(kvLogTablet.localLogStartOffset()).isEqualTo(historicalPartition ? 30L : 0L);
            kvLogTablet.updateLakeLogEndOffset(40L);
            assertThat(kvLogTablet.getSegments()).hasSize(historicalPartition ? 2 : 5);

            // Ordinary KV partitions still require KV snapshot progress to release their WAL.
            if (!historicalPartition) {
                kvLogTablet.updateMinRetainOffset(30L);
                assertThat(kvLogTablet.getSegments()).hasSize(2);
                assertThat(kvLogTablet.localLogStartOffset()).isEqualTo(30L);
            }
        } finally {
            kvLogTablet.close();
        }
    }

    @Test
    void testHighWatermarkMetadataUpdatedAfterSegmentRoll() throws Exception {
        MemoryLogRecords mr =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "c"}));
        logTablet.appendAsLeader(mr);
        assertFetchSizeAndOffsets(0L, 0, Collections.emptyList(), baseRowType);
        logTablet.updateHighWatermark(logTablet.localLogEndOffset());
        assertFetchSizeAndOffsets(0L, mr.sizeInBytes(), Arrays.asList(0L, 1L, 2L), baseRowType);
        logTablet.roll(Optional.empty());
        assertFetchSizeAndOffsets(0L, mr.sizeInBytes(), Arrays.asList(0L, 1L, 2L), baseRowType);
        logTablet.appendAsLeader(mr);
        assertFetchSizeAndOffsets(3L, 0, Collections.emptyList(), baseRowType);
    }

    @Test
    void testAppendInfoFirstOffset() throws Exception {
        MemoryLogRecords mr1 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "c"}));

        LogAppendInfo firstAppendInfo = logTablet.appendAsLeader(mr1);
        assertThat(firstAppendInfo.firstOffset()).isEqualTo(0L);

        MemoryLogRecords mr2 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {4, "d"},
                                new Object[] {5, "e"},
                                new Object[] {6, "f"}));
        LogAppendInfo secondAppendInfo = logTablet.appendAsLeader(mr2);
        assertThat(secondAppendInfo.firstOffset()).isEqualTo(3L);

        logTablet.roll(Optional.empty());
        MemoryLogRecords mr3 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(new Object[] {1, "g"}, new Object[] {2, "h"}));
        LogAppendInfo afterRollAppendInfo = logTablet.appendAsLeader(mr3);
        assertThat(afterRollAppendInfo.firstOffset()).isEqualTo(6L);
    }

    @Test
    void testHighWatermarkMaintenance() throws Exception {
        MemoryLogRecords mr1 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "c"}));
        assertHighWatermark(0L);
        // HighWatermark not changed by append.
        logTablet.appendAsLeader(mr1);
        assertHighWatermark(0L);
        // Update highWatermark as leader.
        logTablet.maybeIncrementHighWatermark(new LogOffsetMetadata(1L));
        assertHighWatermark(1L);
        // Cannot update past the log end offset.
        logTablet.updateHighWatermark(5L);
        assertHighWatermark(3L);
    }

    @Test
    void testFetchUpToLogEndOffset() throws Exception {
        MemoryLogRecords mr1 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "c"}));
        logTablet.appendAsLeader(mr1);

        MemoryLogRecords mr2 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {4, "d"},
                                new Object[] {5, "e"},
                                new Object[] {6, "f"}));
        logTablet.appendAsLeader(mr2);

        for (long i = logTablet.localLogEndOffset(); i < logTablet.localLogEndOffset(); i = i + 1) {
            assertNonEmptyFetch(i, FetchIsolation.LOG_END);
        }
    }

    @Test
    void testFetchUpToHighWatermark() throws Exception {
        MemoryLogRecords mr1 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "c"}));
        logTablet.appendAsLeader(mr1);
        MemoryLogRecords mr2 =
                genMemoryLogRecordsByObject(
                        Arrays.asList(new Object[] {4, "a"}, new Object[] {5, "b"}));
        logTablet.appendAsLeader(mr2);
        assertHighWatermarkBoundedFetches();
        logTablet.updateHighWatermark(3L);
        assertHighWatermarkBoundedFetches();
        logTablet.updateHighWatermark(5L);
        assertHighWatermarkBoundedFetches();
    }

    @Test
    void testActiveWriters() throws Exception {
        long writerId1 = 1L;
        MemoryLogRecords records = genMemoryLogRecordsWithWriterId(DATA1, writerId1, 0, 0L);
        logTablet.appendAsLeader(records);
        WriterStateEntry entry = logTablet.activeWriters().get(writerId1);
        assertThat(entry).isNotNull();
        assertThat(entry.lastBatchSequence()).isEqualTo(0);
        assertThat(entry.firstDataOffset()).isEqualTo(0L);

        long writerId2 = 2L;
        records = genMemoryLogRecordsWithWriterId(DATA1, writerId2, 0, 0L);
        logTablet.appendAsLeader(records);
        entry = logTablet.activeWriters().get(writerId2);
        assertThat(entry).isNotNull();
        assertThat(entry.lastBatchSequence()).isEqualTo(0);
        assertThat(entry.firstDataOffset()).isEqualTo(10L);
    }

    @Test
    void testOffsetFromWriterSnapshotFile() {
        long offset = 23423423L;
        File snapshotFile = writerSnapshotFile(tempDir, offset);
        assertThat(offsetFromFile(snapshotFile)).isEqualTo(offset);
    }

    @Test
    void testNonSequentialAppend() throws Exception {
        long writerId = 1L;
        MemoryLogRecords records = genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0);
        logTablet.appendAsLeader(records);

        MemoryLogRecords nextRecords = genMemoryLogRecordsWithWriterId(DATA1, writerId, 2, 0);
        assertThatThrownBy(() -> logTablet.appendAsLeader(nextRecords))
                .isInstanceOf(OutOfOrderSequenceException.class)
                .hasMessageContaining(
                        String.format(
                                "Out of order batch sequence for writer 1 at offset 19 in table-bucket "
                                        + "TableBucket{tableId=150001, bucket=%s} : 2 (incoming batch seq.), 0 (current batch seq.)",
                                logTablet.getTableBucket().getBucket()));
    }

    @Test
    void testWriterExpireCheckAfterDelete() {
        // Test that "PeriodicWriterExpirationCheck" scheduled task gets canceled after log is
        // deleted.
        ScheduledFuture<?> writerExpireCheck = logTablet.writerExpireCheck();
        assertThat(scheduler.taskRunning(writerExpireCheck)).isTrue();

        logTablet.drop();
        assertThat(scheduler.taskRunning(writerExpireCheck)).isFalse();
    }

    @Test
    void testWriterStateOffsetUpdatedForNonIdempotentData() throws Exception {
        MemoryLogRecords records = genMemoryLogRecordsByObject(DATA1);
        logTablet.appendAsLeader(records);
        takeWriterSnapshot(logTablet);
        assertThat(latestWriterSnapshotOffset(logTablet).get()).isEqualTo(10L);
    }

    @Test
    void testWriterStateTruncateTo() throws Exception {
        logTablet.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {1, "a"})));
        logTablet.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {2, "b"})));
        takeWriterSnapshot(logTablet);

        logTablet.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {3, "c"})));
        takeWriterSnapshot(logTablet);

        logTablet.truncateTo(2L);
        assertThat(latestWriterSnapshotOffset(logTablet).get()).isEqualTo(2L);
        assertThat(latestWriterStateEndOffset(logTablet)).isEqualTo(2);

        logTablet.truncateTo(1L);
        assertThat(latestWriterSnapshotOffset(logTablet).get()).isEqualTo(1L);
        assertThat(latestWriterStateEndOffset(logTablet)).isEqualTo(1);

        logTablet.truncateTo(0L);
        assertThat(latestWriterSnapshotOffset(logTablet)).isNotPresent();
        assertThat(latestWriterStateEndOffset(logTablet)).isEqualTo(0);
    }

    @Test
    void testWriterStateTruncateToWithNoSnapshots() throws Exception {
        // This ensures that the upgrade optimization path cannot be hit after initial loading.
        long writerId = 1L;

        logTablet.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "a"}), writerId, 0, 0L));
        logTablet.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "b"}), writerId, 1, 0L));

        LogTestUtils.deleteWriterSnapshotFiles(logDir);

        logTablet.truncateTo(1L);
        assertThat(activeWritersWithLastBatchSequence(logTablet).size()).isEqualTo(1);

        Integer lastBatchSeq = activeWritersWithLastBatchSequence(logTablet).get(writerId);
        assertThat(lastBatchSeq).isEqualTo(0);
    }

    @Test
    void testInitializeEmptyLocalTailProtectsExistingLog() throws Exception {
        logTablet.initializeEmptyLocalTail(17L);
        logTablet.initializeEmptyLocalTail(17L);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(17L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(17L);
        assertThat(logTablet.getHighWatermark()).isEqualTo(17L);
        assertThatThrownBy(() -> logTablet.initializeEmptyLocalTail(18L))
                .isInstanceOf(IllegalStateException.class);
        logTablet.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {1, "a"})));
        assertThatThrownBy(() -> logTablet.initializeEmptyLocalTail(17L))
                .isInstanceOf(IllegalStateException.class);
        assertThat(logTablet.localLogStartOffset()).isEqualTo(17L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(18L);
    }

    @Test
    void testWriterStateTruncateFullyAndStartAt() throws Exception {
        MemoryLogRecords records =
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {1, "a"}));
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, new MemorySize(records.sizeInBytes()));
        LogTablet log = createLogTablet(conf);
        log.appendAsLeader(records);
        takeWriterSnapshot(log);

        log.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {2, "b"})));
        log.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {3, "c"})));
        takeWriterSnapshot(log);

        assertThat(log.logSegments().size()).isEqualTo(3);
        assertThat(latestWriterStateEndOffset(log)).isEqualTo(3);
        assertThat(latestWriterSnapshotOffset(log)).isEqualTo(Optional.of(3L));

        log.truncateFullyAndStartAt(29);
        assertThat(log.logSegments().size()).isEqualTo(1);
        assertThat(latestWriterStateEndOffset(log)).isEqualTo(29);
        assertThat(latestWriterSnapshotOffset(log).get()).isEqualTo(29);
    }

    @Test
    void testTruncateToBeforeFirstSegmentDeletesHigherOffsetSegment() throws Exception {
        logTablet.truncateFullyAndStartAt(10L);
        logTablet.appendAsLeader(
                genMemoryLogRecordsByObject(Collections.singletonList(new Object[] {1, "a"})));
        LogSegment oldActiveSegment = logTablet.activeLogSegment();
        assertThat(oldActiveSegment.getBaseOffset()).isEqualTo(10L);

        logTablet.truncateTo(5L);

        assertThat(oldActiveSegment.deleted()).isTrue();
        assertThat(logTablet.logSegments())
                .extracting(LogSegment::getBaseOffset)
                .containsExactly(5L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(5L);

        logTablet.close();
        logTablet =
                LogTablet.create(
                        tempDir,
                        PhysicalTablePath.of(DATA1_TABLE_PATH),
                        logDir,
                        conf,
                        new AtomicBoolean(
                                conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                        TestingMetricGroups.TABLET_SERVER_METRICS,
                        0,
                        scheduler,
                        LogFormat.ARROW,
                        1,
                        false,
                        SystemClock.getInstance(),
                        false);

        assertThat(logTablet.logSegments())
                .extracting(LogSegment::getBaseOffset)
                .containsExactly(5L);
        assertThat(logTablet.localLogEndOffset()).isEqualTo(5L);
    }

    @Test
    void testWriterIdExpirationOnSegmentDeletion() throws Exception {
        long writerId1 = 1L;
        MemoryLogRecords records =
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "a"}), writerId1, 0, 0L);
        conf.set(ConfigOptions.LOG_SEGMENT_FILE_SIZE, new MemorySize(records.sizeInBytes()));
        LogTablet log = createLogTablet(conf);
        log.appendAsLeader(records);
        takeWriterSnapshot(log);

        long writerId2 = 2L;
        log.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {2, "b"}), writerId2, 0, 0L));
        log.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {2, "b"}), writerId2, 1, 0L));
        takeWriterSnapshot(log);

        assertThat(log.logSegments().size()).isEqualTo(3);
        assertThat(log.activeWriters().keySet())
                .isEqualTo(new HashSet<>(Arrays.asList(writerId1, writerId2)));

        log.updateHighWatermark(log.localLogEndOffset());

        // TODO add delete log segment logic.
    }

    @Test
    void testWriterSnapshotAfterSegmentRollOnAppend() throws Exception {
        long writerId = 1L;
        MemoryLogRecords records =
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "a"}), writerId, 0, 0L);
        conf.set(
                ConfigOptions.LOG_SEGMENT_FILE_SIZE,
                new MemorySize(records.sizeInBytes() * 2L - 1));
        LogTablet log = createLogTablet(conf);

        log.appendAsLeader(records);

        // The next append should overflow the segment and cause it to roll.
        log.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "a"}), writerId, 1, 0L));

        assertThat(log.logSegments().size()).isEqualTo(2);
        assertThat(log.activeLogSegment().getBaseOffset()).isEqualTo(1L);
        assertThat(latestWriterSnapshotOffset(log)).isEqualTo(Optional.of(1L));

        // Force a reload from the snapshot to check its consistency.
        log.truncateTo(1L);

        assertThat(log.logSegments().size()).isEqualTo(2);
        assertThat(log.activeLogSegment().getBaseOffset()).isEqualTo(1L);
        assertThat(latestWriterSnapshotOffset(log)).isEqualTo(Optional.of(1L));

        Optional<WriterStateEntry> lastEntry = log.writerStateManager().lastEntry(writerId);
        assertThat(lastEntry).isPresent();
        assertThat(lastEntry.get().firstDataOffset()).isEqualTo(0L);
        assertThat(lastEntry.get().lastDataOffset()).isEqualTo(0L);
    }

    @Test
    void testPeriodicWriterIdExpiration() throws Exception {
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofMillis(1000));
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_CHECK_INTERVAL, Duration.ofMillis(1000));
        long writerId1 = 23L;
        LogTablet log = createLogTablet(conf);
        log.appendAsLeader(
                genMemoryLogRecordsWithWriterId(
                        Collections.singletonList(new Object[] {1, "a"}), writerId1, 0, 0L));
        assertThat(log.activeWriters().keySet()).isEqualTo(Collections.singleton(writerId1));
        retry(
                Duration.ofMinutes(1),
                () -> assertThat(log.activeWriters().keySet()).isEqualTo(Collections.emptySet()));
    }

    @Test
    void testFreshWriterCannotSkipFirstSequenceWithManualClock() throws Exception {
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofSeconds(10));
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_CHECK_INTERVAL, Duration.ofSeconds(1));
        ManualClock clock = new ManualClock();
        LogTablet log = createLogTablet(conf, clock);
        try {
            long writerId = 23L;
            assertThatThrownBy(
                            () ->
                                    log.appendAsLeader(
                                            genMemoryLogRecordsWithWriterId(
                                                    DATA1, writerId, 1, 0L)))
                    .isInstanceOf(OutOfOrderSequenceException.class);
            assertThat(log.activeWriters()).isEmpty();
            assertThat(
                            log.appendAsLeader(
                                            genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0L))
                                    .firstOffset())
                    .isZero();
            assertThat(
                            log.appendAsLeader(
                                            genMemoryLogRecordsWithWriterId(DATA1, writerId, 1, 0L))
                                    .firstOffset())
                    .isEqualTo((long) DATA1.size());
            assertThat(activeWritersWithLastBatchSequence(log)).containsEntry(writerId, 1);
            FetchDataInfo fetched =
                    readLog(log, 0L, Integer.MAX_VALUE, FetchIsolation.LOG_END, true);
            assertThat(fetched.getRecords().batches())
                    .hasSize(2)
                    .allSatisfy(
                            batch -> {
                                assertThat(batch.commitTimestamp()).isZero();
                                assertThat(batch.getRecordCount()).isEqualTo(DATA1.size());
                            });
        } finally {
            log.close();
        }
    }

    @Test
    void testPeriodicWriterExpirationUsesManualClock() throws Exception {
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofSeconds(10));
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_CHECK_INTERVAL, Duration.ofSeconds(1));
        ManualClock clock = new ManualClock();
        ManuallyTriggeredScheduledExecutorService executor =
                new ManuallyTriggeredScheduledExecutorService();
        scheduler.shutdown();
        scheduler =
                new FlussScheduler(1) {
                    @Override
                    public ScheduledFuture<?> schedule(
                            String name, Runnable task, long delayMs, long periodMs) {
                        // Trigger the expiration callback synchronously to avoid timer races.
                        return executor.scheduleAtFixedRate(
                                task, delayMs, periodMs, TimeUnit.MILLISECONDS);
                    }
                };
        LogTablet log = createLogTablet(conf, clock);
        try {
            long writerId = 23L;
            log.appendAsLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0L));
            executor.triggerPeriodicScheduledTasks();
            assertThat(log.activeWriters()).containsKey(writerId);
            clock.advanceTime(
                    conf.get(ConfigOptions.WRITER_ID_EXPIRATION_TIME).toMillis() + 1,
                    TimeUnit.MILLISECONDS);
            executor.triggerPeriodicScheduledTasks();
            assertThat(log.activeWriters()).isEmpty();
        } finally {
            log.close();
            executor.shutdown();
        }
    }

    @Test
    void testWriterSnapshotReloadUsesManualClock() throws Exception {
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_TIME, Duration.ofSeconds(10));
        conf.set(ConfigOptions.WRITER_ID_EXPIRATION_CHECK_INTERVAL, Duration.ofSeconds(1));
        ManualClock clock = new ManualClock();
        LogTablet log = createLogTablet(conf, clock);
        File directory = log.getLogDir();
        long writerId = 23L;
        try {
            log.appendAsLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0L));
        } finally {
            log.close();
        }
        log = createLogTablet(conf, clock, directory);
        try {
            assertThat(activeWritersWithLastBatchSequence(log)).containsEntry(writerId, 0);
        } finally {
            log.close();
        }
        clock.advanceTime(
                conf.get(ConfigOptions.WRITER_ID_EXPIRATION_TIME).toMillis() + 1,
                TimeUnit.MILLISECONDS);
        log = createLogTablet(conf, clock, directory);
        try {
            assertThat(log.activeWriters()).isEmpty();
        } finally {
            log.close();
        }
    }

    @ParameterizedTest
    @ValueSource(bytes = {0, 1, 2})
    void testAppendSegmentedBatch(byte magic) throws Exception {
        MultiBytesView view = segmentedBatch(magic);
        MemoryLogRecords first = genMemoryLogRecordsWithWriterId(DATA1.subList(0, 1), 1L, 0, 0L);
        conf.set(
                ConfigOptions.LOG_SEGMENT_FILE_SIZE,
                new MemorySize(first.sizeInBytes() + view.getBytesLength() - 1L));
        LogTablet log = createLogTablet(conf);
        try {
            log.appendAsLeader(first);
            LogAppendInfo info = log.appendAsLeader(view);
            assertThat(log.logSegments()).hasSize(2);
            assertThat(log.activeLogSegment().getBaseOffset()).isEqualTo(1L);
            LogRecordBatch persisted =
                    readLog(log, 1L, view.getBytesLength(), FetchIsolation.LOG_END, true)
                            .getRecords()
                            .batches()
                            .iterator()
                            .next();
            persisted.ensureValid();
            assertThat(persisted.magic()).isEqualTo(magic);
            assertThat(persisted.baseLogOffset()).isEqualTo(1L);
            assertThat(persisted.commitTimestamp()).isPositive().isEqualTo(info.maxTimestamp());
            LogAppendInfo retry = log.appendAsLeader(view);
            assertThat(retry.duplicated()).isTrue();
            assertThat(retry.firstOffset()).isEqualTo(1L);
            assertThat(retry.lastOffset()).isEqualTo(2L);
            assertThat(log.localLogEndOffset()).isEqualTo(3L);
        } finally {
            log.close();
        }
    }

    private static MultiBytesView segmentedBatch(byte magic) throws Exception {
        MemoryLogRecords records =
                DataTestUtils.createBasicMemoryLogRecords(
                        DATA1_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        magic,
                        42L,
                        0,
                        Collections.nCopies(2, ChangeType.APPEND_ONLY),
                        DATA1.subList(0, 2),
                        LogFormat.ARROW,
                        DEFAULT_COMPRESSION,
                        true);
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) records.batchIterator().next();
        return batch.withChangeTypeVector(
                new byte[] {ChangeTypeVector.SKIPPED_BYTE, ChangeType.APPEND_ONLY.toByteValue()});
    }

    @Test
    void testRejectCorruptSegmentedBatch() throws Exception {
        MultiBytesView view = segmentedBatch((byte) 1);
        MemorySegmentBytesView prefix = (MemorySegmentBytesView) view.getBytesView(0);
        MemorySegmentBytesView payload = (MemorySegmentBytesView) view.getBytesView(1);
        MemorySegment header = prefix.getMemorySegment();
        assertCorrupt(MultiBytesView.builder().build());
        assertCorrupt(MultiBytesView.builder().addBytes(new byte[1]).build());
        assertCorrupt(MultiBytesView.builder().addBytes(header, 1, Integer.MAX_VALUE).build());
        assertCorrupt(
                MultiBytesView.builder()
                        .addBytes(header, 0, LogRecordBatchFormat.HEADER_SIZE_UP_TO_MAGIC)
                        .build());
        assertCorrupt(MultiBytesView.builder().addBytes(header, 0, header.size()).build());
        header.put(LogRecordBatchFormat.MAGIC_OFFSET, (byte) -1);
        assertCorrupt(view);
        header.put(LogRecordBatchFormat.MAGIC_OFFSET, (byte) 1);
        int last = header.size() - 1;
        byte original = header.get(last);
        header.put(last, (byte) ~original);
        assertCorrupt(view);
        header.put(last, original);
        MemorySegment data = payload.getMemorySegment();
        data.put(payload.getPosition(), (byte) ~data.get(payload.getPosition()));
        assertCorrupt(view);
        assertThat(logTablet.localLogEndOffset()).isZero();
    }

    private void assertCorrupt(MultiBytesView view) {
        assertThatThrownBy(() -> logTablet.appendAsLeader(view))
                .isInstanceOf(CorruptRecordException.class);
    }

    @Test
    void testDuplicateAppends() throws Exception {
        long writerId = 1L;
        // Pad the beginning of the log.
        for (int i = 0; i <= 5; i++) {
            logTablet.appendAsLeader(
                    genMemoryLogRecordsWithWriterId(
                            Collections.singletonList(new Object[] {1, "a"}), writerId, i, 0L));
        }

        // Append an entry with multiple log records.
        LogAppendInfo multiEntryAppendInfo =
                logTablet.appendAsLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 6, 0L));
        assertThat(multiEntryAppendInfo.lastOffset() - multiEntryAppendInfo.firstOffset() + 1)
                .isEqualTo(DATA1.size());

        // Append a Duplicate of the tail, when the entry at the tail has multiple records.
        LogAppendInfo dupMultiEntryAppendInfo =
                logTablet.appendAsLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 6, 0L));
        assertThat(dupMultiEntryAppendInfo.firstOffset())
                .isEqualTo(multiEntryAppendInfo.firstOffset());
        assertThat(dupMultiEntryAppendInfo.lastOffset())
                .isEqualTo(multiEntryAppendInfo.lastOffset());

        // Append a partial duplicate of the tail. This is not allowed.
        assertThatThrownBy(
                        () ->
                                logTablet.appendAsLeader(
                                        genMemoryLogRecordsWithWriterId(DATA1, writerId, 8, 0L)))
                .isInstanceOf(OutOfOrderSequenceException.class)
                .hasMessageContaining(
                        String.format(
                                "Out of order batch sequence for writer 1 at offset 25 in table-bucket "
                                        + "TableBucket{tableId=150001, bucket=%s} : 8 (incoming batch seq.), 6 (current batch seq.)",
                                logTablet.getTableBucket().getBucket()));

        // Append a duplicate of the batch which is 4th from the tail. This should succeed without
        // error since we retain the batch metadata of the last 5 batches.
        logTablet.appendAsLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 4, 0L));

        // Duplicates at older entries are reported as OutOfOrderSequence errors. batch 1 is removed
        // from writerState.
        assertThatThrownBy(
                        () ->
                                logTablet.appendAsLeader(
                                        genMemoryLogRecordsWithWriterId(DATA1, writerId, 1, 0L)))
                .isInstanceOf(OutOfOrderSequenceException.class)
                .hasMessageContaining(
                        String.format(
                                "Out of order batch sequence for writer 1 at offset 25 in table-bucket "
                                        + "TableBucket{tableId=150001, bucket=%s} : 1 (incoming batch seq.), 6 (current batch seq.)",
                                logTablet.getTableBucket().getBucket()));
    }

    private LogTablet createLogTablet(Configuration config) throws Exception {
        return createLogTablet(config, SystemClock.getInstance());
    }

    private LogTablet createLogTablet(Configuration config, Clock clock) throws Exception {
        File logDir =
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir,
                        DATA1_TABLE_PATH.getDatabaseName(),
                        DATA1_TABLE_ID,
                        DATA1_TABLE_PATH.getTableName());
        return createLogTablet(config, clock, logDir);
    }

    private LogTablet createLogTablet(Configuration config, Clock clock, File logDir)
            throws Exception {
        return LogTablet.create(
                tempDir,
                PhysicalTablePath.of(DATA1_TABLE_PATH),
                logDir,
                config,
                new AtomicBoolean(
                        config.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                TestingMetricGroups.TABLET_SERVER_METRICS,
                0,
                scheduler,
                LogFormat.ARROW,
                1,
                false,
                clock,
                true);
    }

    private void assertFetchSizeAndOffsets(
            long fetchOffset, int expectedSize, List<Long> expectedOffsets, RowType rowType)
            throws Exception {
        FetchDataInfo fetchInfo =
                readLog(logTablet, fetchOffset, 2048, FetchIsolation.HIGH_WATERMARK, false);
        assertThat(fetchInfo.getRecords().sizeInBytes()).isEqualTo(expectedSize);
        List<Long> actualOffsets = new ArrayList<>();
        Iterable<LogRecordBatch> batchIterable = fetchInfo.getRecords().batches();
        try (LogRecordReadContext readContext =
                LogRecordReadContext.createArrowReadContext(
                        baseRowType, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER)) {
            for (LogRecordBatch batch : batchIterable) {
                try (CloseableIterator<LogRecord> iter = batch.records(readContext)) {
                    while (iter.hasNext()) {
                        actualOffsets.add(iter.next().logOffset());
                    }
                }
            }
        }
        assertThat(actualOffsets).isEqualTo(expectedOffsets);
    }

    private void assertHighWatermark(long offset) throws IOException {
        assertThat(logTablet.getHighWatermark()).isEqualTo(offset);
        assertValidLogOffsetMetadata(logTablet.fetchHighWatermarkMetadata());
    }

    private void assertHighWatermarkBoundedFetches() throws Exception {
        for (long offset = 0; offset < logTablet.getHighWatermark(); offset++) {
            assertNonEmptyFetch(offset, FetchIsolation.HIGH_WATERMARK);
        }
        for (long offset = logTablet.getHighWatermark();
                offset <= logTablet.localLogEndOffset();
                offset++) {
            assertEmptyFetch(offset, FetchIsolation.HIGH_WATERMARK);
        }
    }

    private void assertNonEmptyFetch(long offset, FetchIsolation isolation) throws Exception {
        FetchDataInfo readInfo = readLog(logTablet, offset, Integer.MAX_VALUE, isolation, true);

        assertThat(readInfo.getRecords().sizeInBytes() > 0).isTrue();

        try (LogRecordReadContext readContext =
                LogRecordReadContext.createArrowReadContext(
                        baseRowType, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER)) {
            for (LogRecordBatch batch : readInfo.getRecords().batches()) {
                try (CloseableIterator<LogRecord> iter = batch.records(readContext)) {
                    while (iter.hasNext()) {
                        LogRecord record = iter.next();
                        long upperBoundOffset;
                        if (isolation == FetchIsolation.HIGH_WATERMARK) {
                            upperBoundOffset = logTablet.getHighWatermark();
                        } else {
                            upperBoundOffset = logTablet.localLogEndOffset();
                        }
                        assertThat(record.logOffset() < upperBoundOffset).isTrue();
                    }
                }
            }
        }

        assertThat(readInfo.getFetchOffsetMetadata().getMessageOffset()).isEqualTo(offset);
        assertValidLogOffsetMetadata(readInfo.getFetchOffsetMetadata());
    }

    private void assertEmptyFetch(long offset, FetchIsolation isolation) throws Exception {
        FetchDataInfo readInfo = readLog(logTablet, offset, Integer.MAX_VALUE, isolation, true);
        assertThat(readInfo.getRecords().sizeInBytes() == 0).isTrue();
        assertThat(readInfo.getFetchOffsetMetadata().getMessageOffset()).isEqualTo(offset);
        assertValidLogOffsetMetadata(readInfo.getFetchOffsetMetadata());
    }

    private FetchDataInfo readLog(
            LogTablet logTablet,
            long offset,
            int maxLength,
            FetchIsolation isolation,
            boolean minOneMessage)
            throws Exception {
        return logTablet.read(offset, maxLength, isolation, minOneMessage, null, null);
    }

    private void assertValidLogOffsetMetadata(LogOffsetMetadata offsetMetadata) throws IOException {
        assertThat(offsetMetadata.messageOffsetOnly()).isFalse();

        long segmentBaseOffset = offsetMetadata.getSegmentBaseOffset();
        List<LogSegment> logSegments =
                logTablet.logSegments(segmentBaseOffset, segmentBaseOffset + 1);
        assertThat(logSegments.isEmpty()).isFalse();
        LogSegment segment = logSegments.get(0);
        assertThat(segment.getBaseOffset()).isEqualTo(segmentBaseOffset);
        assertThat(offsetMetadata.getRelativePositionInSegment() <= segment.getSizeInBytes())
                .isTrue();

        FetchDataInfo readInfo =
                segment.read(
                        offsetMetadata.getMessageOffset(), 2048, segment.getSizeInBytes(), false);

        if (offsetMetadata.getRelativePositionInSegment() < segment.getSizeInBytes()) {
            assertThat(readInfo.getFetchOffsetMetadata()).isEqualTo(offsetMetadata);
        } else {
            assertThat(readInfo).isNull();
        }
    }

    private Map<Long, Integer> activeWritersWithLastBatchSequence(LogTablet logTablet) {
        Map<Long, Integer> result = new HashMap<>();
        logTablet
                .writerStateManager()
                .activeWriters()
                .forEach((writerId, entry) -> result.put(writerId, entry.lastBatchSequence()));
        return result;
    }

    private void takeWriterSnapshot(LogTablet logTablet) throws IOException {
        logTablet.writerStateManager().takeSnapshot();
    }

    private Optional<Long> latestWriterSnapshotOffset(LogTablet logTablet) {
        return logTablet.writerStateManager().latestSnapshotOffset();
    }

    private long latestWriterStateEndOffset(LogTablet logTablet) {
        return logTablet.writerStateManager().mapEndOffset();
    }
}
