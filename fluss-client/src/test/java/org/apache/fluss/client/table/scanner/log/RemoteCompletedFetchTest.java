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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.exception.LogDecodeException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.ChunkedAllocationManager;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.crc.Crc32C;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.EOFException;
import java.io.File;
import java.io.RandomAccessFile;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.TestData.DATA2;
import static org.apache.fluss.record.TestData.DATA2_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA2_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.record.TestData.DATA2_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA2_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA2_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.DataTestUtils.genLogFile;
import static org.apache.fluss.utils.FlussPaths.remoteLogSegmentDir;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.fluss.client.table.scanner.log.RemoteCompletedFetch}. */
class RemoteCompletedFetchTest {
    private LogScannerStatus logScannerStatus;
    private LogRecordReadContext remoteReadContext;
    private @TempDir File tempDir;
    private TableInfo tableInfo;
    private SchemaGetter schemaGetter;

    @BeforeEach
    void beforeEach() {
        tableInfo = DATA2_TABLE_INFO;
        Map<TableBucket, Long> scanBuckets = new HashMap<>();
        scanBuckets.put(new TableBucket(DATA2_TABLE_ID, 0), 0L);
        scanBuckets.put(new TableBucket(DATA2_TABLE_ID, 1), 0L);
        scanBuckets.put(new TableBucket(DATA2_TABLE_ID, 2), 0L);
        logScannerStatus = new LogScannerStatus();
        logScannerStatus.assignScanBuckets(scanBuckets);
        schemaGetter = new TestingSchemaGetter(DEFAULT_SCHEMA_ID, DATA2_SCHEMA);
        remoteReadContext =
                LogRecordReadContext.createArrowReadContext(
                        DATA2_ROW_TYPE, DEFAULT_SCHEMA_ID, schemaGetter);
    }

    @AfterEach
    void afterEach() {
        if (remoteReadContext != null) {
            remoteReadContext.close();
            remoteReadContext = null;
        }
    }

    @Test
    void testRemoteSegmentCrossesReadBoundary() throws Exception {
        TableBucket bucket = new TableBucket(DATA2_TABLE_ID, 0);
        File path = new File(tempDir, "bounded.log");
        try (FileLogRecords records = FileLogRecords.open(path, false, 1024, false)) {
            for (int i = 0; i < 2; i++) {
                records.append(
                        createRecordsWithoutBaseLogOffset(
                                DATA2_ROW_TYPE,
                                DEFAULT_SCHEMA_ID,
                                i * DATA2.size(),
                                0L,
                                LOG_MAGIC_VALUE_V0,
                                DATA2,
                                LogFormat.ARROW,
                                true));
            }
        }
        RemoteCompletedFetch fetch =
                new RemoteCompletedFetch(
                        bucket,
                        DATA2_TABLE_PATH,
                        FileLogRecords.open(path, false),
                        2L * DATA2.size(),
                        DATA2.size(),
                        true,
                        remoteReadContext,
                        logScannerStatus,
                        true,
                        0L,
                        () -> {});
        assertThat(fetch.highWatermark).isEqualTo(2L * DATA2.size());
        assertThat(fetch.fetchRecords(100)).hasSize(DATA2.size());
        assertThat(fetch.nextFetchOffset()).isEqualTo(DATA2.size());
    }

    @Test
    void testSimple() throws Exception {
        long fetchOffset = 0L;
        TableBucket tableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        AtomicBoolean recycleCalled = new AtomicBoolean(false);
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        tableBucket, DATA2_PHYSICAL_TABLE_PATH, DATA2, LogFormat.ARROW);
        RemoteCompletedFetch completedFetch =
                makeCompletedFetch(
                        tableBucket,
                        fileLogRecords,
                        fetchOffset,
                        null,
                        () -> recycleCalled.set(true));

        List<ScanRecord> scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(8);
        assertThat(scanRecords.get(0).logOffset()).isEqualTo(0L);

        assertThat(recycleCalled.get()).isFalse();
        scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(2);
        assertThat(scanRecords.get(0).logOffset()).isEqualTo(8L);
        // when read finish, the file channel should be closed.
        assertThat(fileLogRecords.channel().isOpen()).isFalse();
        // and recycle should be called.
        assertThat(recycleCalled.get()).isTrue();

        // no more records can be read
        scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectedFileReadRespectsCrcSetting(boolean checkCrc) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        FileLogRecords file =
                createFileLogRecords(
                        tableBucket, DATA2_PHYSICAL_TABLE_PATH, DATA2, LogFormat.ARROW);
        // Corrupt the last (unselected) column's body. Projection must not suppress validation
        // when CRC is enabled, and must not read/decompress this buffer when CRC is disabled.
        try (RandomAccessFile writable = new RandomAccessFile(file.file(), "rw")) {
            long position = writable.length() - 8;
            writable.seek(position);
            int value = writable.read();
            writable.seek(position);
            writable.write(value ^ 0xff);
        }
        try (LogRecordReadContext context =
                LogRecordReadContext.createReadContext(
                        tableInfo,
                        true,
                        LogRecordReadContext.SchemaResolution.TARGET,
                        Projection.of(new int[] {0, 0}),
                        schemaGetter,
                        null)) {
            RemoteCompletedFetch fetch =
                    new RemoteCompletedFetch(
                            tableBucket,
                            DATA2_TABLE_PATH,
                            file,
                            10L,
                            10L,
                            false,
                            context,
                            logScannerStatus,
                            checkCrc,
                            0L,
                            () -> {});
            try {
                if (checkCrc) {
                    assertThatThrownBy(() -> fetch.fetchRecords(10))
                            .isInstanceOfSatisfying(
                                    LogDecodeException.class,
                                    e -> {
                                        assertThat(e.getTableBucket()).isEqualTo(tableBucket);
                                        assertThat(e.getOffset()).isZero();
                                        assertThat(e.getNextOffset()).isEmpty();
                                    })
                            .hasRootCauseInstanceOf(CorruptMessageException.class);
                } else {
                    List<ScanRecord> records = fetch.fetchRecords(10);
                    assertThat(records).hasSize(DATA2.size());
                    for (int i = 0; i < records.size(); i++) {
                        assertThat(records.get(i).logOffset()).isEqualTo(i);
                        assertThat(records.get(i).getRow().getInt(0)).isEqualTo(DATA2.get(i)[0]);
                        assertThat(records.get(i).getRow().getInt(1)).isEqualTo(DATA2.get(i)[0]);
                    }
                }
            } finally {
                fetch.drain();
            }
            assertThat(context.getBufferAllocator().getAllocatedMemory()).isZero();
        }
    }

    @Test
    void testProjectedPayloadDecodeFailureReportsResumeOffset() throws Exception {
        byte magic = LOG_MAGIC_VALUE_V0;
        MemoryLogRecords records =
                createRecordsWithoutBaseLogOffset(
                        DATA2_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        magic,
                        DATA2,
                        LogFormat.ARROW,
                        true);
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes, 0, bytes.length);
        MemorySegment segment = MemorySegment.wrap(bytes);
        int arrowOffset = recordBatchHeaderSize(magic);
        segment.putInt(arrowOffset, bytes.length - arrowOffset);
        int schemaOffset = schemaIdOffset(magic);
        long crc = Crc32C.compute(bytes, schemaOffset, bytes.length - schemaOffset);
        segment.putInt(crcOffset(magic), (int) crc);
        File path = new File(tempDir, "invalid-arrow-metadata.log");
        Files.write(path.toPath(), bytes);

        TableBucket bucket = new TableBucket(DATA2_TABLE_ID, 0);
        RemoteCompletedFetch fetch =
                makeCompletedFetch(
                        bucket, FileLogRecords.open(path, false), 0L, Projection.of(new int[] {0}));
        try (LogRecordReadContext context = fetch.readContext) {
            try {
                assertThatThrownBy(() -> fetch.fetchRecords(10))
                        .isInstanceOfSatisfying(
                                LogDecodeException.class,
                                e -> {
                                    assertThat(e.getOffset()).isZero();
                                    assertThat(e.getNextOffset()).hasValue(DATA2.size());
                                })
                        .hasRootCauseInstanceOf(IllegalArgumentException.class)
                        .hasStackTraceContaining("Invalid Arrow metadata length");
            } finally {
                fetch.drain();
            }
        }
    }

    @Test
    void testFetchForPartitionTable() throws Exception {
        long fetchOffset = 0L;
        TableBucket tb = new TableBucket(DATA2_TABLE_ID, (long) 0, 0);
        AtomicBoolean recycleCalled = new AtomicBoolean(false);
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        tb,
                        PhysicalTablePath.of(DATA2_TABLE_PATH, "20240904"),
                        DATA2,
                        LogFormat.ARROW);
        RemoteCompletedFetch completedFetch =
                makeCompletedFetch(
                        tb, fileLogRecords, fetchOffset, null, () -> recycleCalled.set(true));

        List<ScanRecord> scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(8);
        assertThat(scanRecords.get(0).logOffset()).isEqualTo(0L);

        assertThat(recycleCalled.get()).isFalse();
        scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(2);
        assertThat(scanRecords.get(0).logOffset()).isEqualTo(8L);
        // when read finish, the file channel should be closed.
        assertThat(fileLogRecords.channel().isOpen()).isFalse();
        // and recycle should be called.
        assertThat(recycleCalled.get()).isTrue();

        // no more records can be read
        scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(0);
    }

    @ParameterizedTest
    @EnumSource(FileReadFailure.class)
    void testRemoteFileReadFailureRemainsAFetchException(FileReadFailure failure) throws Exception {
        TableBucket bucket = new TableBucket(DATA2_TABLE_ID, 0);
        FileLogRecords file =
                createFileLogRecords(bucket, DATA2_PHYSICAL_TABLE_PATH, DATA2, LogFormat.ARROW);
        long scanOffset = 3L;
        RemoteCompletedFetch fetch = makeCompletedFetch(bucket, file, scanOffset, null);
        try (LogRecordReadContext context = fetch.readContext) {
            try {
                if (failure == FileReadFailure.CLOSED_CHANNEL) {
                    file.closeHandlers();
                } else {
                    try (RandomAccessFile writable = new RandomAccessFile(file.file(), "rw")) {
                        writable.setLength(
                                failure == FileReadFailure.TRUNCATED_HEADER
                                        ? LOG_OVERHEAD - 1
                                        : file.sizeInBytes() - 1);
                    }
                }
                assertThatThrownBy(() -> fetch.fetchRecords(10))
                        .isExactlyInstanceOf(FetchException.class)
                        .hasRootCauseInstanceOf(
                                failure == FileReadFailure.CLOSED_CHANNEL
                                        ? ClosedChannelException.class
                                        : EOFException.class);
                assertThat(fetch.nextFetchOffset()).isEqualTo(scanOffset);
            } finally {
                fetch.drain();
            }
        }
    }

    private enum FileReadFailure {
        CLOSED_CHANNEL,
        TRUNCATED_HEADER,
        TRUNCATED_BATCH
    }

    @Test
    void testNegativeFetchCount() throws Exception {
        long fetchOffset = 0L;
        TableBucket tableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        tableBucket, DATA2_PHYSICAL_TABLE_PATH, DATA2, LogFormat.ARROW);
        RemoteCompletedFetch completedFetch =
                makeCompletedFetch(tableBucket, fileLogRecords, fetchOffset, null);

        List<ScanRecord> scanRecords = completedFetch.fetchRecords(-10);
        assertThat(scanRecords.size()).isEqualTo(0);
    }

    @Test
    void testNoRecordsInFetch() throws Exception {
        long fetchOffset = 0L;
        TableBucket tableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        FileLogRecords fileLogRecords =
                createFileLogRecords(
                        tableBucket,
                        DATA2_PHYSICAL_TABLE_PATH,
                        Collections.emptyList(),
                        LogFormat.ARROW);
        RemoteCompletedFetch completedFetch =
                makeCompletedFetch(tableBucket, fileLogRecords, fetchOffset, null);

        List<ScanRecord> scanRecords = completedFetch.fetchRecords(10);
        assertThat(scanRecords.size()).isEqualTo(0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"INDEXED", "ARROW"})
    void testProjection(String format) throws Exception {
        LogFormat logFormat = LogFormat.fromString(format);
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .withComment("a is first column")
                        .column("b", DataTypes.STRING())
                        .withComment("b is second column")
                        .column("c", DataTypes.STRING())
                        .withComment("c is adding column")
                        .build();
        tableInfo =
                TableInfo.of(
                        DATA2_TABLE_PATH,
                        DATA2_TABLE_ID,
                        1,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(3)
                                .logFormat(logFormat)
                                .build(),
                        DEFAULT_REMOTE_DATA_DIR,
                        System.currentTimeMillis(),
                        System.currentTimeMillis());
        long fetchOffset = 0L;
        TableBucket tableBucket = new TableBucket(DATA2_TABLE_ID, 0);
        FileLogRecords fileLogRecords =
                createFileLogRecords(tableBucket, DATA2_PHYSICAL_TABLE_PATH, DATA2, logFormat);
        RemoteCompletedFetch completedFetch =
                makeCompletedFetch(
                        tableBucket, fileLogRecords, fetchOffset, Projection.of(new int[] {0, 2}));

        List<ScanRecord> scanRecords = completedFetch.fetchRecords(8);
        List<Object[]> expectedObjects =
                Arrays.asList(
                        new Object[] {1, "hello"},
                        new Object[] {2, "hi"},
                        new Object[] {3, "nihao"},
                        new Object[] {4, "hello world"},
                        new Object[] {5, "hi world"},
                        new Object[] {6, "nihao world"},
                        new Object[] {7, "hello world2"},
                        new Object[] {8, "hi world2"});
        assertThat(scanRecords.size()).isEqualTo(8);
        for (int i = 0; i < scanRecords.size(); i++) {
            Object[] expectObject = expectedObjects.get(i);
            ScanRecord actualRecord = scanRecords.get(i);
            assertThat(actualRecord.logOffset()).isEqualTo(i);
            assertThat(actualRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
            InternalRow row = actualRecord.getRow();
            assertThat(row.getInt(0)).isEqualTo(expectObject[0]);
            assertThat(row.getString(1).toString()).isEqualTo(expectObject[1]);
        }

        completedFetch =
                makeCompletedFetch(
                        tableBucket, fileLogRecords, fetchOffset, Projection.of(new int[] {2, 0}));
        scanRecords = completedFetch.fetchRecords(8);
        assertThat(scanRecords.size()).isEqualTo(8);
        for (int i = 0; i < scanRecords.size(); i++) {
            Object[] expectObject = expectedObjects.get(i);
            ScanRecord actualRecord = scanRecords.get(i);
            assertThat(actualRecord.logOffset()).isEqualTo(i);
            assertThat(actualRecord.getChangeType()).isEqualTo(ChangeType.APPEND_ONLY);
            InternalRow row = actualRecord.getRow();
            assertThat(row.getString(0).toString()).isEqualTo(expectObject[1]);
            assertThat(row.getInt(1)).isEqualTo(expectObject[0]);
        }
    }

    private FileLogRecords createFileLogRecords(
            TableBucket tableBucket,
            PhysicalTablePath physicalTablePath,
            List<Object[]> objects,
            LogFormat logFormat)
            throws Exception {
        UUID segmentId = UUID.randomUUID();
        RemoteLogSegment remoteLogSegment =
                RemoteLogSegment.Builder.builder()
                        .tableBucket(tableBucket)
                        .physicalTablePath(physicalTablePath)
                        .remoteLogSegmentId(segmentId)
                        .remoteLogStartOffset(0L)
                        .remoteLogEndOffset(9L)
                        .segmentSizeInBytes(Integer.MAX_VALUE)
                        .build();
        File logFile =
                genRemoteLogSegmentFile(
                        DATA2_ROW_TYPE, tempDir, remoteLogSegment, objects, 0L, logFormat);
        return FileLogRecords.open(logFile, false);
    }

    private RemoteCompletedFetch makeCompletedFetch(
            TableBucket tableBucket,
            FileLogRecords fileLogRecords,
            long fetchOffset,
            @Nullable Projection projection,
            Runnable recycle) {
        return new RemoteCompletedFetch(
                tableBucket,
                DATA2_TABLE_PATH,
                fileLogRecords,
                10L,
                10L,
                false,
                LogRecordReadContext.createReadContext(
                        tableInfo,
                        true,
                        LogRecordReadContext.SchemaResolution.DYNAMIC,
                        projection,
                        schemaGetter,
                        new ChunkedAllocationManager.ChunkedFactory()),
                logScannerStatus,
                true,
                fetchOffset,
                recycle);
    }

    private RemoteCompletedFetch makeCompletedFetch(
            TableBucket tableBucket,
            FileLogRecords fileLogRecords,
            long fetchOffset,
            @Nullable Projection projection) {
        return makeCompletedFetch(tableBucket, fileLogRecords, fetchOffset, projection, () -> {});
    }

    private static File genRemoteLogSegmentFile(
            RowType rowType,
            File remoteLogTabletDir,
            RemoteLogSegment remoteLogSegment,
            List<Object[]> objects,
            long baseOffset,
            LogFormat logFormat)
            throws Exception {
        FsPath remoteLogSegmentDir =
                remoteLogSegmentDir(
                        new FsPath(remoteLogTabletDir.getAbsolutePath()),
                        remoteLogSegment.remoteLogSegmentId());
        return genLogFile(
                rowType, new File(remoteLogSegmentDir.toString()), objects, baseOffset, logFormat);
    }
}
