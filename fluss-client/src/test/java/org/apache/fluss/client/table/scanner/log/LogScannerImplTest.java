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

import org.apache.fluss.client.metadata.TestingClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.LogDecodeException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.utils.crc.Crc32C;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class LogScannerImplTest {

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(30);

    private final TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);

    @ParameterizedTest(name = "{0}, {1}")
    @CsvSource({
        "ROWS, NEXT_OFFSET",
        "ROWS, SAME_OFFSET",
        "ROWS, UNSUBSCRIBE_SAME_OFFSET",
        "FILTERED_ROWS, NEXT_OFFSET",
        "ARROW, NEXT_OFFSET",
        "ARROW, SAME_OFFSET",
        "ARROW, UNSUBSCRIBE_SAME_OFFSET"
    })
    void testResumeScanningAfterUndecodableBatch(PollMode pollMode, ResumeMode resumeMode)
            throws Exception {
        boolean arrowBatches = pollMode == PollMode.ARROW;
        TreeMap<Long, MemoryLogRecords> logFromOffset = new TreeMap<>();
        logFromOffset.put(0L, concat(batch(0L), undecodableBatch(batch(10L))));
        logFromOffset.put(10L, batch(10L));
        logFromOffset.put(20L, batch(20L));
        Configuration conf = new Configuration();
        TestingMetadataUpdater metadataUpdater =
                TestingMetadataUpdater.builder(
                                Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO))
                        .withTabletServerGateway(
                                NODE1.id(), new FixedLogTabletServerGateway(logFromOffset, 30L))
                        .build();

        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScannerImpl scanner =
                        new LogScannerImpl(
                                conf,
                                DATA1_TABLE_INFO,
                                metadataUpdater,
                                TestingClientMetricGroup.newInstance(),
                                downloader,
                                null,
                                new TestingClientSchemaGetter(
                                        DATA1_TABLE_PATH,
                                        DATA1_TABLE_INFO.getSchemaInfo(),
                                        metadataUpdater,
                                        conf),
                                null,
                                null,
                                ReadMode.HIGH_WATERMARK,
                                false)) {
            scanner.subscribe(tb.getBucket(), 0L);
            if (pollMode == PollMode.FILTERED_ROWS) {
                ScanRecords progress =
                        scanner.pollFiltered(POLL_TIMEOUT, (bucket, record) -> false);
                assertThat(progress.isEmpty()).isTrue();
                assertThat(progress.consumedUpToOffset(tb)).isEqualTo(10L);
            } else {
                assertThat(awaitOffsets(scanner, arrowBatches, 10))
                        .containsExactlyElementsOf(range(0, 10));
            }

            LogDecodeException failure =
                    catchThrowableOfType(
                            LogDecodeException.class,
                            () -> pollOffsets(scanner, arrowBatches, POLL_TIMEOUT));
            assertThat(failure).isNotNull();
            assertThat(failure.getTableBucket()).isEqualTo(tb);
            assertThat(failure.getOffset()).isEqualTo(10L);
            assertThat(failure.getNextOffset()).hasValue(20L);
            assertThatThrownBy(() -> pollOffsets(scanner, arrowBatches, POLL_TIMEOUT))
                    .isInstanceOfSatisfying(
                            LogDecodeException.class,
                            repeated ->
                                    assertThat(repeated.getNextOffset())
                                            .isEqualTo(failure.getNextOffset()));

            long resumeOffset = failure.getNextOffset().getAsLong();
            if (resumeMode != ResumeMode.NEXT_OFFSET) {
                if (resumeMode == ResumeMode.UNSUBSCRIBE_SAME_OFFSET) {
                    scanner.unsubscribe(tb.getBucket());
                }
                resumeOffset = failure.getOffset();
            }
            scanner.subscribe(tb.getBucket(), resumeOffset);
            assertThat(awaitOffsets(scanner, arrowBatches, 10))
                    .containsExactlyElementsOf(range(resumeOffset, resumeOffset + 10));
        }
    }

    @ParameterizedTest
    @EnumSource(PollMode.class)
    void testBoundedPrefetchPreservesProgressOnMissingLeader(PollMode mode) throws Exception {
        TreeMap<Long, MemoryLogRecords> records = new TreeMap<>();
        records.put(0L, batch(0L));
        AtomicBoolean dropped = new AtomicBoolean();
        TestTabletServerGateway gateway =
                new FixedLogTabletServerGateway(records, 10L) {
                    @Override
                    public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
                        dropped.set(true);
                        return super.fetchLog(request);
                    }
                };
        Configuration conf = new Configuration();
        TestingMetadataUpdater updater =
                new TestingMetadataUpdater(
                        TestingMetadataUpdater.COORDINATOR,
                        Arrays.asList(
                                NODE1, TestingMetadataUpdater.NODE2, TestingMetadataUpdater.NODE3),
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO),
                        Collections.singletonMap(NODE1.id(), gateway),
                        conf) {
                    @Override
                    public Optional<BucketLocation> getBucketLocation(TableBucket bucket) {
                        return dropped.get() ? Optional.empty() : super.getBucketLocation(bucket);
                    }

                    @Override
                    public void updateTableOrPartitionMetadata(TablePath path, Long partitionId) {
                        throw new TableNotExistException("Table dropped after fetch");
                    }
                };
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScannerImpl scanner =
                        new LogScannerImpl(
                                conf,
                                DATA1_TABLE_INFO,
                                updater,
                                TestingClientMetricGroup.newInstance(),
                                downloader,
                                null,
                                new TestingClientSchemaGetter(
                                        DATA1_TABLE_PATH,
                                        DATA1_TABLE_INFO.getSchemaInfo(),
                                        updater,
                                        conf),
                                null,
                                null,
                                ReadMode.HIGH_WATERMARK,
                                true)) {
            scanner.subscribe(tb.getBucket(), 0L);
            if (mode == PollMode.FILTERED_ROWS) {
                ScanRecords progress =
                        scanner.pollFiltered(POLL_TIMEOUT, (bucket, record) -> false);
                assertThat(progress.consumedUpToOffset(tb)).isEqualTo(10L);
            } else {
                assertThat(pollOffsets(scanner, mode == PollMode.ARROW, POLL_TIMEOUT))
                        .containsExactlyElementsOf(range(0, 10));
            }
            assertThatThrownBy(() -> pollOffsets(scanner, mode == PollMode.ARROW, POLL_TIMEOUT))
                    .isInstanceOf(TableNotExistException.class);
        }
    }

    private static MemoryLogRecords batch(long baseOffset) throws Exception {
        return createRecordsWithoutBaseLogOffset(
                DATA1_ROW_TYPE,
                DEFAULT_SCHEMA_ID,
                baseOffset,
                -1L,
                LOG_MAGIC_VALUE_V2,
                DATA1,
                LogFormat.ARROW,
                true);
    }

    private static MemoryLogRecords undecodableBatch(MemoryLogRecords batch) {
        byte[] bytes = toBytes(batch);
        byte magic = bytes[MAGIC_OFFSET];
        Arrays.fill(bytes, recordBatchHeaderSize(magic), bytes.length, (byte) 0xff);
        int crcStart = schemaIdOffset(magic);
        long crc = Crc32C.compute(bytes, crcStart, bytes.length - crcStart);
        MemorySegment.wrap(bytes).putInt(crcOffset(magic), (int) crc);
        return MemoryLogRecords.pointToBytes(bytes);
    }

    private static MemoryLogRecords concat(MemoryLogRecords first, MemoryLogRecords second) {
        byte[] head = toBytes(first);
        byte[] tail = toBytes(second);
        byte[] bytes = Arrays.copyOf(head, head.length + tail.length);
        System.arraycopy(tail, 0, bytes, head.length, tail.length);
        return MemoryLogRecords.pointToBytes(bytes);
    }

    private static byte[] toBytes(MemoryLogRecords records) {
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes, 0, bytes.length);
        return bytes;
    }

    private List<Long> awaitOffsets(LogScannerImpl scanner, boolean arrowBatches, int count) {
        List<Long> offsets = new ArrayList<>();
        retry(
                POLL_TIMEOUT,
                () -> {
                    offsets.addAll(pollOffsets(scanner, arrowBatches, Duration.ofMillis(100)));
                    assertThat(offsets).hasSizeGreaterThanOrEqualTo(count);
                });
        return offsets;
    }

    private List<Long> pollOffsets(LogScannerImpl scanner, boolean arrowBatches, Duration timeout) {
        List<Long> offsets = new ArrayList<>();
        if (arrowBatches) {
            try (ArrowScanRecords records = scanner.pollRecordBatch(timeout)) {
                for (ArrowBatchData batch : records.records(tb)) {
                    long baseOffset = batch.getBaseLogOffset();
                    offsets.addAll(range(baseOffset, baseOffset + batch.getRecordCount()));
                }
            }
        } else {
            for (ScanRecord record : scanner.poll(timeout).records(tb)) {
                offsets.add(record.logOffset());
            }
        }
        return offsets;
    }

    private static List<Long> range(long from, long to) {
        List<Long> range = new ArrayList<>();
        for (long offset = from; offset < to; offset++) {
            range.add(offset);
        }
        return range;
    }

    private enum PollMode {
        ROWS,
        FILTERED_ROWS,
        ARROW
    }

    private enum ResumeMode {
        NEXT_OFFSET,
        SAME_OFFSET,
        UNSUBSCRIBE_SAME_OFFSET
    }

    private static class FixedLogTabletServerGateway extends TestTabletServerGateway {
        private final TreeMap<Long, MemoryLogRecords> logFromOffset;
        private final long highWatermark;

        FixedLogTabletServerGateway(
                TreeMap<Long, MemoryLogRecords> logFromOffset, long highWatermark) {
            super(false, Collections.emptySet());
            this.logFromOffset = logFromOffset;
            this.highWatermark = highWatermark;
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            Map<TableBucket, FetchLogResultForBucket> resultForBucketMap = new HashMap<>();
            for (Map.Entry<TableBucket, FetchReqInfo> entry : getFetchLogData(request).entrySet()) {
                long fetchOffset = entry.getValue().getFetchOffset();
                MemoryLogRecords records =
                        fetchOffset < highWatermark
                                ? logFromOffset.floorEntry(fetchOffset).getValue()
                                : MemoryLogRecords.EMPTY;
                resultForBucketMap.put(
                        entry.getKey(),
                        FetchLogResultForBucket.records(
                                entry.getKey(), records, highWatermark, -1L, -1L));
            }
            return CompletableFuture.completedFuture(makeFetchLogResponse(resultForBucketMap));
        }
    }
}
