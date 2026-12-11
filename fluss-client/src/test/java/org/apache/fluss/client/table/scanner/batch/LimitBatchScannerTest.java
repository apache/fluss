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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.client.metadata.TestingClientSchemaGetter;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.log.LogScannerImpl;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.LimitScanRequest;
import org.apache.fluss.rpc.messages.LimitScanResponse;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.ListOffsetsResponse;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.client.admin.OffsetSpec.LIST_EARLIEST_OFFSET;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LimitBatchScanner}. */
class LimitBatchScannerTest {
    private static final TableBucket BUCKET = new TableBucket(DATA1_TABLE_ID, 0);

    @Test
    void testZeroLimitDoesNotNeedMetadataOrRpc() throws Exception {
        try (LimitBatchScanner scanner = scannerWithoutRpc(0)) {
            assertThat(scanner.pollBatch(Duration.ZERO)).isNull();
        }
    }

    @Test
    void testNegativeLimitRejectedBeforeMetadataAccess() {
        assertThatThrownBy(() -> scannerWithoutRpc(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("limit must be non-negative, but got -1.");
    }

    @Test
    void testCloseCancelsOffsetRequests() throws Exception {
        RetainedLogGateway gateway = new RetainedLogGateway(MemoryLogRecords.EMPTY);
        Configuration conf = new Configuration();
        try (LimitBatchScanner scanner =
                new LimitBatchScanner(
                        conf,
                        DATA1_TABLE_INFO,
                        BUCKET,
                        null,
                        metadata(DATA1_TABLE_INFO, gateway),
                        null,
                        1,
                        () -> {
                            throw new AssertionError("Offsets are still pending");
                        })) {
            assertThat(scanner.pollBatch(Duration.ZERO).hasNext()).isFalse();
        }
        assertThat(gateway.start.isCancelled()).isTrue();
        assertThat(gateway.end.isCancelled()).isTrue();
    }

    @Test
    void testProjectedRowsRemainReadableAfterFallbackCloses() throws Exception {
        TableInfo table =
                TableInfo.of(
                        DATA1_TABLE_INFO.getTablePath(),
                        DATA1_TABLE_ID,
                        DATA1_TABLE_INFO.getSchemaId(),
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.INT())
                                                .column(
                                                        "nested",
                                                        DataTypes.ROW(
                                                                DataTypes.FIELD(
                                                                        "value",
                                                                        DataTypes.STRING())))
                                                .column("label", DataTypes.STRING())
                                                .deduplicationKey("id")
                                                .build())
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        DEFAULT_REMOTE_DATA_DIR,
                        0,
                        0);
        MemoryLogRecords records =
                createRecordsWithoutBaseLogOffset(
                        table.getRowType().project(new int[] {1, 2}),
                        table.getSchemaId(),
                        0L,
                        -1L,
                        LOG_MAGIC_VALUE_V2,
                        Arrays.asList(
                                new Object[] {row("inside-1"), "one"},
                                new Object[] {row("inside-2"), "two"}),
                        LogFormat.ARROW,
                        true);
        RetainedLogGateway gateway = new RetainedLogGateway(records);
        gateway.start.complete(offsetResponse(0));
        gateway.end.complete(offsetResponse(2));
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        TestingMetadataUpdater updater = metadata(table, gateway);
        TestingClientSchemaGetter schemaGetter =
                new TestingClientSchemaGetter(
                        table.getTablePath(), table.getSchemaInfo(), updater, conf);
        int[] projection = {2, 1};
        Duration timeout = Duration.ofSeconds(10);
        try (RemoteFileDownloader downloader = new RemoteFileDownloader(1);
                LogScannerImpl fallback =
                        new LogScannerImpl(
                                conf,
                                table,
                                updater,
                                TestingClientMetricGroup.newInstance(),
                                downloader,
                                projection,
                                schemaGetter,
                                null,
                                null);
                LimitBatchScanner scanner =
                        new LimitBatchScanner(
                                conf,
                                table,
                                BUCKET,
                                schemaGetter,
                                updater,
                                projection,
                                2,
                                () -> fallback)) {
            assertThat(scanner.pollBatch(timeout).hasNext()).isFalse();
            assertThat(scanner.pollBatch(timeout).hasNext()).isFalse();
            try (CloseableIterator<InternalRow> rows = scanner.pollBatch(timeout)) {
                assertThatThrownBy(() -> fallback.poll(Duration.ZERO))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("closed");
                assertProjectedRow(rows.next(), "one", "inside-1");
                assertProjectedRow(rows.next(), "two", "inside-2");
                assertThat(rows.hasNext()).isFalse();
            }
            assertThat(scanner.pollBatch(Duration.ZERO)).isNull();
        }
    }

    private static void assertProjectedRow(InternalRow row, String label, String nested) {
        assertThat(row.getFieldCount()).isEqualTo(2);
        assertThat(row.getString(0).toString()).isEqualTo(label);
        assertThat(row.getRow(1, 1).getString(0).toString()).isEqualTo(nested);
    }

    private static TestingMetadataUpdater metadata(TableInfo table, RetainedLogGateway gateway) {
        return TestingMetadataUpdater.builder(Collections.singletonMap(table.getTablePath(), table))
                .withTabletServerGateway(NODE1.id(), gateway)
                .build();
    }

    private static ListOffsetsResponse offsetResponse(long offset) {
        ListOffsetsResponse response = new ListOffsetsResponse();
        response.addBucketsResp().setBucketId(BUCKET.getBucket()).setOffset(offset);
        return response;
    }

    private static final class RetainedLogGateway extends TestTabletServerGateway {
        private final CompletableFuture<ListOffsetsResponse> start = new CompletableFuture<>();
        private final CompletableFuture<ListOffsetsResponse> end = new CompletableFuture<>();
        private final MemoryLogRecords records;

        private RetainedLogGateway(MemoryLogRecords records) {
            super(false, Collections.emptySet());
            this.records = records;
        }

        @Override
        public CompletableFuture<LimitScanResponse> limitScan(LimitScanRequest request) {
            return CompletableFuture.completedFuture(
                    new LimitScanResponse()
                            .setErrorCode(Errors.LOG_OFFSET_OUT_OF_RANGE_EXCEPTION.code()));
        }

        @Override
        public CompletableFuture<ListOffsetsResponse> listOffsets(ListOffsetsRequest request) {
            return request.getOffsetType() == LIST_EARLIEST_OFFSET ? start : end;
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            return CompletableFuture.completedFuture(
                    makeFetchLogResponse(
                            Collections.singletonMap(
                                    BUCKET,
                                    FetchLogResultForBucket.records(
                                            BUCKET, records, 2L, -1L, -1L))));
        }
    }

    private static LimitBatchScanner scannerWithoutRpc(int limit) {
        return new LimitBatchScanner(
                new Configuration(), DATA1_TABLE_INFO, BUCKET, null, null, null, limit, null);
    }
}
