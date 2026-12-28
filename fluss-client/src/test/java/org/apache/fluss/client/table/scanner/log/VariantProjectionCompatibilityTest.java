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

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.VariantFieldProjection;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.compression.ArrowCompressionInfo;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.PreAllocatedPagedOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MemoryLogRecordsArrowBuilder;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.remote.RemoteLogFetchInfo;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.PbApiVersion;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.server.NettyServer;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.ShreddedField;
import org.apache.fluss.types.variant.ShreddingSchema;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.NetUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getFetchLogData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeFetchLogResponse;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Exercises real FetchLog negotiation, returned Arrow records and remote-file downloads. */
class VariantProjectionCompatibilityTest {
    private static final RowType TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("v", DataTypes.VARIANT()),
                    DataTypes.FIELD("tail", DataTypes.INT()));
    private static final TablePath TABLE_PATH = TablePath.of("db", "variant_projection");
    private static final TableBucket BUCKET = new TableBucket(1, 0);
    private static final List<Variant> VALUES =
            Arrays.asList(
                    Variant.fromJson("{\"x\":7,\"other\":\"unselected\",\"residual\":[1,null]}"),
                    Variant.fromJson("{\"x\":\"text\",\"other\":\"unselected\"}"),
                    Variant.fromJson("{\"x\":null,\"other\":\"unselected\"}"),
                    Variant.fromJson("{\"other\":\"unselected\"}"),
                    Variant.fromJson("null"),
                    null,
                    Variant.fromJson("{\"x\":{\"nested\":3},\"other\":\"unselected\"}"));
    private static final TestingSchemaGetter SCHEMAS = new TestingSchemaGetter(1, TYPE);
    private static final int ROW_COUNT = 3 * VALUES.size();
    @TempDir private Path tempDir;

    @Test
    void testV1V0AndRemoteReturnIdenticalRecords() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.NETTY_CLIENT_NUM_NETWORK_THREADS, 1);
        TableInfo table =
                TableInfo.of(
                        TABLE_PATH,
                        1,
                        1,
                        TableDescriptor.builder()
                                .schema(Schema.newBuilder().fromRowType(TYPE).build())
                                .distributedBy(1)
                                .logFormat(LogFormat.ARROW)
                                .build(),
                        tempDir.toUri().toString(),
                        0,
                        0);
        UUID segmentId = UUID.randomUUID();
        FsPath remoteDir = new FsPath(tempDir.toUri());
        FsPath remoteFile =
                FlussPaths.remoteLogSegmentFile(
                        FlussPaths.remoteLogSegmentDir(remoteDir, segmentId), 0);
        Path path = java.nio.file.Paths.get(remoteFile.toUri());
        Files.createDirectories(path.getParent());
        try (RootAllocator allocator = new RootAllocator();
                ArrowWriterPool pool = new ArrowWriterPool(allocator);
                FileLogRecords file = FileLogRecords.open(path.toFile())) {
            int rowCount = 0;
            for (Map<String, ShreddingSchema> layout :
                    Arrays.asList(
                            layout(DataTypes.BIGINT()),
                            layout(DataTypes.STRING()),
                            Collections.<String, ShreddingSchema>emptyMap())) {
                file.append(writeBatch(pool, layout, rowCount));
                rowCount += VALUES.size();
            }
            file.flush();
            RemoteLogSegment segment =
                    RemoteLogSegment.Builder.builder()
                            .tableBucket(BUCKET)
                            .physicalTablePath(PhysicalTablePath.of(TABLE_PATH))
                            .remoteLogSegmentId(segmentId)
                            .remoteLogStartOffset(0)
                            .remoteLogEndOffset(rowCount)
                            .maxTimestamp(Long.MAX_VALUE)
                            .segmentSizeInBytes(file.sizeInBytes())
                            .build();
            RemoteLogFetchInfo remoteInfo =
                    new RemoteLogFetchInfo(
                            remoteDir.toString(), null, Collections.singletonList(segment), 0);
            List<InternalRow> expected = new ArrayList<>();
            for (int i = 0; i < ROW_COUNT; i++) {
                Variant parent = VALUES.get(i % VALUES.size());
                expected.add(
                        GenericRow.of(
                                123,
                                field(parent, "x"),
                                i,
                                field(parent, "residual"),
                                null,
                                i % VALUES.size() == 0 ? 7L : null,
                                field(parent, "x")));
            }
            int v1Bytes = 0;
            for (int route = 0; route < 3; route++) {
                short version = (short) (route == 1 ? 0 : 1);
                boolean remote = route == 2;
                ReturningGateway service = new ReturningGateway(version, remote, file, remoteInfo);
                MetricGroup metrics = NOPMetricsGroup.newInstance();
                try (NetUtils.Port port = NetUtils.getAvailablePort();
                        NettyServer server =
                                new NettyServer(
                                        conf,
                                        Collections.singletonList(
                                                new Endpoint(
                                                        "localhost", port.getPort(), "CLIENT")),
                                        service,
                                        metrics,
                                        RequestsMetrics.createCoordinatorServerRequestMetrics(
                                                metrics));
                        RpcClient rpc =
                                RpcClient.create(conf, TestingClientMetricGroup.newInstance());
                        RemoteFileDownloader downloader = new RemoteFileDownloader(1)) {
                    server.start();
                    ServerNode node =
                            new ServerNode(
                                    1, "localhost", port.getPort(), ServerType.TABLET_SERVER);
                    Cluster cluster =
                            new Cluster(
                                    Collections.singletonMap(1, node),
                                    null,
                                    Collections.singletonMap(
                                            PhysicalTablePath.of(TABLE_PATH),
                                            Collections.singletonList(
                                                    new BucketLocation(
                                                            PhysicalTablePath.of(TABLE_PATH),
                                                            1,
                                                            0,
                                                            1,
                                                            new int[] {1}))),
                                    Collections.singletonMap(TABLE_PATH, 1L),
                                    Collections.emptyMap(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap());
                    MetadataUpdater metadata = new MetadataUpdater(rpc, conf, cluster);
                    VariantFieldProjection projection =
                            VariantFieldProjection.parse(
                                    Arrays.asList(
                                            "tail",
                                            "v:x",
                                            "id",
                                            "v:residual",
                                            "v:missing",
                                            "v:x::BIGINT",
                                            "v:x"),
                                    TYPE);
                    List<ScanRecord> records = new ArrayList<>();
                    try (LogScannerImpl scanner =
                            new LogScannerImpl(
                                    conf,
                                    table,
                                    metadata,
                                    TestingClientMetricGroup.newInstance(),
                                    downloader,
                                    projection.getColumns(),
                                    SCHEMAS,
                                    null,
                                    projection,
                                    ReadMode.HIGH_WATERMARK,
                                    false)) {
                        scanner.subscribe(0, 0);
                        waitUntil(
                                () -> {
                                    ScanRecords polled = scanner.poll(Duration.ofMillis(100));
                                    polled.forEach(records::add);
                                    if (!polled.isEmpty()) {
                                        assertThat(polled.consumedUpToOffset(BUCKET))
                                                .isEqualTo((long) records.size());
                                    }
                                    return records.size() >= ROW_COUNT;
                                },
                                Duration.ofSeconds(30),
                                "Timed out reading projected fields");
                    }
                    // Check retained values after closing the scanner, against the same oracle
                    // for v1 pushdown, v0 fallback and remote-file decoding.
                    assertThat(records).hasSize(ROW_COUNT);
                    assertThat(
                                    records.stream()
                                            .map(ScanRecord::getRow)
                                            .collect(Collectors.toList()))
                            .containsExactlyElementsOf(expected);
                    for (int i = 0; i < records.size(); i++) {
                        assertThat(records.get(i).logOffset()).isEqualTo(i);
                        assertThat(records.get(i).getChangeType())
                                .isEqualTo(ChangeType.APPEND_ONLY);
                    }
                    if (route == 0) {
                        v1Bytes = service.responseBytes;
                    }
                    assertThat(service.sawHints).isEqualTo(version == 1);
                    if (version == 0) {
                        assertThat(service.responseBytes).isGreaterThan(v1Bytes);
                    }
                    assertThat(service.returnedRemote).isEqualTo(remote);
                }
            }
        }
    }

    private static Variant field(Variant parent, String name) {
        return parent == null ? null : parent.getFieldByName(name);
    }

    private static Map<String, ShreddingSchema> layout(DataType type) {
        return Collections.singletonMap(
                "v",
                new ShreddingSchema(
                        "v",
                        Arrays.asList(
                                new ShreddedField("x", type),
                                new ShreddedField("other", DataTypes.STRING()))));
    }

    private static MemoryLogRecords writeBatch(
            ArrowWriterPool pool, Map<String, ShreddingSchema> layout, int firstId)
            throws Exception {
        int size = 65536;
        ArrowWriter writer =
                pool.getOrCreateShreddedWriter(
                        1, 1, size, TYPE, ArrowCompressionInfo.NO_COMPRESSION, layout);
        PreAllocatedPagedOutputView output =
                new PreAllocatedPagedOutputView(
                        Collections.singletonList(MemorySegment.wrap(new byte[size])));
        try (MemoryLogRecordsArrowBuilder builder =
                MemoryLogRecordsArrowBuilder.builder(firstId, (byte) 2, 1, writer, output, true)) {
            for (int i = 0; i < VALUES.size(); i++) {
                builder.append(
                        ChangeType.APPEND_ONLY, GenericRow.of(firstId + i, VALUES.get(i), 123));
            }
            return MemoryLogRecords.pointToBytesView(builder.build());
        }
    }

    private static class ReturningGateway extends TestingTabletGatewayService {
        private final short version;
        private final boolean remote;
        private final FileLogRecords file;
        private final RemoteLogFetchInfo remoteInfo;
        private final FileLogProjection projection =
                new FileLogProjection(new ProjectionPushdownCache());
        private volatile boolean sawHints;
        private volatile boolean returnedRemote;
        private volatile int responseBytes;

        private ReturningGateway(
                short version, boolean remote, FileLogRecords file, RemoteLogFetchInfo remoteInfo) {
            this.version = version;
            this.remote = remote;
            this.file = file;
            this.remoteInfo = remoteInfo;
        }

        @Override
        public CompletableFuture<ApiVersionsResponse> apiVersions(ApiVersionsRequest request) {
            return super.apiVersions(request)
                    .thenApply(
                            response -> {
                                for (PbApiVersion api : response.getApiVersionsList()) {
                                    if (api.getApiKey() == ApiKeys.FETCH_LOG.id) {
                                        api.setMaxVersion(version);
                                    }
                                }
                                return response;
                            });
        }

        @Override
        public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
            try {
                FetchReqInfo fetch = getFetchLogData(request).get(BUCKET);
                if (!fetch.getVariantFields().isEmpty()) {
                    sawHints = true;
                }
                FetchLogResultForBucket result;
                if (fetch.getFetchOffset() >= ROW_COUNT) {
                    result =
                            FetchLogResultForBucket.records(
                                    BUCKET, MemoryLogRecords.EMPTY, ROW_COUNT, -1, -1);
                } else if (remote) {
                    returnedRemote = true;
                    result = FetchLogResultForBucket.remote(BUCKET, remoteInfo, ROW_COUNT);
                } else {
                    projection.setCurrentProjection(
                            1,
                            SCHEMAS,
                            ArrowCompressionInfo.NO_COMPRESSION,
                            fetch.getProjectFields(),
                            fetch.getVariantFields());
                    LogRecords records =
                            projection.project(
                                    file.channel(), 0, file.sizeInBytes(), Integer.MAX_VALUE);
                    responseBytes = records.sizeInBytes();
                    result = FetchLogResultForBucket.records(BUCKET, records, ROW_COUNT, -1, -1);
                }
                return CompletableFuture.completedFuture(
                        makeFetchLogResponse(Collections.singletonMap(BUCKET, result)));
            } catch (Exception e) {
                return FutureUtils.completedExceptionally(e);
            }
        }
    }
}
