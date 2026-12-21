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

import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.Meter;
import org.apache.fluss.metrics.Metric;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordBatchFactory;
import org.apache.fluss.record.KvRecordTestUtils.KvRecordFactory;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.GetTableInfoResponse;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.rpc.util.CommonRpcMessageUtils;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.metrics.group.IndexReplicationMetricGroup;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.testutils.RpcMessageTestUtils;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.assertPlainProgress;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.assertTaggedWindow;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexBatch;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexKey;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newAlterTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newGetTableInfoRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Checks automatic background maintenance, replay and leader promotion. */
class IndexReplicationITCase {
    private final TestTableNames names = new TestTableNames();
    private final Map<String, IndexTableInfo> indexes = new HashMap<>();
    private final Configuration config = new Configuration();
    private IndexVisibility otherVisibility = IndexVisibility.ASYNC;
    private FlussClusterExtension cluster;
    private TableInfo main;
    private TableBucket bucket;
    private Replica source;
    @Nullable private Long partition;

    @AfterEach
    void close() throws Exception {
        if (cluster != null) {
            cluster.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAutomaticReplication(boolean partitioned) throws Exception {
        start(partitioned, 1, IndexVisibility.SYNC);
        int first = valueFor(0);
        int second = valueFor(1);
        put(1, first, first, false);
        verify("by_v", 1, first, true);
        verify("by_w", 1, first, true);
        put(1, second, first, false);
        verify("by_v", 1, first, false);
        verify("by_v", 1, second, true);
        verify("by_w", 1, first, true);
        put(1, null, second, false);
        verify("by_v", 1, second, false);
        verify("by_w", 1, first, false);
        verify("by_w", 1, second, true);
        long start = source.getAllIndexAckedOffset();
        put(1, first, first, false);
        assertReplayIdempotent(start, source.getAllIndexAckedOffset());
        verify("by_v", 1, first, true);
        verify("by_w", 1, first, true);
        // Supply the full primary key and v. Both FULL changelog images must retain w.
        int[] targetColumns = partitioned ? new int[] {0, 1, 3} : new int[] {0, 1};
        awaitReplication(append(source, 1, second, null, false, targetColumns));
        verify("by_v", 1, first, false);
        verify("by_v", 1, second, true);
        verify("by_w", 1, first, true);
        verify("by_w", 1, second, false);
        put(1, second, first, true);
        verify("by_v", 1, second, false);
        verify("by_v", 1, first, false);
        verify("by_w", 1, first, false);
        if (!partitioned) {
            CoordinatorGateway admin = cluster.newCoordinatorClient();
            PbAddColumn extra =
                    new PbAddColumn()
                            .setColumnName("extra")
                            .setDataTypeJson(
                                    JsonSerdeUtils.writeValueAsBytes(
                                            DataTypes.STRING(), DataTypeJsonSerde.INSTANCE))
                            .setColumnPositionType(0);
            admin.alterTable(
                            newAlterTableRequest(
                                    main.getTablePath(),
                                    Collections.emptyMap(),
                                    Collections.emptyList(),
                                    Collections.singletonList(extra),
                                    false))
                    .get(30, TimeUnit.SECONDS);
            GetTableInfoResponse info =
                    admin.getTableInfo(newGetTableInfoRequest(main.getTablePath())).get();
            assertThat(info.getSchemaId()).isEqualTo(2);
            Schema evolved = TableDescriptor.fromJsonBytes(info.getTableJson()).getSchema();
            assertThat(evolved.getColumnNames()).containsExactly("id", "v", "w", "extra");
            waitUntil(
                    () -> source.getSchemaGetter().getLatestSchemaInfo().getSchemaId() >= 2,
                    Duration.ofMinutes(1),
                    "schema 2 reaches the source");
            put(2, first, first, false);
            verify("by_v", 2, first, true);
            Object[] fields = {2, second, first, "extra-value"};
            byte[] key = primaryKey(main, GenericRow.of(fields));
            source.putRecordsToLeader(
                    KvRecordBatchFactory.of((short) 2)
                            .ofRecords(
                                    KvRecordFactory.of(evolved.getRowType()).ofRecord(key, fields)),
                    null,
                    MergeMode.DEFAULT,
                    -1);
            awaitReplication(source.getLocalLogEndOffset());
            verify("by_v", 2, first, false);
            verify("by_v", 2, second, true);
        }
        assertMetrics();
    }

    private void assertReplayIdempotent(long start, long end) throws Exception {
        IndexSendBuffer buffer = new IndexSendBuffer(65536);
        Map<Replica, Long> ends = new HashMap<>();
        for (IndexTableInfo index : indexes.values()) {
            for (int number = 0; number < index.getNumBuckets(); number++) {
                Replica target =
                        cluster.waitAndGetLeaderReplica(
                                new TableBucket(index.getTableId(), number));
                ends.put(target, target.getLocalLogEndOffset());
            }
        }
        try (IndexSourceReader reader =
                        new IndexSourceReader(
                                source.getLogTablet(),
                                null,
                                Runnable::run,
                                new IndexSourceReader.RemoteSessions(1));
                LogRecordReadContext context =
                        LogRecordReadContext.createReadContext(
                                main,
                                false,
                                LogRecordReadContext.SchemaResolution.DYNAMIC,
                                null,
                                source.getSchemaGetter(),
                                null);
                IndexSender sender =
                        new IndexSender(
                                buffer,
                                IndexSender.leaderResolver(
                                        cluster.getTabletServerById(0).getMetadataCache()),
                                cluster::newTabletServerClientForNode,
                                ignored -> {},
                                cluster.getTabletServerById(0),
                                1,
                                65536,
                                65536,
                                10000)) {
            sender.start();
            IndexSourceReader.ReadResult input = reader.read(start, end, 65536).get();
            assertThat(input.nextOffset()).isEqualTo(end);
            for (IndexReplicationEncoder encoder :
                    IndexReplicationEncoder.createAll(main, bucket, indexes)) {
                CompletableFuture<Long> ack = new CompletableFuture<>();
                IndexReplicationWindow window =
                        createWindow(bucket, end, (owner, bytes) -> ack.complete(bytes));
                try (IndexWindowBuilder result =
                        new IndexWindowBuilder(
                                encoder,
                                window,
                                buffer.budget(),
                                IndexBufferBudget.PAGE_SIZE,
                                65536)) {
                    IndexWindowBuilder.build(
                            bucket, context, input, Collections.singletonList(result), 10000);
                    assertThat(result.failure).isNull();
                    assertThat(result.batches).hasSize(encoder.isSync() ? 1 : 2);
                    buffer.publishWindow(result.batches, result.reservation);
                    assertThat(ack.get(30, TimeUnit.SECONDS)).isPositive();
                }
            }
        }
        ends.forEach(
                (target, before) -> assertThat(target.getLocalLogEndOffset()).isEqualTo(before));
    }

    @Test
    void testSyncTargetRecoveryUnderSharedBudget() throws Exception {
        config.set(
                ConfigOptions.INDEX_REPLICATION_BUFFER_MAX_BYTES,
                new MemorySize(IndexBufferBudget.PAGE_SIZE));
        start(false, 1, IndexVisibility.SYNC);
        long healthyId =
                createTable(names.tablePath("test_db", "healthy"), main.toTableDescriptor());
        Replica other = cluster.waitAndGetLeaderReplica(new TableBucket(healthyId, 0));
        int v = valueFor(1);
        int w = valueFor(0);
        TabletServerMetricGroup node = source.tableMetrics().getServerMetricGroup();
        long end;
        Gauge<?> lag =
                (Gauge<?>)
                        node.getMetrics().get(MetricNames.INDEX_REPLICATION_MAX_SYNC_LAG_OFFSETS);
        Gauge<?> usage =
                (Gauge<?>) node.getMetrics().get(MetricNames.INDEX_REPLICATION_BUFFER_USAGE_RATIO);
        cluster.stopTabletServer(1);
        try {
            end = append(source, 1, v, w, false, null);
            waitUntil(
                    () -> node.indexReplicationRetries().getCount() > 0,
                    Duration.ofSeconds(30),
                    "retry unavailable SYNC target");
            assertThat(source.getLogHighWatermark()).isEqualTo(end);
            assertThat(source.getSyncIndexAckedOffset()).isZero();
            assertThat(lag.getValue()).isEqualTo(end);

            // The failed SYNC window owns the only page. Both healthy indexes must progress
            // before the unavailable target returns.
            assertThat(usage.getValue()).isEqualTo(1.0);
            long healthyEnd = append(other, 1, w, w, false, null);
            waitUntil(
                    () -> other.getAllIndexAckedOffset() == healthyEnd,
                    Duration.ofSeconds(30),
                    "healthy table catches up while the failed target is offline");
            assertThat(source.getSyncIndexAckedOffset()).isZero();

        } finally {
            cluster.startTabletServer(1);
        }
        awaitReplication(end);
        assertThat(usage.getValue()).isEqualTo(0.0);
        verify("by_v", 1, v, true);
        verify("by_w", 1, w, true);
        assertThat(lag.getValue()).isEqualTo(0L);
    }

    @Test
    void testSyncTargetLeaderFailoverRetries() throws Exception {
        start(false, 2, IndexVisibility.SYNC);
        TableBucket targetBucket = new TableBucket(indexes.get("by_v").getTableId(), 1);
        int stoppedTargetLeader = cluster.waitAndGetLeader(targetBucket);
        assertThat(stoppedTargetLeader).isNotIn(0, 1);
        cluster.stopCoordinatorServer();
        try {
            CompletableFuture<Errors> sourceWrite;
            try {
                cluster.stopTabletServer(stoppedTargetLeader);
                sourceWrite = putKv(1, -1, 60000);
                waitUntil(
                        () ->
                                source.tableMetrics()
                                                .getServerMetricGroup()
                                                .indexReplicationRetries()
                                                .getCount()
                                        > 0,
                        Duration.ofSeconds(30),
                        "retry while target election is suspended");
                assertThat(sourceWrite).isNotDone();
                assertThat(source.getSyncIndexAckedOffset()).isZero();
                assertThat(source.getAllIndexAckedOffset()).isZero();
            } finally {
                cluster.startCoordinatorServer();
            }
            waitUntil(
                    () -> cluster.waitAndGetLeader(targetBucket) != stoppedTargetLeader,
                    Duration.ofMinutes(1),
                    "promote surviving target follower");
            assertThat(sourceWrite.get(60, TimeUnit.SECONDS)).isEqualTo(Errors.NONE);
            assertThat(source.getSyncIndexAckedOffset()).isEqualTo(1L);
            awaitReplication(1L);
            verify("by_v", 1, valueFor(1), true);
        } finally {
            cluster.startTabletServer(stoppedTargetLeader);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPromotionResumesFromFollowerProgress(boolean remote) throws Exception {
        start(false, 2, remote ? IndexVisibility.ASYNC : IndexVisibility.SYNC);
        cluster.waitUntilAllReplicaReady(bucket);
        if (remote) {
            cluster.stopTabletServer(1);
            cluster.waitUntilReplicaShrinkFromIsr(bucket, 1);
        }
        // Source replicas are on 0/1. Only target bucket 1 is on 2/3.
        int v = valueFor(0);
        int w = valueFor(1);
        put(1, v, w, false);
        long recovered = source.getAllIndexAckedOffset();
        if (remote) {
            cluster.triggerAndWaitSnapshot(bucket);
            source.getLogTablet().roll(Optional.empty());
        }
        cluster.stopTabletServer(2);
        cluster.stopTabletServer(3);
        long end = append(source, 2, v, w, false, null);
        waitUntil(
                () -> source.getLogHighWatermark() == end, Duration.ofSeconds(30), "committed gap");
        if (remote) {
            source.getLogTablet().roll(Optional.empty());
            waitUntil(
                    () ->
                            source.getLogTablet().localLogStartOffset() == recovered
                                    && source.getLogTablet().canFetchFromRemoteLog(end - 1),
                    Duration.ofMinutes(1),
                    "remote replay range");
            cluster.startTabletServer(1);
            cluster.waitUntilReplicaExpandToIsr(bucket, 1);
        } else {
            waitUntil(
                    () -> source.getSyncIndexAckedOffset() == end,
                    Duration.ofSeconds(30),
                    "healthy SYNC target caught up");
        }
        assertThat(source.getAllIndexAckedOffset()).isEqualTo(recovered);
        Replica follower = cluster.waitAndGetFollowerReplica(bucket, 1);
        waitUntil(
                () ->
                        follower.getAllIndexAckedOffset() == recovered
                                && follower.getLogHighWatermark() == end,
                Duration.ofSeconds(30),
                "replicated replay floor below HW");
        IndexReplicationMetricGroup previous =
                source.tableMetrics().getIndexReplicationMetricGroup("by_v");
        cluster.stopTabletServer(0);
        waitUntil(() -> cluster.waitAndGetLeader(bucket) == 1, Duration.ofMinutes(1), "promotion");
        assertThat(previous.isClosed()).isTrue();
        source = cluster.waitAndGetLeaderReplica(bucket);
        assertThat(source.getAllIndexAckedOffset()).isEqualTo(recovered);
        if (remote) {
            assertThat(source.getLogTablet().localLogStartOffset()).isGreaterThan(recovered);
        }
        cluster.startTabletServer(2);
        cluster.startTabletServer(3);
        awaitReplication(end);
        verify("by_v", 2, v, true);
        verify("by_w", 2, w, true);
        put(3, v, w, false);
        verify("by_v", 3, v, true);
        verify("by_w", 3, w, true);
        assertMetrics();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSyncWriteAcknowledgement(boolean remove) throws Exception {
        otherVisibility = IndexVisibility.SYNC;
        start(false, 2, IndexVisibility.SYNC);
        Replica follower = cluster.waitAndGetFollowerReplica(bucket, 1);
        cluster.stopTabletServer(2);
        cluster.stopTabletServer(3);
        CompletableFuture<Errors> all = putKv(1, -1, 60000);
        CompletableFuture<Errors> leader = putKv(2, 1, 60000);
        assertThat(putKv(3, 0, 250).get(10, TimeUnit.SECONDS)).isEqualTo(Errors.REQUEST_TIME_OUT);
        Gauge<?> lag =
                (Gauge<?>)
                        source.tableMetrics()
                                .getIndexReplicationMetricGroup("by_w")
                                .getMetrics()
                                .get(MetricNames.INDEX_REPLICATION_MAX_LAG_OFFSETS);
        waitUntil(
                () ->
                        source.getLogHighWatermark() == 3
                                && follower.getLogHighWatermark() == 3
                                && ((Long) lag.getValue()) < 3L,
                Duration.ofSeconds(20),
                "healthy index made progress and follower caught up");
        byte[] key = primaryKey(main, GenericRow.of(3));
        assertThat(source.lookups(Collections.singletonList(key)).get(0)).isNotNull();
        assertThat(source.getSyncIndexAckedOffset()).isZero();
        assertThat(all).isNotDone();
        assertThat(leader).isNotDone();
        if (remove) {
            Schema.Builder schema =
                    Schema.newBuilder().fromColumns(main.getSchema().getColumns()).primaryKey("id");
            TableDescriptor descriptor =
                    TableDescriptor.builder(main.toTableDescriptor())
                            .schema(withOtherIndex(schema))
                            .build();
            source.updateTableInfo(
                    TableInfo.of(
                            main.getTablePath(),
                            main.getTableId(),
                            main.getSchemaId() + 1,
                            descriptor,
                            main.getRemoteDataDir(),
                            0,
                            0));
        } else {
            cluster.startTabletServer(2);
            cluster.startTabletServer(3);
        }
        assertThat(all.get(45, TimeUnit.SECONDS)).isEqualTo(Errors.NONE);
        assertThat(leader.get(5, TimeUnit.SECONDS)).isEqualTo(Errors.NONE);
        assertThat(source.getSyncIndexAckedOffset()).isGreaterThanOrEqualTo(2);
        waitUntil(
                () -> source.getSyncIndexAckedOffset() == 3,
                Duration.ofSeconds(20),
                "sync index caught up");
        verify("by_w", 3, valueFor(0), true);
    }

    @Test
    void testDropUnavailableSyncIndex() throws Exception {
        start(false, 1, IndexVisibility.SYNC);
        cluster.stopTabletServer(1);
        CompletableFuture<Errors> writer = putKv(1, -1, 60000);
        TabletServerMetricGroup node = source.tableMetrics().getServerMetricGroup();
        Gauge<?> writes = (Gauge<?>) node.getMetrics().get(MetricNames.DELAYED_WRITE_COUNT);
        Gauge<?> reads = (Gauge<?>) node.getMetrics().get(MetricNames.DELAYED_FETCH_COUNT);
        FetchLogRequest fetch =
                new FetchLogRequest()
                        .setFollowerServerId(-1)
                        .setMaxBytes(4096)
                        .setMaxWaitMs(60000)
                        .setMinBytes(1)
                        .setReadMode(ReadMode.SYNC_INDEX_WATERMARK.value());
        fetch.addTablesReq()
                .setTableId(main.getTableId())
                .setProjectionPushdownEnabled(false)
                .addBucketsReq()
                .setBucketId(0)
                .setFetchOffset(0)
                .setMaxFetchBytes(4096);
        CompletableFuture<FetchLogResultForBucket> reader =
                cluster.newTabletServerClientForNode(0)
                        .fetchLog(fetch)
                        .thenApply(
                                response ->
                                        CommonRpcMessageUtils.getFetchLogResultForBucket(
                                                bucket,
                                                main.getTablePath(),
                                                response.getTablesRespAt(0).getBucketsRespAt(0)));
        waitUntil(
                () ->
                        source.getLogHighWatermark() == 1
                                && writes.getValue().equals(1)
                                && reads.getValue().equals(1)
                                && node.indexReplicationRetries().getCount() > 0,
                Duration.ofSeconds(20),
                "SYNC writer and reader waiting for unavailable index");
        assertThat(source.getSyncIndexAckedOffset()).isZero();
        assertThat(writer).isNotDone();
        assertThat(reader).isNotDone();

        AlterTableRequest request = new AlterTableRequest().setIgnoreIfNotExists(false);
        request.setTablePath()
                .setDatabaseName(main.getTablePath().getDatabaseName())
                .setTableName(main.getTablePath().getTableName());
        request.addDropIndexe().setIndexName("by_v");
        cluster.newCoordinatorClient().alterTable(request).get();
        assertThat(writer.get(10, TimeUnit.SECONDS)).isEqualTo(Errors.NONE);
        assertThat(reader.get(10, TimeUnit.SECONDS).recordsOrEmpty().sizeInBytes()).isPositive();
        main = cluster.getMetadataManager().getTable(main.getTablePath());
        awaitReplication(1);
        verify("by_w", 1, valueFor(0), true);
    }

    @Test
    void testAsyncTargetOffline() throws Exception {
        start(false, 1, IndexVisibility.ASYNC);
        cluster.stopTabletServer(1);
        assertThat(putKv(1, -1, 10000).get(5, TimeUnit.SECONDS)).isEqualTo(Errors.NONE);
        assertThat(source.getAllIndexAckedOffset()).isZero();
    }

    private CompletableFuture<Errors> putKv(int id, int acks, int timeout) throws Exception {
        DefaultKvRecordBatch records = batch(main, id, valueFor(1), valueFor(0), false);
        PutKvRequest request = newPutKvRequest(main.getTableId(), 0, acks, records);
        return cluster.newTabletServerClientForNode(0)
                .putKv(request.setTimeoutMs(timeout))
                .thenApply(response -> response.getBucketsRespsList().get(0))
                .thenApply(
                        result ->
                                result.hasErrorCode()
                                        ? Errors.forCode(result.getErrorCode())
                                        : Errors.NONE);
    }

    private Schema withOtherIndex(Schema.Builder schema) {
        return schema.index(
                        "by_w",
                        IndexType.SECONDARY,
                        Collections.singletonList("w"),
                        otherVisibility,
                        2)
                .build();
    }

    private void start(boolean partitioned, int replication, IndexVisibility visibility)
            throws Exception {
        cluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(2 * replication)
                        .setClusterConf(
                                config.set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, replication)
                                        .set(
                                                ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION,
                                                Duration.ofSeconds(1))
                                        .set(ConfigOptions.TABLE_TIERED_LOG_LOCAL_SEGMENTS, 1))
                        .build();
        cluster.start();
        TablePath path = names.tablePath("test_db", "background_index");
        MetadataManager manager = cluster.getMetadataManager();
        manager.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("w", DataTypes.INT());
        TableDescriptor.Builder descriptor = TableDescriptor.builder().distributedBy(1);
        if (partitioned) {
            schema.column("pt", DataTypes.STRING()).primaryKey("id", "pt");
            descriptor.partitionedBy("pt");
        } else {
            schema.primaryKey("id");
        }
        schema.index("by_v", IndexType.SECONDARY, Collections.singletonList("v"), visibility, 2);
        createTable(
                path,
                descriptor
                        .schema(withOtherIndex(schema))
                        .build()
                        .withReplicationFactor(replication));
        main = manager.getTable(path);
        Map<String, IndexRegistration> registrations =
                cluster.getZooKeeperClient().getIndexRegistrations(path, main.getSchema());
        for (String name : registrations.keySet()) {
            IndexTableInfo index = registrations.get(name).toIndexTableInfo(main, name).get();
            indexes.put(name, index);
            for (int target = 0; target < 2; target++) {
                cluster.waitUntilAllReplicaReady(new TableBucket(index.getTableId(), target));
            }
        }
        if (partitioned) {
            partition =
                    RpcMessageTestUtils.createPartition(
                            cluster,
                            path,
                            new PartitionSpec(Collections.singletonMap("pt", "p")),
                            false);
        }
        bucket = new TableBucket(main.getTableId(), partition, 0);
        source = cluster.waitAndGetLeaderReplica(bucket);
    }

    private long createTable(TablePath path, TableDescriptor descriptor) throws Exception {
        int replication = descriptor.getReplicationFactor();
        BucketAssignment first =
                replication == 1 ? BucketAssignment.of(0) : BucketAssignment.of(0, 1);
        BucketAssignment second =
                replication == 1 ? BucketAssignment.of(1) : BucketAssignment.of(2, 3);
        TableAssignment targets = TableAssignment.builder().add(0, first).add(1, second).build();
        Map<String, TableAssignment> assignments = new HashMap<>();
        assignments.put("by_v", targets);
        assignments.put("by_w", targets);
        return cluster.getMetadataManager()
                .createTableWithIndexes(
                        path,
                        cluster.getRemoteDataDir(),
                        descriptor,
                        descriptor.isPartitioned()
                                ? null
                                : TableAssignment.builder().add(0, first).build(),
                        assignments,
                        ZkVersion.MATCH_ANY_VERSION.getVersion(),
                        false);
    }

    private void put(int id, @Nullable Integer value, int other, boolean delete) throws Exception {
        awaitReplication(append(source, id, value, other, delete, null));
    }

    private void awaitReplication(long end) throws Exception {
        long sync =
                main.getSchema().getIndexes().get(0).getVisibility() == IndexVisibility.SYNC
                        ? end
                        : -1L;
        waitUntil(
                () ->
                        source.getLogHighWatermark() == end
                                && source.getSyncIndexAckedOffset() == sync
                                && source.getAllIndexAckedOffset() == end,
                Duration.ofSeconds(30),
                "background replication reaches the new WAL end");
    }

    private long append(
            Replica leader,
            int id,
            @Nullable Integer value,
            @Nullable Integer other,
            boolean delete,
            @Nullable int[] targetColumns)
            throws Exception {
        long before = leader.getLogHighWatermark();
        leader.putRecordsToLeader(
                batch(main, id, value, other, delete), targetColumns, MergeMode.DEFAULT, -1);
        long end = leader.getLocalLogEndOffset();
        assertThat(end).isGreaterThan(before);
        return end;
    }

    private DefaultKvRecordBatch batch(
            TableInfo table,
            int id,
            @Nullable Integer value,
            @Nullable Integer other,
            boolean delete)
            throws Exception {
        BinaryRow row =
                compactedRow(
                        table.getRowType(),
                        partition == null
                                ? new Object[] {id, value, other}
                                : new Object[] {id, value, other, "p"});
        return DefaultKvRecordBatch.pointToBytes(
                indexBatch(primaryKey(table, row), delete ? null : row));
    }

    private static byte[] primaryKey(TableInfo table, InternalRow row) {
        return KeyEncoder.ofPrimaryKeyEncoder(
                        table.getRowType(),
                        table.getPhysicalPrimaryKeys(),
                        table.getTableConfig(),
                        table.isDefaultBucketKey())
                .encodeKey(row);
    }

    private int valueFor(int target) {
        int value = 1;
        while (target(indexes.get("by_v"), value) != target) {
            value++;
        }
        return value;
    }

    private static int target(IndexTableInfo index, int value) {
        return FlussBucketingFunction.bucketForRowKey(
                KeyEncoder.ofIndexKeyEncoder(index.getRowType(), index.getBucketKeys())
                        .encodeKey(GenericRow.of(value)),
                index.getNumBuckets());
    }

    private void verify(String name, int id, int value, boolean present) throws Exception {
        IndexTableInfo index = indexes.get(name);
        KvTablet tablet =
                cluster.waitAndGetLeaderReplica(
                                new TableBucket(index.getTableId(), target(index, value)))
                        .getKvTablet();
        byte[] key = assertData(tablet, index, partition, id, value, present);
        if (present && (id == 2 || (id == 1 && source.getLogHighWatermark() == 1))) {
            if (partition == null) {
                assertPlainProgress(tablet, source.getAllIndexAckedOffset());
            } else {
                assertTaggedWindow(tablet, key, partition, source.getAllIndexAckedOffset());
            }
        }
    }

    private static byte[] assertData(
            KvTablet tablet,
            IndexTableInfo index,
            @Nullable Long partition,
            int id,
            int value,
            boolean present)
            throws Exception {
        BinaryRow row =
                compactedRow(
                        index.getRowType(),
                        partition == null
                                ? new Object[] {value, id}
                                : new Object[] {value, partition, id, "p"});
        byte[] key = indexKey(index, row);
        byte[] stored =
                tablet.getRocksDBKv().get(KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key));
        assertThat(stored != null).as("DATA for id=%s, value=%s", id, value).isEqualTo(present);
        return key;
    }

    private void assertMetrics() {
        for (Schema.Index index : main.getSchema().getIndexes()) {
            IndexReplicationMetricGroup group =
                    source.tableMetrics().getIndexReplicationMetricGroup(index.getIndexName());
            assertThat(group.getAllVariables())
                    .containsEntry("index", index.getIndexName())
                    .containsEntry("index_visibility", index.getVisibility().name());
            Map<String, Metric> metrics = group.getMetrics();
            Meter completed =
                    (Meter) metrics.get(MetricNames.INDEX_REPLICATION_COMPLETED_BYTES_RATE);
            Histogram latency =
                    (Histogram) metrics.get(MetricNames.INDEX_REPLICATION_REQUEST_LATENCY_MS);
            Gauge<?> lag = (Gauge<?>) metrics.get(MetricNames.INDEX_REPLICATION_MAX_LAG_OFFSETS);
            Gauge<?> stalled =
                    (Gauge<?>) metrics.get(MetricNames.INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS);
            assertThat(completed.getCount()).isPositive();
            assertThat(latency.getCount()).isPositive();
            assertThat(lag.getValue()).isEqualTo(0L);
            assertThat(stalled.getValue()).isEqualTo(0L);
        }
        Map<String, Metric> node = source.tableMetrics().getServerMetricGroup().getMetrics();
        assertThat(node.get(MetricNames.INDEX_REPLICATION_RETRIES_TOTAL))
                .isSameAs(source.tableMetrics().getServerMetricGroup().indexReplicationRetries());
        assertThat(
                        ((Gauge<?>) node.get(MetricNames.INDEX_REPLICATION_BUFFER_USAGE_RATIO))
                                .getValue())
                .isEqualTo(0.0);
        assertThat(
                        ((Gauge<?>) node.get(MetricNames.INDEX_REPLICATION_MAX_SYNC_LAG_OFFSETS))
                                .getValue())
                .isEqualTo(0L);
    }
}
