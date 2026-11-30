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
import org.apache.fluss.exception.LookupLimitExceededException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.GetTableInfoResponse;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.KvTabletTestUtils;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IndexTableUtils;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.fluss.row.BinaryString.fromString;
import static org.apache.fluss.server.index.TestingIndexTable.INDEX_NAME;
import static org.apache.fluss.server.index.TestingIndexTable.deleteRequest;
import static org.apache.fluss.server.index.TestingIndexTable.upsertRequest;
import static org.apache.fluss.server.index.TestingIndexTable.writeSource;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.createPartition;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newAlterTableRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newDropPartitionRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newFetchLogRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newGetTableInfoRequest;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.IndexTableUtils.DATA_RECORD_KIND;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests physical index mutations, SYNC progress, partition cleanup, and schema evolution. */
class IndexPushReplicationITCase {

    private static final String DB = "test_db";
    private static final String PARTITION_NAME = "p1";
    private static final int PRIMARY_KEY = 7;
    private static final String INDEXED_VALUE = "collision";

    /**
     * Single tablet server keeps replication trivial — both the main table's data leader and the
     * index table's leader are this one process so the index push is effectively a self-RPC. The
     * test still exercises the full {@code TabletServerGateway} → {@code KvManager.putAsLeader}
     * round-trip; we just don't need to coordinate ISR shrink/grow.
     */
    @RegisterExtension
    public static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(1)
                    .setClusterConf(initConfig())
                    .build();

    private static Configuration initConfig() {
        Configuration conf = new Configuration();
        conf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 1);
        return conf;
    }

    private static final RowType PARTITIONED_MAIN_ROW_TYPE =
            DataTypes.ROW(
                    new DataField("a", DataTypes.INT()),
                    new DataField("b", DataTypes.STRING()),
                    new DataField("p", DataTypes.STRING()));
    private static final RowType MAIN_BUCKET_KEY_TYPE =
            DataTypes.ROW(new DataField("a", DataTypes.INT().copy(false)));

    /** Bounded poll deadline for asynchronous index visibility checks. */
    private static final Duration INDEX_VISIBILITY_TIMEOUT = Duration.ofSeconds(30);

    /** SYNC acknowledgement covers physical index mutations, including empty WAL batches. */
    @Test
    void testIndexMutationLifecycle() throws Exception {
        String mainName = "main_t_mutations";
        TestingIndexTable f = setupTables(mainName);
        TableBucket source = new TableBucket(f.mainTableId, 0);
        Replica mainLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(source);
        TabletServerGateway mainGateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source));
        IndexReplicationEncoder indexEncoder = f.indexEncoder(source);

        // (1) Insert (a=1, b="hello"); wait for the index entry to land.
        writeSource(mainGateway, upsertRequest(source, 1, "hello"));
        IndexReplicationEncoder.IndexEntry oldEntry =
                indexEncoder.encodeDataEntry(GenericRow.of(1, fromString("hello")));
        assertIndexEntry(f.indexTableId, oldEntry, true);
        assertThat(mainLeader.getSyncIndexPushedOffset()).isEqualTo(1L);

        // (2) Update the same PK row with a different idx column value.
        writeSource(mainGateway, upsertRequest(source, 1, "world"));

        // (3) The old composite key disappears, the new one appears.
        IndexReplicationEncoder.IndexEntry newEntry =
                indexEncoder.encodeDataEntry(GenericRow.of(1, fromString("world")));
        assertIndexEntry(f.indexTableId, newEntry, true);
        assertIndexEntry(f.indexTableId, oldEntry, false);

        writeSource(mainGateway, upsertRequest(source, 1, null));
        assertIndexEntry(f.indexTableId, newEntry, false);

        writeSource(mainGateway, upsertRequest(source, 1, "hello"));
        assertIndexEntry(f.indexTableId, oldEntry, true);
        writeSource(mainGateway, deleteRequest(source, 1));
        assertIndexEntry(f.indexTableId, oldEntry, false);

        long beforeEmptyBatch = mainLeader.getLocalLogEndOffset();
        writeSource(mainGateway, deleteRequest(source, 404));
        assertThat(mainLeader.getSyncIndexPushedOffset())
                .as("empty WAL batches must advance index progress")
                .isEqualTo(beforeEmptyBatch + 1);
    }

    @Test
    void testDropIndexUnblocksWritesAndKeepsRemainingIndexReplayFloor() throws Exception {
        TablePath path = TablePath.of(DB, "main_t_drop_indexes");
        String sync = "kept_sync";
        String blockedSync = "blocked_sync";
        String async = "kept_async";
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("c", DataTypes.STRING())
                        .column("d", DataTypes.STRING())
                        .primaryKey("a");
        schema.index(
                        sync,
                        IndexType.SECONDARY,
                        Collections.singletonList("b"),
                        IndexVisibility.SYNC,
                        1)
                .index(
                        blockedSync,
                        IndexType.SECONDARY,
                        Collections.singletonList("c"),
                        IndexVisibility.SYNC,
                        1)
                .index(
                        async,
                        IndexType.SECONDARY,
                        Collections.singletonList("d"),
                        IndexVisibility.ASYNC,
                        1);
        TestingIndexTable table =
                new TestingIndexTable(
                        FLUSS_CLUSTER_EXTENSION,
                        path,
                        TableDescriptor.builder()
                                .schema(schema.build())
                                .distributedBy(1, "a")
                                .build(),
                        sync);
        TableBucket source = new TableBucket(table.mainTableId, 0);
        Replica sourceLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(source);
        int sourceServer = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source);
        TabletServerGateway gateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(sourceServer);
        IndexReplicationEncoder healthyEncoder = table.indexEncoder(source);
        RowType sourceType = sourceLeader.getTableInfo().getRowType();
        writeSource(gateway, dropIndexTestWrite(source, sourceType, 1));
        waitUntil(
                () -> sourceLeader.getAllIndexPushedOffset() == 1L,
                INDEX_VISIBILITY_TIMEOUT,
                "initial row must reach every index");

        TableBucket unavailable = demoteIndexBucket(path, blockedSync);
        demoteIndexBucket(path, async);
        CompletableFuture<PutKvResponse> pending =
                writeBlockedByIndex(
                        sourceServer, dropIndexTestWrite(source, sourceType, 2), unavailable);
        assertThat(sourceLeader.getLogHighWatermark()).isEqualTo(2L);
        dropIndex(path, blockedSync);
        assertSuccess(pending.get(15, TimeUnit.SECONDS));
        assertIndexEntry(
                table.indexTableId,
                healthyEncoder.encodeDataEntry(
                        GenericRow.of(2, fromString("b"), fromString("c"), fromString("d"))),
                true);

        CompletedSnapshot firstSnapshot = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(source);
        assertThat(firstSnapshot.getLogOffset()).isEqualTo(2L);
        assertThat(firstSnapshot.getAllIndexPushedOffset()).isEqualTo(1L);
        FLUSS_CLUSTER_EXTENSION.restartTabletServer(sourceServer, new Configuration());
        Replica retainedSyncLeader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(source);
        assertThat(retainedSyncLeader.hasSyncIndexes()).isTrue();
        assertThat(retainedSyncLeader.getTableInfo().getSchema().getIndexes())
                .extracting(Schema.Index::getIndexName)
                .containsExactly(sync, async);
        waitUntil(
                () -> retainedSyncLeader.getAllIndexPushedOffset() == 2L,
                INDEX_VISIBILITY_TIMEOUT,
                "wait for the remaining ASYNC index to catch up after recovery");

        TableBucket lastSync = demoteIndexBucket(path, sync);
        demoteIndexBucket(path, async);
        int recoveredServer = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source);
        TabletServerGateway recoveredGateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(recoveredServer);
        CompletableFuture<PutKvResponse> lastSyncWrite =
                writeBlockedByIndex(
                        recoveredServer, dropIndexTestWrite(source, sourceType, 3), lastSync);
        CompletableFuture<FetchLogResponse> pendingFetch =
                recoveredGateway.fetchLog(
                        newFetchLogRequest(
                                        -1,
                                        table.mainTableId,
                                        0,
                                        2L,
                                        null,
                                        1,
                                        Integer.MAX_VALUE,
                                        60_000)
                                .setReadMode(ReadMode.SYNC_INDEX.value()));
        waitUntil(
                () ->
                        FLUSS_CLUSTER_EXTENSION
                                        .getTabletServerById(recoveredServer)
                                        .getReplicaManager()
                                        .getDelayedFetchLogManager()
                                        .numDelayed()
                                > 0,
                INDEX_VISIBILITY_TIMEOUT,
                "wait for the SYNC index to block the client fetch");
        assertThat(pendingFetch).isNotDone();
        dropIndex(path, sync);
        assertSuccess(lastSyncWrite.get(15, TimeUnit.SECONDS));
        assertThat(pendingFetch.get(15, TimeUnit.SECONDS).getTablesRespsList())
                .singleElement()
                .satisfies(
                        tableResponse ->
                                assertThat(tableResponse.getBucketsRespsList())
                                        .singleElement()
                                        .satisfies(
                                                bucket -> {
                                                    assertThat(bucket.getHighWatermark())
                                                            .isEqualTo(3L);
                                                    assertThat(bucket.getRecordsSize())
                                                            .isPositive();
                                                }));
        assertThat(retainedSyncLeader.hasSyncIndexes()).isFalse();
        assertThat(retainedSyncLeader.getAllIndexPushedOffset()).isEqualTo(2L);
        CompletedSnapshot snapshot = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(source);
        assertThat(snapshot.getLogOffset()).isEqualTo(3L);
        assertThat(snapshot.getAllIndexPushedOffset()).isEqualTo(2L);
        assertThat(snapshot.getSyncIndexPushedOffset()).isNull();
        assertThat(snapshot.getMinRetainLogOffset()).isEqualTo(2L);

        FLUSS_CLUSTER_EXTENSION.restartTabletServer(recoveredServer, new Configuration());
        Replica recovered = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(source);
        assertThat(recovered.hasSyncIndexes()).isFalse();
        assertThat(recovered.getTableInfo().getSchema().getIndexes())
                .extracting(Schema.Index::getIndexName)
                .containsExactly(async);
        writeSource(
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source)),
                dropIndexTestWrite(source, sourceType, 4));
        waitUntil(
                () -> recovered.getAllIndexPushedOffset() == 4L,
                INDEX_VISIBILITY_TIMEOUT,
                "remaining ASYNC index should replay and catch up after source recovery");

        CompletedSnapshot indexedSnapshot = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(source);
        assertThat(indexedSnapshot.getLogOffset()).isEqualTo(4L);
        assertThat(indexedSnapshot.getAllIndexPushedOffset()).isEqualTo(4L);
        dropIndex(path, async);
        waitUntil(
                () -> recovered.getTableInfo().getSchema().getIndexes().isEmpty(),
                INDEX_VISIBILITY_TIMEOUT,
                "wait for the last index removal");
        CompletedSnapshot ordinarySnapshot = FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(source);
        assertThat(ordinarySnapshot.getLogOffset()).isEqualTo(indexedSnapshot.getLogOffset());
        assertThat(ordinarySnapshot.getAllIndexPushedOffset()).isNull();
        assertThat(ordinarySnapshot.getMinRetainLogOffset()).isEqualTo(4L);
    }

    @Test
    void testFollowerPromotionReadsIndexRemovalBeforeMetadataPropagation() throws Exception {
        TestingIndexTable table = setupTables("promote_before_drop_schema_update");
        TableBucket source = new TableBucket(table.mainTableId, 0);
        Replica replica = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(source);
        int server = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source);
        TableInfo previous = replica.getTableInfo();

        // Freeze propagation only; the promotion and authoritative schema read use real replicas.
        FLUSS_CLUSTER_EXTENSION.stopCoordinatorServer();
        try {
            demoteReplica(replica, server);
            FLUSS_CLUSTER_EXTENSION
                    .getZooKeeperClient()
                    .registerSchema(
                            previous.getTablePath(),
                            previous.getSchema().withoutIndexes(Collections.singleton(INDEX_NAME)),
                            previous.getSchemaId() + 1);
            assertThat(replica.getTableInfo().getSchemaId()).isEqualTo(previous.getSchemaId());

            CompletableFuture<List<NotifyLeaderAndIsrResultForBucket>> result =
                    new CompletableFuture<>();
            FLUSS_CLUSTER_EXTENSION
                    .getTabletServerById(server)
                    .getReplicaManager()
                    .becomeLeaderOrFollower(
                            replica.getCoordinatorEpoch(),
                            Collections.singletonList(indexRole(replica, server, server)),
                            result::complete);
            assertThat(result.get(10, TimeUnit.SECONDS))
                    .singleElement()
                    .satisfies(bucket -> assertThat(bucket.failed()).isFalse());
            assertThat(replica.isLeader()).isTrue();
            assertThat(replica.getTableInfo().getSchema().getIndexes()).isEmpty();
            assertThat(replica.hasSyncIndexes()).isFalse();
        } finally {
            FLUSS_CLUSTER_EXTENSION.startCoordinatorServer();
        }
    }

    private static CompletableFuture<PutKvResponse> writeBlockedByIndex(
            int sourceServer, PutKvRequest request, TableBucket target) {
        IndexSendBuffer sendBuffer =
                FLUSS_CLUSTER_EXTENSION
                        .getTabletServerById(sourceServer)
                        .getReplicaManager()
                        .getIndexReplicationManager()
                        .sendBuffer();
        CompletableFuture<PutKvResponse> pending =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(sourceServer).putKv(request);
        waitUntil(
                () -> sendBuffer.hasRetriedBatchForTesting(target),
                INDEX_VISIBILITY_TIMEOUT,
                "wait for the unavailable SYNC index to block the write");
        assertThat(pending).isNotDone();
        return pending;
    }

    private static PutKvRequest dropIndexTestWrite(TableBucket source, RowType sourceType, int id)
            throws Exception {
        KvRecordBatch records =
                genKvRecordBatch(
                        MAIN_BUCKET_KEY_TYPE,
                        sourceType,
                        Collections.singletonList(
                                Tuple2.of(new Object[] {id}, new Object[] {id, "b", "c", "d"})));
        return newPutKvRequest(source.getTableId(), source.getBucket(), 1, records)
                .setTimeoutMs(60_000);
    }

    private static TableBucket demoteIndexBucket(TablePath mainTable, String indexName)
            throws Exception {
        TableBucket bucket =
                new TableBucket(
                        FLUSS_CLUSTER_EXTENSION
                                .getZooKeeperClient()
                                .getTable(IndexTableUtils.indexTablePath(mainTable, indexName))
                                .get()
                                .tableId,
                        0);
        Replica target = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
        // Demote only this target while leaving the coordinator route in place for a real retry.
        demoteReplica(target, FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket));
        return bucket;
    }

    private static void demoteReplica(Replica replica, int server) {
        replica.makeFollower(indexRole(replica, server, LeaderAndIsr.NO_LEADER));
        assertThat(replica.isLeader()).isFalse();
    }

    private static NotifyLeaderAndIsrData indexRole(Replica replica, int server, int leader) {
        return new NotifyLeaderAndIsrData(
                replica.getPhysicalTablePath(),
                replica.getTableBucket(),
                Collections.singletonList(server),
                new LeaderAndIsr(
                        leader,
                        replica.getLeaderEpoch() + 1,
                        leader == server
                                ? Collections.singletonList(server)
                                : Collections.emptyList(),
                        Collections.emptyList(),
                        replica.getCoordinatorEpoch(),
                        replica.getBucketEpoch() + 1));
    }

    private static void dropIndex(TablePath path, String indexName) throws Exception {
        AlterTableRequest request = new AlterTableRequest().setIgnoreIfNotExists(false);
        request.setTablePath()
                .setDatabaseName(path.getDatabaseName())
                .setTableName(path.getTableName());
        request.addDropIndexName(indexName);
        FLUSS_CLUSTER_EXTENSION.newCoordinatorClient().alterTable(request).get();
    }

    /** A recreated partition must be isolated from delayed writes of its previous incarnation. */
    @Test
    void testDropRecreatePartitionRejectsLateOldIndexWrites() throws Exception {
        String mainName = "main_t_partition_recreate";
        TablePath mainPath = TablePath.of(DB, mainName);
        TestingIndexTable fixture = setupPartitionedTables(mainName);
        createPartition(FLUSS_CLUSTER_EXTENSION, mainPath, partitionSpec(), false);
        long oldPartitionId =
                FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(mainPath, 1).get(PARTITION_NAME);

        int mainBucket = mainBucket(PRIMARY_KEY);
        TableBucket oldSource = new TableBucket(fixture.mainTableId, oldPartitionId, mainBucket);
        IndexReplicationEncoder oldEncoder = fixture.indexEncoder(oldSource);
        IndexReplicationEncoder.IndexEntry oldEntry =
                oldEncoder.encodeDataEntry(partitionedMainRow());
        byte[] oldKey = oldEntry.key();
        BinaryRow oldValue = oldEntry.value().copy();
        int indexBucket = oldEntry.targetBucket();
        Replica target =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(
                        new TableBucket(fixture.indexTableId, indexBucket));
        PutIndexRequest delayedUpsert =
                fixture.mutationRequest(oldEncoder, oldSource, indexBucket, 2L, oldKey, oldValue);
        PutIndexRequest delayedDelete =
                fixture.mutationRequest(oldEncoder, oldSource, indexBucket, 3L, oldKey, null);
        byte[] oldProgressKey = oldEncoder.encodeProgress(indexBucket, 1L).key();

        putPartitionedMainRow(fixture.mainTableId, oldPartitionId, PARTITION_NAME, PRIMARY_KEY);
        assertVisible(target, oldKey, true, "old partition incarnation is indexed");
        assertVisible(target, oldProgressKey, true, "old partition progress is durable");
        KvTablet targetKv = target.getKvTablet();
        KvTabletTestUtils.flushAndWait(targetKv, Long.MAX_VALUE);
        assertTaggedValue(targetKv.getRocksDBKv().get(oldKey), oldPartitionId, "old value tag");

        FLUSS_CLUSTER_EXTENSION
                .newCoordinatorClient()
                .dropPartition(newDropPartitionRequest(mainPath, partitionSpec(), false))
                .get();
        TabletServerMetadataCache metadataCache =
                FLUSS_CLUSTER_EXTENSION
                        .getTabletServerById(
                                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(
                                        new TableBucket(fixture.indexTableId, indexBucket)))
                        .getMetadataCache();
        waitUntil(
                () ->
                        metadataCache
                                .getPartitionTombstoneOrEmpty(fixture.mainTableId)
                                .isTombstoned(oldPartitionId),
                INDEX_VISIBILITY_TIMEOUT,
                "old partition tombstone publication");
        assertVisible(target, oldKey, false, "old incarnation is filtered immediately");
        assertVisible(target, oldProgressKey, false, "old progress is filtered immediately");
        assertThat(targetKv.getRocksDBKv().get(oldKey)).isNotNull();

        createPartition(FLUSS_CLUSTER_EXTENSION, mainPath, partitionSpec(), false);
        long newPartitionId = waitForRecreatedPartition(mainPath, oldPartitionId);
        TableBucket newSource = new TableBucket(fixture.mainTableId, newPartitionId, mainBucket);
        IndexReplicationEncoder newEncoder = fixture.indexEncoder(newSource);
        IndexReplicationEncoder.IndexEntry newEntry =
                newEncoder.encodeDataEntry(partitionedMainRow());
        byte[] newKey = newEntry.key();
        assertThat(newKey).isNotEqualTo(oldKey);
        assertThat(newEntry.targetBucket()).isEqualTo(indexBucket);
        byte[] newProgressKey = newEncoder.encodeProgress(indexBucket, 1L).key();

        putPartitionedMainRow(fixture.mainTableId, newPartitionId, PARTITION_NAME, PRIMARY_KEY);
        assertVisible(target, newKey, true, "new partition incarnation is indexed");
        assertVisible(target, newProgressKey, true, "new partition progress is durable");
        KvTabletTestUtils.flushAndWait(targetKv, Long.MAX_VALUE);
        assertTaggedValue(targetKv.getRocksDBKv().get(newKey), newPartitionId, "new value tag");

        long walBeforeDelayed = target.getLogTablet().localLogEndOffset();
        putIndexMutation(delayedUpsert);
        putIndexMutation(delayedDelete);
        assertThat(target.getLogTablet().localLogEndOffset()).isEqualTo(walBeforeDelayed);
        assertVisible(target, newKey, true, "late old writes cannot affect the new incarnation");

        RocksDBKv rocks = targetKv.getRocksDBKv();
        rocks.getDb().compactRange();
        assertThat(rocks.get(oldKey)).isNull();
        assertThat(rocks.get(oldProgressKey)).isNull();
        assertTaggedValue(rocks.get(newKey), newPartitionId, "new row survives compaction");
        assertVisible(target, newKey, true, "new incarnation survives compaction");
    }

    @Test
    void testPrefixLimitExcludesTombstonedPartitionsBeforeCompaction() throws Exception {
        String tableName = "main_t_partition_candidate_limit";
        TablePath path = TablePath.of(DB, tableName);
        TestingIndexTable fixture = setupPartitionedTables(tableName);
        Map<Long, PartitionSpec> specs = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            String name = "p" + i;
            PartitionSpec spec = new PartitionSpec(Collections.singletonMap("p", name));
            createPartition(FLUSS_CLUSTER_EXTENSION, path, spec, false);
            long id = FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(path, i + 1).get(name);
            specs.put(id, spec);
            putPartitionedMainRow(fixture.mainTableId, id, name, PRIMARY_KEY);
        }

        byte[] routingKey =
                new CompactedKeyEncoder(RowType.of(DataTypes.STRING()))
                        .encodeKey(GenericRow.of(fromString(INDEXED_VALUE)));
        byte[] prefix =
                new CompactedKeyEncoder(RowType.of(DataTypes.TINYINT(), DataTypes.BYTES()))
                        .encodeKey(GenericRow.of(DATA_RECORD_KIND, routingKey));

        int bucket = new FlussBucketingFunction().bucketing(prefix, INDEX_BUCKET_COUNT);
        TableBucket indexBucket = new TableBucket(fixture.indexTableId, bucket);
        Replica target = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(indexBucket);
        KvTablet targetKv = target.getKvTablet();
        KvTabletTestUtils.flushAndWait(targetKv, Long.MAX_VALUE);
        RocksDBKv rocks = targetKv.getRocksDBKv();
        List<Long> physicalOrder = readPhysicalPartitions(rocks, prefix);
        assertThat(physicalOrder).containsExactlyInAnyOrderElementsOf(specs.keySet());
        List<Long> deleted =
                Arrays.asList(physicalOrder.get(0), physicalOrder.get(2), physicalOrder.get(4));
        for (long id : deleted) {
            FLUSS_CLUSTER_EXTENSION
                    .newCoordinatorClient()
                    .dropPartition(newDropPartitionRequest(path, specs.get(id), false))
                    .get();
        }
        TabletServerMetadataCache cache =
                FLUSS_CLUSTER_EXTENSION
                        .getTabletServerById(FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(indexBucket))
                        .getMetadataCache();
        waitUntil(
                () ->
                        deleted.stream()
                                .allMatch(
                                        cache.getPartitionTombstoneOrEmpty(fixture.mainTableId)
                                                ::isTombstoned),
                INDEX_VISIBILITY_TIMEOUT,
                "wait for the target to learn the deleted partitions");
        assertThat(readPhysicalPartitions(rocks, prefix)).containsExactlyElementsOf(physicalOrder);

        assertThat(target.prefixLookup(prefix, 2, false)).hasSize(2);
        assertThat(target.prefixLookup(prefix, 2, true)).hasSize(2);
        long surviving = physicalOrder.get(1);
        putPartitionedMainRow(
                fixture.mainTableId,
                surviving,
                specs.get(surviving).getSpecMap().get("p"),
                PRIMARY_KEY + 1);
        assertThatThrownBy(() -> target.prefixLookup(prefix, 2, true))
                .isInstanceOf(LookupLimitExceededException.class);
    }

    private static List<Long> readPhysicalPartitions(RocksDBKv rocks, byte[] prefix)
            throws Exception {
        try (RocksDBKv.PrefixLookup lookup = rocks.openPrefixLookup(prefix)) {
            return lookup.readAll().stream()
                    .map(value -> KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value)))
                    .collect(Collectors.toList());
        }
    }

    /**
     * An index-safe {@code ALTER TABLE ADD COLUMN} on a table with secondary indexes must be
     * accepted, and the WAL-driven index replication must stay healthy across the schema evolution:
     * re-deriving the index encoders on the leader still succeeds, and records written under the
     * old schema id keep replicating (WAL decoding keys off the record's schema id).
     */
    @Test
    void testSchemaEvolutionKeepsIndexReplicationHealthy() throws Exception {
        String mainName = "main_t_schema_evolution";
        TablePath mainPath = TablePath.of(DB, mainName);
        TestingIndexTable f = setupTables(mainName);
        TableBucket source = new TableBucket(f.mainTableId, 0);
        TabletServerGateway mainGateway =
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(
                        FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(source));
        IndexReplicationEncoder indexEncoder = f.indexEncoder(source);

        // (1) Write one batch under the original schema (id 1) and wait for the index entry.
        writeSource(mainGateway, upsertRequest(source, 1, "before"));
        assertIndexEntry(
                f.indexTableId,
                indexEncoder.encodeDataEntry(GenericRow.of(1, fromString("before"))),
                true);

        // (2) ALTER TABLE ADD COLUMN at the last position — must be accepted for indexed tables.
        CoordinatorGateway adminGateway = FLUSS_CLUSTER_EXTENSION.newCoordinatorClient();
        PbAddColumn addColumn = new PbAddColumn();
        addColumn
                .setColumnName("extra")
                .setDataTypeJson(
                        JsonSerdeUtils.writeValueAsBytes(
                                DataTypes.STRING(), DataTypeJsonSerde.INSTANCE))
                // LAST is the only supported position for ADD COLUMN.
                .setColumnPositionType(0);
        adminGateway
                .alterTable(
                        newAlterTableRequest(
                                mainPath,
                                Collections.emptyMap(),
                                Collections.emptyList(),
                                Collections.singletonList(addColumn),
                                false))
                .get(30, TimeUnit.SECONDS);

        // (3) The evolved schema (id 2) is committed and propagates to the tablet servers.
        GetTableInfoResponse tableInfoResponse =
                adminGateway.getTableInfo(newGetTableInfoRequest(mainPath)).get();
        assertThat(tableInfoResponse.getSchemaId()).isEqualTo(2);
        assertThat(
                        TableDescriptor.fromJsonBytes(tableInfoResponse.getTableJson())
                                .getSchema()
                                .getColumnNames())
                .containsExactly("a", "b", "extra");
        for (int bucket = 0; bucket < 3; bucket++) {
            Replica mainReplica =
                    FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(
                            new TableBucket(f.mainTableId, bucket));
            waitUntil(
                    () -> mainReplica.getSchemaGetter().getLatestSchemaInfo().getSchemaId() >= 2,
                    Duration.ofMinutes(1),
                    "schema id 2 not propagated to main-table replica " + bucket);
        }

        // (4) Writes under the old schema id still replicate to the Index Table (mixed-schema WAL
        // decoding by record schema id).
        writeSource(mainGateway, upsertRequest(source, 2, "after"));
        assertIndexEntry(
                f.indexTableId,
                indexEncoder.encodeDataEntry(GenericRow.of(2, fromString("after"))),
                true);
        RowType evolved =
                TableDescriptor.fromJsonBytes(tableInfoResponse.getTableJson())
                        .getSchema()
                        .getRowType();
        writeSource(
                mainGateway,
                newPutKvRequest(
                        f.mainTableId,
                        source.getBucket(),
                        1,
                        genKvRecordBatch(
                                (short) 2,
                                evolved,
                                new Object[] {2, "updated-v2", "extra-value"})));
        assertIndexEntry(
                f.indexTableId,
                indexEncoder.encodeDataEntry(GenericRow.of(2, fromString("after"))),
                false);
        assertIndexEntry(
                f.indexTableId,
                indexEncoder.encodeDataEntry(GenericRow.of(2, fromString("updated-v2"))),
                true);
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    private static TestingIndexTable setupTables(String mainName) throws Exception {
        return new TestingIndexTable(
                FLUSS_CLUSTER_EXTENSION,
                TablePath.of(DB, mainName),
                TableDescriptor.builder()
                        .schema(
                                TestingIndexTable.indexedSchema(
                                        IndexVisibility.SYNC, INDEX_BUCKET_COUNT))
                        .distributedBy(3, "a")
                        .build(),
                INDEX_NAME);
    }

    /**
     * Sets up a partitioned main table so its auto-derived Index Table includes the {@code
     * __partition_id} system column and uses {@code KvFormat.COMPACTED}. Required for testing the
     * partition tombstone value filter which only installs on partitioned Index Tables.
     */
    private static TestingIndexTable setupPartitionedTables(String mainName) throws Exception {
        TablePath mainPath = TablePath.of(DB, mainName);

        Schema partitionedSchema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .column("p", DataTypes.STRING())
                        .primaryKey("a", "p")
                        .index(
                                INDEX_NAME,
                                IndexType.SECONDARY,
                                Collections.singletonList("b"),
                                IndexVisibility.SYNC,
                                INDEX_BUCKET_COUNT)
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(partitionedSchema)
                        .distributedBy(3, "a")
                        .partitionedBy("p")
                        .build();

        return new TestingIndexTable(FLUSS_CLUSTER_EXTENSION, mainPath, descriptor, INDEX_NAME);
    }

    private static final int INDEX_BUCKET_COUNT = 3;

    private static void assertIndexEntry(
            long indexTableId, IndexReplicationEncoder.IndexEntry entry, boolean expected)
            throws Exception {
        Replica target =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(
                        new TableBucket(indexTableId, entry.targetBucket()));
        boolean present = target.lookups(Collections.singletonList(entry.key())).get(0) != null;
        assertThat(present)
                .as("index entry visibility at SYNC acknowledgement")
                .isEqualTo(expected);
    }

    private static PartitionSpec partitionSpec() {
        return new PartitionSpec(Collections.singletonMap("p", PARTITION_NAME));
    }

    private static GenericRow partitionedMainRow() {
        return GenericRow.of(PRIMARY_KEY, fromString(INDEXED_VALUE), fromString(PARTITION_NAME));
    }

    private static int mainBucket(int primaryKey) {
        GenericRow key = new GenericRow(1);
        key.setField(0, primaryKey);
        byte[] encoded = new CompactedKeyEncoder(MAIN_BUCKET_KEY_TYPE).encodeKey(key);
        return new FlussBucketingFunction().bucketing(encoded, 3);
    }

    private static void putPartitionedMainRow(
            long tableId, long partitionId, String partitionName, int primaryKey) throws Exception {
        KvRecordBatch records =
                genKvRecordBatch(
                        MAIN_BUCKET_KEY_TYPE,
                        PARTITIONED_MAIN_ROW_TYPE,
                        Collections.singletonList(
                                Tuple2.of(
                                        new Object[] {primaryKey},
                                        new Object[] {primaryKey, INDEXED_VALUE, partitionName})));
        int bucket = mainBucket(primaryKey);
        PutKvRequest request = newPutKvRequest(tableId, bucket, 1, records);
        request.getBucketsReqsList().get(0).setPartitionId(partitionId);
        int leader =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(
                        new TableBucket(tableId, partitionId, bucket));
        assertSuccess(
                FLUSS_CLUSTER_EXTENSION.newTabletServerClientForNode(leader).putKv(request).get());
    }

    private static void putIndexMutation(PutIndexRequest request) throws Exception {
        int bucket = request.getBucketsReqsList().get(0).getBucketId();
        int leader =
                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(
                        new TableBucket(request.getTableId(), bucket));
        PutIndexResponse response =
                FLUSS_CLUSTER_EXTENSION
                        .newTabletServerClientForNode(leader)
                        .putIndex(request)
                        .get();
        assertThat(response.getBucketsRespsList())
                .singleElement()
                .satisfies(result -> assertThat(result.hasErrorCode()).isFalse());
    }

    private static void assertVisible(
            Replica replica, byte[] key, boolean expected, String description) {
        waitUntil(
                () -> {
                    try {
                        return !replica.prefixLookup(key).isEmpty() == expected;
                    } catch (Exception e) {
                        return false;
                    }
                },
                INDEX_VISIBILITY_TIMEOUT,
                description);
    }

    private static void assertTaggedValue(byte[] value, long partitionId, String description) {
        assertThat(value).as(description).isNotNull();
        assertThat(KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value)))
                .as(description)
                .isEqualTo(partitionId);
    }

    private static long waitForRecreatedPartition(TablePath mainPath, long oldPartitionId) {
        waitUntil(
                () ->
                        FLUSS_CLUSTER_EXTENSION
                                        .getZooKeeperClient()
                                        .getPartition(mainPath, PARTITION_NAME)
                                        .map(partition -> partition.getPartitionId())
                                        .orElse(oldPartitionId)
                                != oldPartitionId,
                INDEX_VISIBILITY_TIMEOUT,
                "new immutable partition incarnation");
        return FLUSS_CLUSTER_EXTENSION.waitUntilPartitionsCreated(mainPath, 1).get(PARTITION_NAME);
    }

    private static void assertSuccess(PutKvResponse response) {
        assertThat(response.getBucketsRespsList())
                .singleElement()
                .satisfies(result -> assertThat(result.hasErrorCode()).isFalse());
    }
}
