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

package org.apache.fluss.client.admin;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.messages.ListKvSnapshotsRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.KvSnapshotHandle;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaManager;
import org.apache.fluss.server.replica.fetcher.InitialFetchStatus;
import org.apache.fluss.server.replica.fetcher.ReplicaFetcherManager;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketSnapshot;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.IndexTableUtils;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.apache.fluss.client.table.scanner.batch.BatchScanUtils.collectRows;
import static org.apache.fluss.row.BinaryString.fromString;
import static org.apache.fluss.server.testutils.RpcMessageTestUtils.newPutKvRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeCommitKvSnapshotRequest;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Verifies snapshot discovery while the main WAL commits ahead of its SYNC index. */
class SyncIndexSnapshotITCase {

    private static final String INDEX_NAME = "idx_customer";
    private static final RowType ORDER_ROW_TYPE = RowType.of(DataTypes.INT(), DataTypes.STRING());

    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(2)
                    .setClusterConf(clusterConfig())
                    .build();

    @Test
    void testRetainsOlderSnapshotAndWalWhileIndexLags() throws Exception {
        TablePath path = TablePath.of("snapshot_visibility", "orders");
        TablePath customersPath = TablePath.of(path.getDatabaseName(), "customers");
        Configuration clientConfig = new Configuration(CLUSTER.getClientConfig());
        clientConfig.set(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_WAIT_MAX_TIME, Duration.ofSeconds(15));
        try (Connection connection = ConnectionFactory.createConnection(clientConfig);
                Admin admin = connection.getAdmin()) {
            TableBucket bucket = createIndexedBucket(admin, path);
            admin.createTable(
                            customersPath,
                            TableDescriptor.builder()
                                    .schema(
                                            Schema.newBuilder()
                                                    .column("customer_id", DataTypes.STRING())
                                                    .primaryKey("customer_id")
                                                    .build())
                                    .distributedBy(1, "customer_id")
                                    .build(),
                            false)
                    .get(10, TimeUnit.SECONDS);
            long tableId = bucket.getTableId();
            Replica replica = CLUSTER.waitAndGetLeaderReplica(bucket);
            CLUSTER.newTabletServerClientForNode(CLUSTER.waitAndGetLeader(bucket))
                    .putKv(newPutKvRequest(tableId, 0, 1, orderBatch(0, "baseline")))
                    .get(30, TimeUnit.SECONDS);
            BucketSnapshot initial = waitForCommittedSnapshot(bucket, 1L);
            ListKvSnapshotsRequest snapshotIds = new ListKvSnapshotsRequest().setTableId(tableId);
            assertThat(
                            CLUSTER.newCoordinatorClient()
                                    .listKvSnapshots(snapshotIds)
                                    .get()
                                    .getActiveSnapshotsList())
                    .anySatisfy(
                            snapshot -> {
                                assertThat(snapshot.getSnapshotId())
                                        .isEqualTo(initial.getSnapshotId());
                                assertThat(snapshot.hasLogOffset()).isFalse();
                            });
            int leader = CLUSTER.waitAndGetLeader(bucket);
            CLUSTER.newTabletServerClientForNode(leader)
                    .putKv(newPutKvRequest(tableId, 0, 1, orderBatch(1, "covered")))
                    .get(30, TimeUnit.SECONDS);
            long syncBoundary = initial.getLogOffset() + 1;
            assertThat(replica.getFetchHighWatermark(FetchIsolation.SYNC_INDEX))
                    .isEqualTo(syncBoundary);
            ReplicaManager replicas = CLUSTER.getTabletServerById(leader).getReplicaManager();
            TableBucket indexBucket =
                    new TableBucket(
                            CLUSTER.getZooKeeperClient()
                                    .getTable(IndexTableUtils.indexTablePath(path, INDEX_NAME))
                                    .get()
                                    .tableId,
                            0);
            Replica indexReplica = CLUSTER.waitAndGetLeaderReplica(indexBucket);
            int indexLeader = CLUSTER.waitAndGetLeader(indexBucket);
            int indexFollower =
                    indexReplica.getIsr().stream()
                            .filter(server -> server != indexLeader)
                            .findFirst()
                            .orElseThrow(AssertionError::new);
            Replica follower = CLUSTER.waitAndGetFollowerReplica(indexBucket, indexFollower);
            ReplicaFetcherManager indexFetcher =
                    CLUSTER.getTabletServerById(indexFollower)
                            .getReplicaManager()
                            .getReplicaFetcherManager();
            CompletableFuture<PutKvResponse> write = null;
            boolean fetcherPaused = false;
            try (Table orders = connection.getTable(path);
                    Table customers = connection.getTable(customersPath);
                    LogScanner gated = orders.newScan().createLogScanner(ReadMode.SYNC_INDEX)) {
                UpsertWriter customerWriter = customers.newUpsert().createWriter();
                customerWriter
                        .upsert(GenericRow.of(fromString("baseline")))
                        .get(10, TimeUnit.SECONDS);
                // Simulate a missing fetch stream for just this follower bucket. The leader
                // removes it from ISR on the usual lag timeout and still serves lookups.
                long committedIndexOffset = indexReplica.getLogHighWatermark();
                indexFetcher.removeFetcherForBuckets(Collections.singleton(indexBucket));
                fetcherPaused = true;
                assertThat(replica.isUnderMinIsr()).isFalse();
                write =
                        CLUSTER.newTabletServerClientForNode(leader)
                                .putKv(
                                        newPutKvRequest(tableId, 0, 1, orderBatch(2, "Alice"))
                                                .setTimeoutMs(60_000));
                waitUntil(
                        () -> replica.getLogTablet().getHighWatermark() > syncBoundary,
                        Duration.ofSeconds(30),
                        "Main WAL should commit while SYNC replication is paused.");
                waitUntil(
                        indexReplica::isUnderMinIsr,
                        Duration.ofSeconds(15),
                        "Wait for the index leader to shrink its ISR after appending Alice.");
                assertThat(indexReplica.getLocalLogEndOffset()).isGreaterThan(committedIndexOffset);
                assertThat(indexReplica.getLogHighWatermark()).isEqualTo(committedIndexOffset);
                ScanRecords ordinaryEvents;
                try (LogScanner ordinary = orders.newScan().createLogScanner()) {
                    ordinary.subscribe(0, initial.getLogOffset());
                    ordinaryEvents = ordinary.poll(Duration.ofSeconds(10));
                }
                assertThat(ordinaryEvents)
                        .extracting(ScanRecord::logOffset)
                        .containsExactly(initial.getLogOffset(), syncBoundary);
                ScanRecord orderEvent = ordinaryEvents.records(bucket).get(1);
                GenericRow customerKey = GenericRow.of(orderEvent.getRow().getString(1));
                Lookuper customerLookup = customers.newLookup().createLookuper();
                assertThat(
                                customerLookup
                                        .lookup(customerKey)
                                        .get(10, TimeUnit.SECONDS)
                                        .getRowList())
                        .isEmpty();
                assertThat(write).isNotDone();

                BucketSnapshot newer = waitForCommittedSnapshot(bucket, syncBoundary + 1);
                assertThat(newer.getLogOffset())
                        .isGreaterThan(replica.getFetchHighWatermark(FetchIsolation.SYNC_INDEX));
                KvSnapshots anchor =
                        admin.getLatestKvSnapshots(path, null, ReadMode.SYNC_INDEX)
                                .get(10, TimeUnit.SECONDS);
                long anchorId = anchor.getSnapshotId(0).getAsLong();
                long anchorOffset = anchor.getLogOffset(0).getAsLong();
                // A periodic snapshot of the covered row can become the anchor before the stall.
                assertThat(anchorOffset).isBetween(initial.getLogOffset(), syncBoundary);

                for (int i = 3; i <= 5; i++) {
                    CLUSTER.newTabletServerClientForNode(leader)
                            .putKv(
                                    newPutKvRequest(tableId, 0, 1, orderBatch(i, "later-" + i))
                                            .setTimeoutMs(60_000));
                    newer = waitForCommittedSnapshot(bucket, newer.getLogOffset() + 1);
                }
                KvSnapshots ordinarySnapshot =
                        admin.getLatestKvSnapshots(path).get(10, TimeUnit.SECONDS);
                assertThat(ordinarySnapshot.getSnapshotId(0)).hasValue(newer.getSnapshotId());
                KvSnapshots selected =
                        admin.getLatestKvSnapshots(path, null, ReadMode.SYNC_INDEX)
                                .get(10, TimeUnit.SECONDS);
                assertThat(selected.getSnapshotId(0)).hasValue(anchorId);
                assertThat(selected.getLogOffset(0)).hasValue(anchorOffset);
                waitUntil(
                        () ->
                                CLUSTER.getZooKeeperClient().listBucketSnapshotIds(bucket).size()
                                        == 3,
                        Duration.ofSeconds(10),
                        "Wait for the committed snapshot's retention cleanup.");
                assertThat(CLUSTER.getZooKeeperClient().listBucketSnapshotIds(bucket))
                        .hasSize(3)
                        .contains(anchorId, newer.getSnapshotId());
                waitUntil(
                        () -> replica.getLogTablet().getMinRetainOffset() == anchorOffset,
                        Duration.ofSeconds(10),
                        "Expected the reader's retained snapshot to protect its WAL.");

                try (BatchScanner scanner = orders.newScan().createBatchScanner(bucket, anchorId)) {
                    List<InternalRow> snapshotRows = collectRows(scanner);
                    assertThat(snapshotRows)
                            .extracting(row -> row.getInt(0))
                            .containsExactlyInAnyOrderElementsOf(
                                    LongStream.range(0, anchorOffset)
                                            .mapToObj(Math::toIntExact)
                                            .collect(Collectors.toList()));
                    InternalRow baselineOrder =
                            snapshotRows.stream()
                                    .filter(row -> row.getInt(0) == 0)
                                    .findFirst()
                                    .orElseThrow(AssertionError::new);
                    assertOrderFindsCustomer(baselineOrder, customerLookup, 0, "baseline");
                }
                gated.subscribe(0, anchorOffset);
                if (anchorOffset < syncBoundary) {
                    assertThat(gated.poll(Duration.ofSeconds(10)))
                            .extracting(ScanRecord::logOffset)
                            .containsExactly(anchorOffset);
                }
                CompletableFuture<ScanRecords> gatedPoll =
                        CompletableFuture.supplyAsync(() -> gated.poll(Duration.ofSeconds(45)));
                waitUntil(
                        () -> replicas.getDelayedFetchLogManager().numDelayed() > 0,
                        Duration.ofSeconds(10),
                        "Wait for the SYNC request to enter the server's delayed fetch queue.");
                verifyCustomerEventMissesOrder(orders, customers, customerWriter, customerKey);
                assertThat(gatedPoll).isNotDone();
                assertThat(write).isNotDone();

                resumeIndexFollower(indexFetcher, follower, indexLeader);
                fetcherPaused = false;
                assertThat(write.get(15, TimeUnit.SECONDS).getBucketsRespsList())
                        .singleElement()
                        .satisfies(result -> assertThat(result.hasErrorCode()).isFalse());
                ScanRecords released = gatedPoll.get(15, TimeUnit.SECONDS);
                assertThat(released).extracting(ScanRecord::logOffset).contains(syncBoundary);
                ScanRecord gatedOrder = released.records(bucket).get(0);
                assertThat(gatedOrder.logOffset()).isEqualTo(syncBoundary);
                assertOrderFindsCustomer(gatedOrder.getRow(), customerLookup, 2, "Alice");
            } finally {
                if (fetcherPaused) {
                    resumeIndexFollower(indexFetcher, follower, indexLeader);
                }
                if (write != null) {
                    write.cancel(false);
                }
            }
        }
    }

    private static KvRecordBatch orderBatch(int orderId, String customerId) throws Exception {
        Object[] order = {orderId, customerId};
        return genKvRecordBatch(
                ORDER_ROW_TYPE, ORDER_ROW_TYPE, Collections.singletonList(Tuple2.of(order, order)));
    }

    private static void verifyCustomerEventMissesOrder(
            Table orders, Table customers, UpsertWriter customerWriter, GenericRow customerKey)
            throws Exception {
        try (LogScanner customerEvents = customers.newScan().createLogScanner()) {
            customerEvents.subscribe(0, 1L);
            customerWriter.upsert(customerKey).get(10, TimeUnit.SECONDS);
            ScanRecords events = customerEvents.poll(Duration.ofSeconds(10));
            assertThat(events)
                    .extracting(event -> event.getRow().getString(0))
                    .containsExactly(fromString("Alice"));
            GenericRow reverseKey = GenericRow.of(events.iterator().next().getRow().getString(0));
            assertThat(
                            orders.getSecondaryIndexLookuper(INDEX_NAME)
                                    .lookup(reverseKey)
                                    .get(10, TimeUnit.SECONDS)
                                    .getRowList())
                    .isEmpty();
        }
    }

    private static void assertOrderFindsCustomer(
            InternalRow order, Lookuper customers, int orderId, String customerId)
            throws Exception {
        assertThat(
                        customers
                                .lookup(GenericRow.of(order.getString(1)))
                                .get(10, TimeUnit.SECONDS)
                                .getRowList())
                .extracting(row -> order.getInt(0), row -> row.getString(0))
                .containsExactly(tuple(orderId, fromString(customerId)));
    }

    private static BucketSnapshot waitForCommittedSnapshot(TableBucket bucket, long logOffset) {
        return waitValue(
                () ->
                        CLUSTER.getZooKeeperClient()
                                .getRecoveryBucketSnapshot(bucket)
                                .filter(snapshot -> snapshot.getLogOffset() == logOffset),
                Duration.ofSeconds(10),
                "Expected a committed periodic snapshot at log offset " + logOffset);
    }

    @Test
    void testDiscoveryUsesCommittedAnchorAcrossCoordinatorRestart() throws Exception {
        TablePath path = TablePath.of("snapshot_visibility", "committed_anchor");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            TableBucket bucket = createIndexedBucket(admin, path);
            Replica replica = CLUSTER.waitAndGetLeaderReplica(bucket);
            assertThat(commitSnapshot(replica, 1L, 0L, 100L, 100L)).isEqualTo(100L);
            assertThat(commitSnapshot(replica, 2L, 1L, 200L, 120L)).isEqualTo(100L);
            // A real CAS failure must leave no visible snapshot handle or retention change.
            assertThatThrownBy(() -> commitSnapshot(replica, 3L, 1L, 210L, 210L))
                    .isInstanceOf(Exception.class);
            assertThat(CLUSTER.getZooKeeperClient().getTableBucketSnapshot(bucket, 3L)).isEmpty();
            CLUSTER.stopCoordinatorServer();
            CLUSTER.startCoordinatorServer();
            CLUSTER.waitAndGetLeaderReplica(bucket);
            try (Connection afterRestart =
                            ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                    Admin restartedAdmin = afterRestart.getAdmin()) {
                KvSnapshots ordinary =
                        restartedAdmin.getLatestKvSnapshots(path).get(10, TimeUnit.SECONDS);
                assertThat(ordinary.getSnapshotId(0)).hasValue(2L);
                assertThat(ordinary.getLogOffset(0)).hasValue(200L);
                KvSnapshots sync =
                        restartedAdmin
                                .getLatestKvSnapshots(path, null, ReadMode.SYNC_INDEX)
                                .get(10, TimeUnit.SECONDS);
                assertThat(sync.getSnapshotId(0)).hasValue(1L);
                assertThat(sync.getLogOffset(0)).hasValue(100L);
            }
        }
    }

    @Test
    void testFirstReaderStartsAtZeroAndReportsMissingHistory() throws Exception {
        TablePath path = TablePath.of("snapshot_visibility", "no_snapshot");
        try (Connection connection = ConnectionFactory.createConnection(CLUSTER.getClientConfig());
                Admin admin = connection.getAdmin()) {
            TableBucket bucket = createIndexedBucket(admin, path);
            KvSnapshots ordinary = admin.getLatestKvSnapshots(path).get(10, TimeUnit.SECONDS);
            assertThat(ordinary.getSnapshotId(0)).isEmpty();
            assertThat(ordinary.getLogOffset(0)).isEmpty();
            KvSnapshots sync =
                    admin.getLatestKvSnapshots(path, null, ReadMode.SYNC_INDEX)
                            .get(10, TimeUnit.SECONDS);
            assertThat(sync.getSnapshotId(0)).isEmpty();
            assertThat(sync.getLogOffset(0)).hasValue(0L);
            try (Table table = connection.getTable(path);
                    LogScanner scanner = table.newScan().createLogScanner(ReadMode.SYNC_INDEX)) {
                scanner.subscribe(0, sync.getLogOffset(0).getAsLong());
                assertThat(scanner.poll(Duration.ofMillis(250))).isEmpty();
                CLUSTER.waitAndGetLeaderReplica(bucket).truncateFullyAndStartAt(50L);
                assertThatThrownBy(() -> scanner.poll(Duration.ofSeconds(10)))
                        .hasMessageContaining("fetching offset 0 is out of range");
            }
        }
    }

    private static long commitSnapshot(
            Replica replica, long id, long previousId, long logOffset, long syncOffset)
            throws Exception {
        TableBucket bucket = replica.getTableBucket();
        FsPath location =
                new FsPath(
                        CLUSTER.getRemoteDataDir()
                                + "/test-snapshots/"
                                + bucket.getTableId()
                                + "/"
                                + id);
        CompletedSnapshot snapshot =
                new CompletedSnapshot(
                        bucket,
                        id,
                        location,
                        KvSnapshotHandle.create(
                                Collections.emptyList(), Collections.emptyList(), 0L),
                        logOffset,
                        null,
                        syncOffset,
                        syncOffset,
                        null);
        return CLUSTER.newCoordinatorClient()
                .commitKvSnapshot(
                        makeCommitKvSnapshotRequest(
                                snapshot,
                                replica.getCoordinatorEpoch(),
                                replica.getLeaderEpoch(),
                                previousId))
                .get(10, TimeUnit.SECONDS)
                .getMinRetainOffset();
    }

    private static TableBucket createIndexedBucket(Admin admin, TablePath path) throws Exception {
        admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
        admin.createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("order_id", DataTypes.INT())
                                                .column("customer_id", DataTypes.STRING())
                                                .primaryKey("order_id", "customer_id")
                                                .index(
                                                        INDEX_NAME,
                                                        IndexType.SECONDARY,
                                                        Collections.singletonList("customer_id"),
                                                        IndexVisibility.SYNC,
                                                        1)
                                                .build())
                                .distributedBy(1, "order_id")
                                .build(),
                        false)
                .get();
        long tableId = admin.getTableInfo(path).get().getTableId();
        return new TableBucket(tableId, 0);
    }

    private static void resumeIndexFollower(
            ReplicaFetcherManager fetcher, Replica follower, int leader) {
        TableBucket bucket = follower.getTableBucket();
        fetcher.addFetcherForBuckets(
                Collections.singletonMap(
                        bucket,
                        new InitialFetchStatus(
                                bucket.getTableId(),
                                follower.getTablePath(),
                                leader,
                                follower.getLogTablet().localLogEndOffset())));
    }

    private static Configuration clusterConfig() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 2);
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        conf.set(ConfigOptions.LOG_REPLICA_MAX_LAG_TIME, Duration.ofSeconds(5));
        conf.set(ConfigOptions.KV_MAX_RETAINED_SNAPSHOTS, 2);
        conf.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofSeconds(1));
        return conf;
    }
}
