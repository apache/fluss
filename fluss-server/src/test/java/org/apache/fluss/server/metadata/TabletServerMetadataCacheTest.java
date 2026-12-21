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

package org.apache.fluss.server.metadata;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.zk.CuratorFrameworkWithUnhandledErrorListener;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.shaded.curator5.org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.fluss.shaded.curator5.org.apache.curator.retry.RetryOneTime;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DATA1_PARTITIONED_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_DESCRIPTOR;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.metadata.PartitionMetadata.DELETED_PARTITION_ID;
import static org.apache.fluss.server.metadata.PartitionMetadata.DELETED_PARTITION_NAME;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_ID;
import static org.apache.fluss.server.metadata.TableMetadata.DELETED_TABLE_PATH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.buildMetadataResponse;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getUpdateMetadataRequestData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeUpdateMetadataRequest;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.NO_LEADER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link TabletServerMetadataCache}. */
public class TabletServerMetadataCacheTest {

    private TestingMetadataManager metadataManager;
    private TabletServerMetadataCache serverMetadataCache;
    private ServerInfo coordinatorServer;
    private Set<ServerInfo> aliveTableServers;

    private final TablePath partitionedTablePath =
            TablePath.of("test_db_1", "test_partition_table_1");
    private final long partitionTableId = 150002L;
    private final long partitionId1 = 15L;
    private final String partitionName1 = "p1";
    private final long partitionId2 = 16L;
    private final String partitionName2 = "p2";
    private final TableInfo partitionTableInfo =
            TableInfo.of(
                    partitionedTablePath,
                    partitionTableId,
                    0,
                    DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                    DEFAULT_REMOTE_DATA_DIR,
                    100L,
                    100L);
    private List<TableMetadata> tableMetadataList;
    private List<PartitionMetadata> partitionMetadataList;
    private final List<BucketMetadata> initialBucketMetadata =
            Arrays.asList(
                    new BucketMetadata(0, 0, 0, Arrays.asList(0, 1, 2)),
                    new BucketMetadata(1, NO_LEADER, 0, Arrays.asList(1, 0, 2)),
                    new BucketMetadata(2, null, 0, Arrays.asList(2, 0, 1)));
    private final List<BucketMetadata> changedBucket1BucketMetadata =
            Collections.singletonList(new BucketMetadata(1, 1, 0, Arrays.asList(1, 0, 2)));
    private final List<BucketMetadata> afterChangeBucketMetadata =
            Arrays.asList(
                    new BucketMetadata(0, 0, 0, Arrays.asList(0, 1, 2)),
                    new BucketMetadata(1, 1, 0, Arrays.asList(1, 0, 2)),
                    new BucketMetadata(2, null, 0, Arrays.asList(2, 0, 1)));

    @Test
    void testPartitionTombstonesMergeAcrossBucketEpochs() {
        PartitionTombstone first = PartitionTombstone.EMPTY.withDeletedPartition(11);
        pushTombstone(partitionTableInfo, first);
        ServerMetadataSnapshot previous = serverMetadataCache.getSnapshot();
        pushTombstone(partitionTableInfo(partitionTableId, 1), null);
        pushTombstone(partitionTableInfo, PartitionTombstone.EMPTY.withDeletedPartition(12));
        assertThat(serverMetadataCache.getSnapshot().getBucketCountEpoch(partitionTableId))
                .hasValue(1);
        assertThat(cachedTombstone(partitionTableId)).isEqualTo(first.withDeletedPartition(12));
        assertThat(previous.getPartitionTombstones()).containsEntry(partitionTableId, first);
        pushTombstone(partitionTableInfo(partitionTableId + 1, 0), PartitionTombstone.EMPTY);
        assertThat(cachedTombstone(partitionTableId)).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testOlderMetadataPreservesCurrentGeneration(boolean fromProvider) {
        long replacementId = partitionTableId + 1;
        PartitionTombstone baseline = PartitionTombstone.EMPTY.withDeletedPartition(17);
        pushTombstone(partitionTableInfo(replacementId, 0), baseline);
        TableMetadata stale =
                new TableMetadata(partitionTableInfo, Collections.emptyList(), false, baseline);
        if (fromProvider) {
            serverMetadataCache.updateTableMetadata(
                    Collections.singletonList(stale), serverMetadataCache.getSnapshot());
        } else {
            updateMetadata(Collections.singletonList(stale), partitionMetadataList);
            assertPartitionsRemoved(partitionId1, partitionId2);
        }
        assertThat(serverMetadataCache.getTableId(partitionedTablePath)).hasValue(replacementId);
        assertThat(serverMetadataCache.getTablePath(replacementId)).hasValue(partitionedTablePath);
        assertThat(cachedTombstone(partitionTableId)).isNull();
        assertThat(cachedTombstone(replacementId)).isEqualTo(baseline);
    }

    private TableInfo partitionTableInfo(long id, long epoch) {
        return TableInfo.of(
                partitionedTablePath,
                id,
                0,
                DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                DEFAULT_REMOTE_DATA_DIR,
                100,
                100,
                epoch);
    }

    private void pushTombstone(TableInfo table, PartitionTombstone baseline) {
        pushTable(new TableMetadata(table, Collections.emptyList(), false, baseline));
    }

    private void pushTable(TableMetadata metadata) {
        updateMetadata(Collections.singletonList(metadata), Collections.emptyList());
    }

    private PartitionTombstone cachedTombstone(long id) {
        return serverMetadataCache.getSnapshot().getPartitionTombstones().get(id);
    }

    @BeforeEach
    public void setup() {
        metadataManager =
                new TestingMetadataManager(Arrays.asList(DATA1_TABLE_INFO, partitionTableInfo));
        serverMetadataCache = new TabletServerMetadataCache(metadataManager);
        coordinatorServer =
                new ServerInfo(
                        0,
                        null,
                        Endpoint.fromListenersString(
                                "CLIENT://localhost:99,INTERNAL://localhost:100"),
                        ServerType.COORDINATOR);
        aliveTableServers =
                new HashSet<>(
                        Arrays.asList(
                                new ServerInfo(
                                        0,
                                        "rack0",
                                        Endpoint.fromListenersString(
                                                "CLIENT://localhost:101, INTERNAL://localhost:102"),
                                        ServerType.TABLET_SERVER),
                                new ServerInfo(
                                        1,
                                        "rack1",
                                        Endpoint.fromListenersString("INTERNAL://localhost:103"),
                                        ServerType.TABLET_SERVER),
                                new ServerInfo(
                                        2,
                                        "rack2",
                                        Endpoint.fromListenersString("INTERNAL://localhost:104"),
                                        ServerType.TABLET_SERVER)));
        tableMetadataList =
                Arrays.asList(
                        new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata),
                        new TableMetadata(partitionTableInfo, Collections.emptyList()));

        partitionMetadataList =
                Arrays.asList(
                        new PartitionMetadata(
                                partitionTableId,
                                partitionName1,
                                partitionId1,
                                initialBucketMetadata,
                                initialBucketMetadata.size()),
                        new PartitionMetadata(
                                partitionTableId,
                                partitionName2,
                                partitionId2,
                                initialBucketMetadata,
                                initialBucketMetadata.size()));
    }

    @Test
    void testTableTopologyChanges() throws Exception {
        BlockingQueue<Tuple2<Set<TablePath>, Set<Long>>> changes = new LinkedBlockingQueue<>();
        serverMetadataCache.registerMetadataChangeListener(
                (paths, ids) -> changes.add(Tuple2.of(paths, ids)));

        updateMetadata(tableMetadataList, Collections.emptyList());
        Tuple2<Set<TablePath>, Set<Long>> created = changes.poll(10, TimeUnit.SECONDS);
        assertThat(created).isNotNull();
        assertThat(created.f0).containsExactlyInAnyOrder(DATA1_TABLE_PATH, partitionedTablePath);
        assertThat(created.f1).containsExactlyInAnyOrder(DATA1_TABLE_ID, partitionTableId);
        assertThatThrownBy(created.f0::clear).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(created.f1::clear).isInstanceOf(UnsupportedOperationException.class);
        Map<Long, TableTopologyMeta> original =
                serverMetadataCache.getSnapshot().getTableTopologyByTableId();
        assertThat(original.get(DATA1_TABLE_ID).isPartitioned()).isFalse();
        assertThat(original.get(partitionTableId).isPartitioned()).isTrue();
        assertThatThrownBy(original::clear).isInstanceOf(UnsupportedOperationException.class);

        TableInfo expanded =
                TableInfo.of(
                        partitionedTablePath,
                        partitionTableId,
                        0,
                        DATA1_PARTITIONED_TABLE_DESCRIPTOR.withBucketCount(6),
                        DEFAULT_REMOTE_DATA_DIR,
                        100L,
                        101L,
                        1L);
        pushTable(new TableMetadata(expanded, Collections.emptyList()));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);
        TableTopologyMeta topology =
                serverMetadataCache.getSnapshot().getTableTopologyByTableId().get(partitionTableId);
        assertThat(topology.getNumBuckets()).isEqualTo(6);
        assertThat(topology.getBucketCountEpoch()).isEqualTo(1L);
        assertThat(original.get(partitionTableId).getNumBuckets()).isEqualTo(3);
        assertThat(original.get(partitionTableId).getBucketCountEpoch()).isZero();

        // The next event must be the recreation, even after a replay, stale epoch and leader
        // change.
        pushTable(new TableMetadata(expanded, Collections.emptyList()));
        pushTable(tableMetadataList.get(1));
        pushTable(new TableMetadata(DATA1_TABLE_INFO, changedBucket1BucketMetadata));
        long replacementId = partitionTableId + 1;
        TableInfo replacement = partitionTableInfo(replacementId, 0);
        pushTable(new TableMetadata(replacement, Collections.emptyList()));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId, replacementId);
        assertThat(serverMetadataCache.getSnapshot().getTableTopologyByTableId())
                .containsOnlyKeys(DATA1_TABLE_ID, replacementId);

        pushTable(new TableMetadata(partitionTableInfo, Collections.emptyList(), true));
        pushTable(new TableMetadata(replacement, Collections.emptyList(), true));
        assertTopologyChange(changes, partitionedTablePath, replacementId);
        assertThat(serverMetadataCache.getSnapshot().getTableTopologyByTableId())
                .containsOnlyKeys(DATA1_TABLE_ID);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartitionTopologyChanges(boolean deleteById) throws Exception {
        pushTable(tableMetadataList.get(1));
        BlockingQueue<Tuple2<Set<TablePath>, Set<Long>>> changes = new LinkedBlockingQueue<>();
        serverMetadataCache.registerMetadataChangeListener(
                (paths, ids) -> changes.add(Tuple2.of(paths, ids)));
        updateMetadata(Collections.emptyList(), partitionMetadataList);
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);

        PartitionMetadata deletion =
                new PartitionMetadata(
                        partitionTableId,
                        deleteById ? DELETED_PARTITION_NAME : partitionName1,
                        deleteById ? partitionId1 : DELETED_PARTITION_ID,
                        Collections.emptyList(),
                        null);
        updateMetadata(Collections.emptyList(), Collections.singletonList(deletion));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);

        updateMetadata(Collections.emptyList(), Collections.singletonList(deletion));
        updateMetadata(
                Collections.emptyList(), Collections.singletonList(partitionMetadataList.get(1)));
        pushTable(tableMetadataList.get(0));
        assertTopologyChange(changes, DATA1_TABLE_PATH, DATA1_TABLE_ID);
    }

    private static void assertTopologyChange(
            BlockingQueue<Tuple2<Set<TablePath>, Set<Long>>> changes,
            TablePath path,
            Long... tableIds)
            throws InterruptedException {
        Tuple2<Set<TablePath>, Set<Long>> change = changes.poll(10, TimeUnit.SECONDS);
        assertThat(change).isNotNull();
        assertThat(change.f0).containsExactly(path);
        assertThat(change.f1).containsExactlyInAnyOrder(tableIds);
    }

    @Test
    void testCacheAsideTopologyChangesPrecedeCoordinatorUpdates() throws Exception {
        BlockingQueue<Tuple2<Set<TablePath>, Set<Long>>> changes = new LinkedBlockingQueue<>();
        serverMetadataCache.registerMetadataChangeListener(
                (paths, ids) -> changes.add(Tuple2.of(paths, ids)));
        serverMetadataCache.updateTableMetadata(tableMetadataList.get(1));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);
        serverMetadataCache.updatePartitionMetadata(partitionMetadataList.get(0));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);
        updateMetadata(
                Collections.singletonList(tableMetadataList.get(1)),
                Collections.singletonList(partitionMetadataList.get(0)));
        pushTable(tableMetadataList.get(0));
        assertTopologyChange(changes, DATA1_TABLE_PATH, DATA1_TABLE_ID);

        PartitionMetadata expanded =
                new PartitionMetadata(
                        partitionTableId, partitionName1, partitionId1, Collections.emptyList(), 6);
        updateMetadata(Collections.emptyList(), Collections.singletonList(expanded));
        assertTopologyChange(changes, partitionedTablePath, partitionTableId);
    }

    @Test
    void testSlowAndFailingListenerDoesNotBlockMetadataUpdates() throws Exception {
        BlockingQueue<Set<Long>> received = new LinkedBlockingQueue<>();
        BlockingQueue<Set<Long>> slowListenerCalls = new LinkedBlockingQueue<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        MetadataChangeListener slowListener =
                (paths, ids) -> {
                    slowListenerCalls.add(ids);
                    release.join();
                    throw new IllegalStateException("Listener failed");
                };
        serverMetadataCache.registerMetadataChangeListener(slowListener);
        serverMetadataCache.registerMetadataChangeListener((paths, ids) -> received.add(ids));
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try {
            writer.submit(() -> pushTable(tableMetadataList.get(0))).get(10, TimeUnit.SECONDS);
            assertThat(slowListenerCalls.poll(10, TimeUnit.SECONDS))
                    .containsExactly(DATA1_TABLE_ID);
            writer.submit(
                            () -> {
                                serverMetadataCache.unregisterMetadataChangeListener(slowListener);
                                pushTable(tableMetadataList.get(1));
                            })
                    .get(10, TimeUnit.SECONDS);
            assertThat(serverMetadataCache.getTableId(partitionedTablePath))
                    .hasValue(partitionTableId);
        } finally {
            release.complete(null);
            writer.shutdownNow();
        }
        assertThat(received.poll(10, TimeUnit.SECONDS)).containsExactly(DATA1_TABLE_ID);
        assertThat(received.poll(10, TimeUnit.SECONDS)).containsExactly(partitionTableId);
        assertThat(slowListenerCalls).isEmpty();
    }

    @Test
    void testUpdateClusterMetadataRequest() {
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        tableMetadataList,
                        partitionMetadataList));
        assertThat(serverMetadataCache.getCoordinatorServer("CLIENT"))
                .isEqualTo(coordinatorServer.node("CLIENT"));
        assertThat(serverMetadataCache.getCoordinatorServer("INTERNAL"))
                .isEqualTo(coordinatorServer.node("INTERNAL"));
        assertThat(serverMetadataCache.isAliveTabletServer(0)).isTrue();
        assertThat(serverMetadataCache.getAllAliveTabletServers("CLIENT").size()).isEqualTo(1);
        assertThat(serverMetadataCache.getAllAliveTabletServers("INTERNAL").size()).isEqualTo(3);
        assertThat(serverMetadataCache.getAliveTabletServerInfos())
                .containsExactlyInAnyOrder(
                        new TabletServerInfo(0, "rack0"),
                        new TabletServerInfo(1, "rack1"),
                        new TabletServerInfo(2, "rack2"));

        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID).get())
                .isEqualTo(DATA1_TABLE_PATH);
        assertThat(serverMetadataCache.getTablePath(partitionTableId).get())
                .isEqualTo(TablePath.of("test_db_1", "test_partition_table_1"));

        assertTableMetadataEquals(DATA1_TABLE_ID, DATA1_TABLE_INFO, initialBucketMetadata);

        assertPartitionMetadataEquals(
                partitionId1,
                partitionTableId,
                partitionId1,
                partitionName1,
                initialBucketMetadata);
        assertPartitionMetadataEquals(
                partitionId2,
                partitionTableId,
                partitionId2,
                partitionName2,
                initialBucketMetadata);

        ServerMetadataSnapshot original = serverMetadataCache.getSnapshot();
        // test partial update bucket info as setting NO_LEADER to 1 for bucketId = 1
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                new TableMetadata(DATA1_TABLE_INFO, changedBucket1BucketMetadata)),
                        Collections.singletonList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName1,
                                        partitionId1,
                                        changedBucket1BucketMetadata,
                                        null))));
        assertTableMetadataEquals(DATA1_TABLE_ID, DATA1_TABLE_INFO, afterChangeBucketMetadata);

        assertPartitionMetadataEquals(
                partitionId1,
                partitionTableId,
                partitionId1,
                partitionName1,
                afterChangeBucketMetadata);
        assertPartitionMetadataEquals(
                partitionId2,
                partitionTableId,
                partitionId2,
                partitionName2,
                initialBucketMetadata);

        assertThat(original.getBucketMetadataForTable(DATA1_TABLE_ID).values())
                .containsExactlyInAnyOrderElementsOf(initialBucketMetadata);
        assertThat(original.getBucketMetadataForPartition(partitionId1).values())
                .containsExactlyInAnyOrderElementsOf(initialBucketMetadata);
        assertThatThrownBy(() -> original.getBucketMetadataForTable(DATA1_TABLE_ID).clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> original.getBucketMetadataForPartition(partitionId1).clear())
                .isInstanceOf(UnsupportedOperationException.class);

        // test delete one table.
        Set<Long> deletedTableIds =
                serverMetadataCache.updateClusterMetadata(
                        new ClusterMetadata(
                                coordinatorServer,
                                aliveTableServers,
                                Collections.singletonList(
                                        new TableMetadata(
                                                TableInfo.of(
                                                        DATA1_TABLE_PATH,
                                                        DELETED_TABLE_ID, // mark this table as
                                                        // deletion.
                                                        1,
                                                        DATA1_TABLE_DESCRIPTOR,
                                                        DEFAULT_REMOTE_DATA_DIR,
                                                        System.currentTimeMillis(),
                                                        System.currentTimeMillis()),
                                                changedBucket1BucketMetadata)),
                                Collections.emptyList()));
        assertThat(deletedTableIds).containsExactly(DATA1_TABLE_ID);
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID)).isEmpty();

        // test delete one partition.
        deletedTableIds =
                serverMetadataCache.updateClusterMetadata(
                        new ClusterMetadata(
                                coordinatorServer,
                                aliveTableServers,
                                Collections.emptyList(),
                                Collections.singletonList(
                                        new PartitionMetadata(
                                                partitionTableId,
                                                partitionName1,
                                                DELETED_PARTITION_ID, // mark this partition as
                                                // deletion.
                                                Collections.emptyList(),
                                                null))));
        assertThat(deletedTableIds).isEmpty();
        assertThat(serverMetadataCache.getPhysicalTablePath(partitionId1)).isEmpty();
        assertPartitionMetadataEquals(
                partitionId2,
                partitionTableId,
                partitionId2,
                partitionName2,
                initialBucketMetadata);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 3})
    void testInvalidBucketIdsAreCacheMisses(int invalidBucketId) {
        List<BucketMetadata> buckets = bucketMetadata(3);
        buckets.set(2, new BucketMetadata(invalidBucketId, 0, 0, Arrays.asList(0, 1, 2)));
        serverMetadataCache.updateTableMetadata(new TableMetadata(DATA1_TABLE_INFO, buckets));
        assertThat(serverMetadataCache.getTableMetadata(DATA1_TABLE_PATH)).isEmpty();

        serverMetadataCache.updateTableMetadata(
                new TableMetadata(partitionTableInfo, Collections.emptyList()));
        serverMetadataCache.updatePartitionMetadata(
                new PartitionMetadata(partitionTableId, partitionName1, partitionId1, buckets, 3));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .isEmpty();
    }

    @Test
    void testPartitionUsesItsOwnBucketCount() {
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(partitionTableInfo, Collections.emptyList()));
        serverMetadataCache.updatePartitionMetadata(
                new PartitionMetadata(
                        partitionTableId, partitionName1, partitionId1, bucketMetadata(1), 1));
        assertThat(serverMetadataCache.getTableMetadata(partitionedTablePath))
                .hasValueSatisfying(
                        metadata -> assertThat(metadata.getBucketMetadataList()).isEmpty());
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .hasValueSatisfying(
                        metadata -> {
                            assertThat(metadata.getBucketCount()).isEqualTo(1);
                            assertThat(metadata.getBucketMetadataList()).hasSize(1);
                        });
    }

    @Test
    void testPartitionWithoutExplicitBucketCountIsCacheMiss() {
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(partitionTableInfo, Collections.emptyList()));
        serverMetadataCache.updatePartitionMetadata(
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        partitionId1,
                        initialBucketMetadata,
                        null));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .isEmpty();
    }

    @Test
    void testContainsTableBucket() {
        tableMetadataList =
                Collections.singletonList(
                        new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata));
        long otherPartitionTableId = partitionTableId + 1;
        partitionMetadataList =
                Arrays.asList(
                        new PartitionMetadata(
                                partitionTableId,
                                partitionName1,
                                partitionId1,
                                initialBucketMetadata,
                                null),
                        new PartitionMetadata(
                                otherPartitionTableId,
                                partitionName1,
                                partitionId2,
                                initialBucketMetadata,
                                null));
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        tableMetadataList,
                        partitionMetadataList));

        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(
                                        DATA1_TABLE_INFO.getTableId(),
                                        initialBucketMetadata.get(0).getBucketId())))
                .isTrue();
        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(
                                        DATA1_TABLE_INFO.getTableId(),
                                        1L,
                                        initialBucketMetadata.get(0).getBucketId())))
                .isFalse();
        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(DATA1_TABLE_INFO.getTableId(), Integer.MAX_VALUE)))
                .isFalse();

        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(
                                        partitionTableId,
                                        partitionId1,
                                        initialBucketMetadata.get(0).getBucketId())))
                .isTrue();
        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(
                                        partitionTableId,
                                        initialBucketMetadata.get(0).getBucketId())))
                .isFalse();
        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(partitionTableId, partitionId1, Integer.MAX_VALUE)))
                .isFalse();
        assertThat(
                        serverMetadataCache.contains(
                                new TableBucket(
                                        otherPartitionTableId,
                                        partitionId2,
                                        initialBucketMetadata.get(0).getBucketId())))
                .isTrue();
    }

    private void assertTableMetadataEquals(
            long tableId,
            TableInfo expectedTableInfo,
            List<BucketMetadata> expectedBucketMetadataList) {
        TablePath tablePath = serverMetadataCache.getTablePath(tableId).get();
        TableMetadata tableMetadata = serverMetadataCache.getTableMetadata(tablePath).get();
        assertThat(tableMetadata.getTableInfo()).isEqualTo(expectedTableInfo);
        assertThat(tableMetadata.getBucketMetadataList())
                .hasSameElementsAs(expectedBucketMetadataList);
    }

    @Test
    void testPartitionBucketCountRemovedOnDelete() {
        // Seed both partitions with explicit per-partition bucket counts.
        int explicitBucketCount = 8;
        List<BucketMetadata> buckets = bucketMetadata(explicitBucketCount);
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        tableMetadataList,
                        Arrays.asList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName1,
                                        partitionId1,
                                        buckets,
                                        explicitBucketCount),
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName2,
                                        partitionId2,
                                        buckets,
                                        explicitBucketCount))));
        assertThat(
                        serverMetadataCache
                                .getPartitionMetadata(
                                        PhysicalTablePath.of(partitionedTablePath, partitionName1))
                                .get()
                                .getBucketCount())
                .isEqualTo(explicitBucketCount);

        // Delete partition1 via DELETED_PARTITION_ID (partitionId marks deletion).
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.emptyList(),
                        Collections.singletonList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName1,
                                        DELETED_PARTITION_ID,
                                        Collections.emptyList(),
                                        null))));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .isEmpty();

        // Re-adding without a count must not reuse the deleted partition's count.
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.emptyList(),
                        Collections.singletonList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName1,
                                        partitionId1,
                                        initialBucketMetadata,
                                        null))));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .isEmpty();
        assertThat(
                        serverMetadataCache
                                .getSnapshot()
                                .getPartitionBucketCount(
                                        new TablePartition(partitionTableId, partitionId1)))
                .isNull();

        // Delete partition2 via DELETED_PARTITION_NAME (partitionName marks deletion).
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.emptyList(),
                        Collections.singletonList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        DELETED_PARTITION_NAME,
                                        partitionId2,
                                        Collections.emptyList(),
                                        null))));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName2)))
                .isEmpty();

        // The name-based deletion must also discard the partition's count.
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.emptyList(),
                        Collections.singletonList(
                                new PartitionMetadata(
                                        partitionTableId,
                                        partitionName2,
                                        partitionId2,
                                        initialBucketMetadata,
                                        null))));
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName2)))
                .isEmpty();
        assertThat(
                        serverMetadataCache
                                .getSnapshot()
                                .getPartitionBucketCount(
                                        new TablePartition(partitionTableId, partitionId2)))
                .isNull();
    }

    @Test
    void testUpdatePartitionMetadataPropagatesExplicitBucketCount() {
        // Seed table metadata: updatePartitionMetadata bails out if the tableId is unknown.
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        tableMetadataList,
                        Collections.emptyList()));

        // Route via the single-partition updatePartitionMetadata path (distinct from
        // updateClusterMetadata). The explicit bucketCount must be applied to the cache.
        int explicitBucketCount = 8;
        serverMetadataCache.updatePartitionMetadata(
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        partitionId1,
                        bucketMetadata(explicitBucketCount),
                        explicitBucketCount));
        assertThat(
                        serverMetadataCache
                                .getPartitionMetadata(
                                        PhysicalTablePath.of(partitionedTablePath, partitionName1))
                                .get()
                                .getBucketCount())
                .isEqualTo(explicitBucketCount);
    }

    private void assertPartitionMetadataEquals(
            long partitionId,
            long expectedTableId,
            long expectedPartitionId,
            String expectedPartitionName,
            List<BucketMetadata> expectedBucketMetadataList) {
        String actualPartitionName =
                serverMetadataCache.getPhysicalTablePath(partitionId).get().getPartitionName();
        assertThat(actualPartitionName).isEqualTo(expectedPartitionName);
        PartitionMetadata partitionMetadata =
                serverMetadataCache
                        .getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, actualPartitionName))
                        .get();
        assertThat(partitionMetadata.getTableId()).isEqualTo(expectedTableId);
        assertThat(partitionMetadata.getPartitionId()).isEqualTo(expectedPartitionId);
        assertThat(partitionMetadata.getPartitionName()).isEqualTo(actualPartitionName);
        assertThat(partitionMetadata.getBucketMetadataList())
                .hasSameElementsAs(expectedBucketMetadataList);
    }

    // Tests merged from TabletServerMetadataCacheExtendedTest - specific metadata operations

    @Test
    void testUpdateTableMetadata() {
        // Given: a table metadata using existing test data
        TableMetadata tableMetadata = new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata);

        // When: update table metadata
        serverMetadataCache.updateTableMetadata(tableMetadata);

        // Then: verify the table metadata is cached correctly
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID)).isPresent();
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID).get())
                .isEqualTo(DATA1_TABLE_PATH);

        TableMetadata cachedMetadata = serverMetadataCache.getTableMetadata(DATA1_TABLE_PATH).get();
        assertThat(cachedMetadata).isNotNull();
        assertThat(cachedMetadata.getTableInfo()).isEqualTo(DATA1_TABLE_INFO);
        assertThat(cachedMetadata.getBucketMetadataList()).hasSameElementsAs(initialBucketMetadata);
    }

    @Test
    void testGetCachedBucketMetadata() {
        assertThat(serverMetadataCache.getCachedBucketMetadata(DATA1_TABLE_PATH, 0)).isEmpty();

        serverMetadataCache.updateTableMetadata(
                new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata));

        assertThat(serverMetadataCache.getCachedBucketMetadata(DATA1_TABLE_PATH, 0))
                .contains(initialBucketMetadata.get(0));
        assertThat(serverMetadataCache.getCachedBucketMetadata(DATA1_TABLE_PATH, 1))
                .contains(initialBucketMetadata.get(1));
        assertThat(serverMetadataCache.getCachedBucketMetadata(DATA1_TABLE_PATH, 3)).isEmpty();
        assertThat(
                        serverMetadataCache.getCachedBucketMetadata(
                                TablePath.of("unknown_db", "unknown_table"), 0))
                .isEmpty();
    }

    @Test
    void testGetTableMetadataIgnoresStaleTableIdOfRecreatedTable() {
        // Given: the cache still maps the path to a dropped table with two buckets, while ZK
        // already holds a re-created table with a new id under the same path
        TableInfo recreatedTableInfo =
                TableInfo.of(
                        DATA1_TABLE_PATH,
                        DATA1_TABLE_ID + 1,
                        0,
                        DATA1_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        100L,
                        100L);
        serverMetadataCache =
                new TabletServerMetadataCache(
                        new TestingMetadataManager(Collections.singletonList(recreatedTableInfo)));
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata));

        // Then: the new table info must not be served with the dropped table's buckets
        assertThat(serverMetadataCache.getTableMetadata(DATA1_TABLE_PATH)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionCacheHitsDoNotReadZk(boolean partialFirstPartition) {
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(partitionTableInfo, Collections.emptyList()));
        serverMetadataCache.updatePartitionMetadata(
                Arrays.asList(
                        new PartitionMetadata(
                                partitionTableId,
                                partitionName1,
                                partitionId1,
                                partialFirstPartition
                                        ? Collections.singletonList(initialBucketMetadata.get(0))
                                        : initialBucketMetadata,
                                initialBucketMetadata.size()),
                        partitionMetadataList.get(1)),
                serverMetadataCache.getSnapshot());
        PhysicalTablePath partitionPath1 =
                PhysicalTablePath.of(partitionedTablePath, partitionName1);
        PhysicalTablePath partitionPath2 =
                PhysicalTablePath.of(partitionedTablePath, partitionName2);

        Map<PhysicalTablePath, PartitionMetadata> partitions =
                serverMetadataCache.getPartitionsMetadata(
                        Arrays.asList(partitionPath1, partitionPath2));
        if (partialFirstPartition) {
            assertThat(partitions).containsOnlyKeys(partitionPath2);
        } else {
            assertThat(partitions).containsOnlyKeys(partitionPath1, partitionPath2);
        }
        assertThat(partitions.get(partitionPath2).getPartitionId()).isEqualTo(partitionId2);
        assertThat(serverMetadataCache.getPartitionMetadata(partitionPath2)).isPresent();
        assertThat(metadataManager.partitionRegistrationReads).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDroppedTableRemovesPartitions(boolean byTableId) {
        updateMetadata(tableMetadataList, partitionMetadataList);
        pushTombstone(partitionTableInfo, PartitionTombstone.EMPTY);
        ServerMetadataSnapshot beforeDrop = serverMetadataCache.getSnapshot();
        TablePath deletedTablePath =
                TablePath.of(
                        DELETED_TABLE_PATH.getDatabaseName(), DELETED_TABLE_PATH.getTableName());
        TableMetadata tombstone =
                new TableMetadata(
                        TableInfo.of(
                                byTableId ? deletedTablePath : partitionedTablePath,
                                byTableId ? partitionTableId : DELETED_TABLE_ID,
                                0,
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                                DEFAULT_REMOTE_DATA_DIR,
                                -1L,
                                -1L),
                        Collections.emptyList());

        updateMetadata(Collections.singletonList(tombstone), Collections.emptyList());

        PartitionTombstone bitmap = PartitionTombstone.EMPTY.withDeletedPartition(partitionId1);
        TableMetadata late =
                new TableMetadata(partitionTableInfo, Collections.emptyList(), false, bitmap);
        updateMetadata(
                Collections.singletonList(late),
                Collections.singletonList(
                        new PartitionMetadata(
                                partitionTableId,
                                DELETED_PARTITION_NAME,
                                partitionId1,
                                Collections.emptyList(),
                                null)));
        pushTable(late);
        serverMetadataCache.updateTableMetadata(tableMetadataList.get(1));
        updateMetadata(Collections.emptyList(), partitionMetadataList);
        assertThat(
                        serverMetadataCache
                                .getMetadataView("CLIENT", path -> true)
                                .getTable(partitionTableId))
                .isEmpty();
        assertThat(serverMetadataCache.getTableId(partitionedTablePath)).isEmpty();
        assertThat(serverMetadataCache.getTablePath(partitionTableId)).isEmpty();
        assertPartitionsRemoved(partitionId1, partitionId2);
        assertThat(serverMetadataCache.getSnapshot().getPartitionBucketCounts()).isEmpty();
        assertThat(serverMetadataCache.getTableId(DATA1_TABLE_PATH)).hasValue(DATA1_TABLE_ID);
        assertThat(beforeDrop.getPartitionIdByPath()).hasSize(2);
        assertThat(cachedTombstone(partitionTableId)).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDelayedDeletionDoesNotRemoveRecreatedTable(boolean sameBatch) {
        updateMetadata(tableMetadataList, partitionMetadataList);
        long newId = partitionTableId + 1;
        TableMetadata replacement =
                new TableMetadata(
                        TableInfo.of(
                                partitionedTablePath,
                                newId,
                                0,
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                                DEFAULT_REMOTE_DATA_DIR,
                                100L,
                                100L),
                        Collections.emptyList(),
                        false,
                        PartitionTombstone.EMPTY);
        TableMetadata deletion =
                new TableMetadata(
                        TableInfo.of(
                                partitionedTablePath,
                                partitionTableId,
                                0,
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                                DEFAULT_REMOTE_DATA_DIR,
                                -1L,
                                -1L),
                        Collections.emptyList(),
                        true);
        long newPartitionId = partitionId1 + 100;
        PartitionMetadata newPartition =
                new PartitionMetadata(
                        newId,
                        partitionName1,
                        newPartitionId,
                        initialBucketMetadata,
                        initialBucketMetadata.size());

        if (!sameBatch) {
            updateMetadata(
                    Collections.singletonList(replacement),
                    Collections.singletonList(newPartition));
        }
        ClusterMetadata update =
                getUpdateMetadataRequestData(
                        makeUpdateMetadataRequest(
                                coordinatorServer,
                                0,
                                aliveTableServers,
                                sameBatch
                                        ? Arrays.asList(replacement, deletion)
                                        : Collections.singletonList(deletion),
                                sameBatch
                                        ? Collections.singletonList(newPartition)
                                        : Collections.emptyList()));
        assertThat(serverMetadataCache.updateClusterMetadata(update))
                .containsExactly(partitionTableId);

        assertThat(serverMetadataCache.getTableId(partitionedTablePath)).hasValue(newId);
        assertThat(cachedTombstone(newId)).isEqualTo(PartitionTombstone.EMPTY);
        assertPartitionsRemoved(partitionId1, partitionId2);
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .map(PartitionMetadata::getPartitionId)
                .hasValue(newPartitionId);
        assertThat(serverMetadataCache.contains(new TableBucket(newId, newPartitionId, 0)))
                .isTrue();
    }

    @ParameterizedTest
    @CsvSource({"true, true", "false, true", "true, false", "false, false"})
    void testTableUpdateInvalidatesPartitionsOnlyWhenTableIdChanges(
            boolean refillFromZk, boolean changeTableId) {
        updateMetadata(tableMetadataList, partitionMetadataList);
        TablePath otherTablePath = TablePath.of("test_db_1", "test_partition_table_2");
        long otherTableId = partitionTableId + 2;
        PartitionMetadata otherPartition =
                new PartitionMetadata(
                        otherTableId,
                        partitionName1,
                        partitionId1 + 200,
                        initialBucketMetadata,
                        initialBucketMetadata.size());
        updateMetadata(
                Collections.singletonList(
                        new TableMetadata(
                                TableInfo.of(
                                        otherTablePath,
                                        otherTableId,
                                        0,
                                        DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                                        DEFAULT_REMOTE_DATA_DIR,
                                        100L,
                                        100L),
                                Collections.emptyList())),
                Collections.singletonList(otherPartition));
        List<PhysicalTablePath> partitionPaths =
                Arrays.asList(
                        PhysicalTablePath.of(partitionedTablePath, partitionName1),
                        PhysicalTablePath.of(partitionedTablePath, partitionName2));
        ServerMetadataSnapshot beforeUpdate = serverMetadataCache.getSnapshot();
        long updatedTableId = changeTableId ? partitionTableId + 1 : partitionTableId;
        TableMetadata updatedTable =
                new TableMetadata(
                        TableInfo.of(
                                partitionedTablePath,
                                updatedTableId,
                                0,
                                DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                                DEFAULT_REMOTE_DATA_DIR,
                                100L,
                                100L),
                        Collections.emptyList());
        List<PartitionMetadata> newPartitions =
                changeTableId && !refillFromZk
                        ? Collections.singletonList(
                                new PartitionMetadata(
                                        updatedTableId,
                                        partitionName1,
                                        partitionId1 + 100,
                                        afterChangeBucketMetadata,
                                        afterChangeBucketMetadata.size()))
                        : Collections.emptyList();

        if (refillFromZk) {
            serverMetadataCache.updateTableMetadata(
                    Collections.singletonList(updatedTable), beforeUpdate);
        } else {
            updateMetadata(Collections.singletonList(updatedTable), newPartitions);
        }

        assertThat(serverMetadataCache.getTableId(partitionedTablePath)).hasValue(updatedTableId);
        if (changeTableId) {
            assertThat(serverMetadataCache.getTablePath(partitionTableId)).isEmpty();
            assertPartitionsRemoved(partitionId1, partitionId2);
        }
        assertThat(serverMetadataCache.getPartitionsMetadata(partitionPaths).values())
                .usingRecursiveFieldByFieldElementComparator()
                .containsExactlyInAnyOrderElementsOf(
                        changeTableId ? newPartitions : partitionMetadataList);
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(otherTablePath, partitionName1)))
                .hasValueSatisfying(
                        partition ->
                                assertThat(partition)
                                        .usingRecursiveComparison()
                                        .isEqualTo(otherPartition));
        assertThat(serverMetadataCache.getTableId(DATA1_TABLE_PATH)).hasValue(DATA1_TABLE_ID);
        assertThat(beforeUpdate.getTableId(partitionedTablePath)).hasValue(partitionTableId);
        assertThat(beforeUpdate.getPartitionIdByPath().values())
                .containsExactlyInAnyOrder(
                        partitionId1, partitionId2, otherPartition.getPartitionId());
        assertThat(beforeUpdate.getBucketMetadataForPartition(partitionId1).values())
                .containsExactlyInAnyOrderElementsOf(initialBucketMetadata);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false"})
    void testDelayedPartitionUpdateCannotUndoReplacement(boolean refillFromZk, boolean sameBatch) {
        updateMetadata(tableMetadataList, partitionMetadataList);
        long replacementId = partitionId1 + 100;
        PartitionMetadata replacement =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        replacementId,
                        initialBucketMetadata,
                        initialBucketMetadata.size());
        PartitionMetadata stale = partitionMetadataList.get(0);
        if (sameBatch) {
            updateMetadata(Collections.emptyList(), Arrays.asList(replacement, stale));
        } else {
            updateMetadata(Collections.emptyList(), Collections.singletonList(replacement));
            if (refillFromZk) {
                serverMetadataCache.updatePartitionMetadata(
                        Collections.singletonList(stale), serverMetadataCache.getSnapshot());
            } else {
                updateMetadata(Collections.emptyList(), Collections.singletonList(stale));
            }
        }
        assertPartitionsRemoved(partitionId1);
        updateMetadata(
                Collections.emptyList(),
                Collections.singletonList(
                        new PartitionMetadata(
                                partitionTableId,
                                DELETED_PARTITION_NAME,
                                partitionId1,
                                Collections.emptyList(),
                                null)));
        assertPartitionMetadataEquals(
                replacementId,
                partitionTableId,
                replacementId,
                partitionName1,
                initialBucketMetadata);

        PartitionMetadata leaderChange =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        replacementId,
                        afterChangeBucketMetadata,
                        afterChangeBucketMetadata.size());
        if (refillFromZk) {
            serverMetadataCache.updatePartitionMetadata(
                    Collections.singletonList(leaderChange), serverMetadataCache.getSnapshot());
        } else {
            updateMetadata(Collections.emptyList(), Collections.singletonList(leaderChange));
        }
        assertPartitionMetadataEquals(
                replacementId,
                partitionTableId,
                replacementId,
                partitionName1,
                afterChangeBucketMetadata);
    }

    @ParameterizedTest
    @CsvSource({
        "true, false, false",
        "true, false, true",
        "false, false, false",
        "false, false, true",
        "true, true, false",
        "true, true, true",
        "false, true, false",
        "false, true, true"
    })
    void testReplacedPartitionRemovesOldBuckets(
            boolean refillFromZk, boolean deleteOldPartition, boolean recreateParent) {
        updateMetadata(tableMetadataList, partitionMetadataList);
        long replacementPartitionId = partitionId1 + 100;
        PartitionMetadata replacement =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        replacementPartitionId,
                        initialBucketMetadata,
                        initialBucketMetadata.size());

        PartitionMetadata deletion =
                new PartitionMetadata(
                        partitionTableId,
                        DELETED_PARTITION_NAME,
                        partitionId1,
                        Collections.emptyList(),
                        null);
        if (refillFromZk) {
            serverMetadataCache.updatePartitionMetadata(
                    Collections.singletonList(replacement), serverMetadataCache.getSnapshot());
            if (deleteOldPartition) {
                updateMetadata(Collections.emptyList(), Collections.singletonList(deletion));
            }
        } else {
            updateMetadata(
                    Collections.emptyList(),
                    deleteOldPartition
                            ? Arrays.asList(replacement, deletion)
                            : Collections.singletonList(replacement));
        }

        assertPartitionsRemoved(partitionId1);
        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .map(PartitionMetadata::getPartitionId)
                .hasValue(replacementPartitionId);
        assertThat(serverMetadataCache.getSnapshot().getPartitionBucketCounts())
                .containsOnlyKeys(
                        new TablePartition(partitionTableId, replacementPartitionId),
                        new TablePartition(partitionTableId, partitionId2));

        TableInfo parent =
                TableInfo.of(
                        recreateParent ? partitionedTablePath : DELETED_TABLE_PATH,
                        recreateParent ? partitionTableId + 1 : partitionTableId,
                        0,
                        DATA1_PARTITIONED_TABLE_DESCRIPTOR,
                        DEFAULT_REMOTE_DATA_DIR,
                        100L,
                        100L);
        updateMetadata(
                Collections.singletonList(new TableMetadata(parent, Collections.emptyList())),
                Collections.emptyList());
        assertPartitionsRemoved(partitionId1, partitionId2, replacementPartitionId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStaleCacheAsideLoadCannotUndoPartitionUpdate(boolean replacePartition) {
        updateMetadata(tableMetadataList, Collections.emptyList());
        long updatedPartitionId = replacePartition ? partitionId1 + 100 : partitionId1;
        PartitionMetadata updatedPartition =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName1,
                        updatedPartitionId,
                        afterChangeBucketMetadata,
                        afterChangeBucketMetadata.size());
        loadPartitionMetadata(
                () ->
                        updateMetadata(
                                Collections.emptyList(),
                                Collections.singletonList(updatedPartition)));

        assertThat(
                        serverMetadataCache.getPartitionMetadata(
                                PhysicalTablePath.of(partitionedTablePath, partitionName1)))
                .hasValueSatisfying(
                        partition -> {
                            assertThat(partition.getPartitionId()).isEqualTo(updatedPartitionId);
                            assertThat(partition.getBucketMetadataList())
                                    .containsExactlyInAnyOrderElementsOf(afterChangeBucketMetadata);
                        });
        assertThat(serverMetadataCache.getSnapshot().getPartitionBucketCounts())
                .containsOnlyKeys(new TablePartition(partitionTableId, updatedPartitionId));
    }

    @Test
    void testStaleCacheAsideLoadCannotRestoreDroppedPartition() {
        updateMetadata(tableMetadataList, partitionMetadataList);
        loadPartitionMetadata(
                () ->
                        updateMetadata(
                                Collections.emptyList(),
                                Collections.singletonList(
                                        new PartitionMetadata(
                                                partitionTableId,
                                                partitionName1,
                                                DELETED_PARTITION_ID,
                                                Collections.emptyList(),
                                                null))));

        assertPartitionsRemoved(partitionId1);
        assertThat(serverMetadataCache.getSnapshot().getPartitionBucketCounts())
                .containsOnlyKeys(new TablePartition(partitionTableId, partitionId2));
    }

    private void updateMetadata(List<TableMetadata> tables, List<PartitionMetadata> partitions) {
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(coordinatorServer, aliveTableServers, tables, partitions));
    }

    @Test
    void testIndexBucketEpochIndependentOfOwnerBucketCountEpoch() {
        long indexId = partitionTableId + 1;
        publishIndex(
                new TableMetadata.IndexMetadata(
                        indexId, "by_key", 3, initialBucketMetadata, false));
        pushTombstone(partitionTableInfo(partitionTableId, 1), null);
        List<Integer> replicas = Arrays.asList(0, 1, 2);
        BucketMetadata newer = new BucketMetadata(1, 1, 2, replicas, replicas, 2);
        BucketMetadata older = new BucketMetadata(1, 0, 1, replicas, replicas, 1);
        publishIndex(
                new TableMetadata.IndexMetadata(
                        indexId, null, null, Collections.singletonList(newer), false));
        publishIndex(
                new TableMetadata.IndexMetadata(
                        indexId, null, null, Collections.singletonList(older), false));
        ServerMetadataSnapshot snapshot = serverMetadataCache.getSnapshot();
        assertThat(snapshot.getBucketCountEpoch(partitionTableId)).hasValue(1);
        assertThat(snapshot.getBucketMetadataForTable(indexId)).containsEntry(1, newer);
        assertThat(snapshot.getIndexes().get(indexId).getIndexName()).isEqualTo("by_key");
        assertThat(snapshot.getIndexes().get(indexId).getBucketCount()).isEqualTo(3);
    }

    private TableInfo indexedTable() {
        TablePath path = TablePath.of("db", "indexed");
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("v", DataTypes.INT())
                                        .primaryKey("id")
                                        .index("by_v", "v")
                                        .build())
                        .distributedBy(3)
                        .build();
        TableInfo owner =
                TableInfo.of(path, 100L, 0, descriptor, DEFAULT_REMOTE_DATA_DIR, 100L, 100L);
        metadataManager.tableInfoMap.put(path, owner);
        return owner;
    }

    @Test
    void testRecreatedIndexRemainsReadable() {
        TableInfo owner = indexedTable();
        serverMetadataCache.updateTableMetadata(new TableMetadata(owner, initialBucketMetadata));
        TableMetadata.IndexMetadata old =
                new TableMetadata.IndexMetadata(101, "by_v", 3, initialBucketMetadata, false);
        publishIndex(owner, old);
        publishIndex(
                owner,
                new TableMetadata.IndexMetadata(102, "by_v", 3, initialBucketMetadata, false));
        publishIndex(owner, old);
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(
                        owner, initialBucketMetadata, false, null, Collections.singletonList(old)));
        assertThat(serverMetadataCache.getSnapshot().getBucketMetadataForTable(101L)).isEmpty();
        assertThat(
                        serverMetadataCache
                                .getTableMetadata(owner.getTablePath())
                                .get()
                                .getIndexMetadataList())
                .extracting(TableMetadata.IndexMetadata::getIndexTableId)
                .containsExactly(102L);
    }

    @Test
    void testIndexRefillAndDelayedBucketUpdate() {
        TableInfo owner = indexedTable();
        TablePath path = owner.getTablePath();
        serverMetadataCache.updateTableMetadata(new TableMetadata(owner, initialBucketMetadata));
        assertThat(serverMetadataCache.getTableMetadata(path)).isEmpty();
        BucketMetadata offline =
                new BucketMetadata(
                        0, NO_LEADER, 2, Arrays.asList(0, 1), Collections.emptyList(), 2);
        publishIndex(
                owner,
                new TableMetadata.IndexMetadata(
                        101, "by_v", 3, Collections.singletonList(offline), false));
        assertThat(serverMetadataCache.getTableMetadata(path)).isEmpty();
        BucketMetadata old =
                new BucketMetadata(0, 0, 1, Arrays.asList(0, 1), Collections.singletonList(0), 1);
        TableMetadata.IndexMetadata refill =
                new TableMetadata.IndexMetadata(
                        101,
                        "by_v",
                        3,
                        Arrays.asList(
                                old, initialBucketMetadata.get(1), initialBucketMetadata.get(2)),
                        false);
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(
                        owner,
                        initialBucketMetadata,
                        false,
                        null,
                        Collections.singletonList(refill)));
        publishIndex(
                owner,
                new TableMetadata.IndexMetadata(
                        101, null, null, Collections.singletonList(old), false));
        TableMetadata cached = serverMetadataCache.getTableMetadata(path).get();
        List<TableMetadata.IndexMetadata> indexes = cached.getIndexMetadataList();
        assertThat(indexes).hasSize(1);
        assertThat(indexes.get(0).getIndexTableId()).isEqualTo(101);
        assertThat(indexes.get(0).getBucketMetadataList()).hasSize(3).contains(offline);
        assertThat(
                        buildMetadataResponse(
                                        null,
                                        Collections.emptySet(),
                                        Collections.singletonList(cached),
                                        Collections.emptyList())
                                .getTableMetadataAt(0)
                                .getIndexMetadataAt(0)
                                .getBucketMetadatasList())
                .filteredOn(bucket -> bucket.getBucketId() == 0)
                .singleElement()
                .satisfies(bucket -> assertThat(bucket.getLeaderId()).isEqualTo(NO_LEADER));
        BucketMetadata recovered =
                new BucketMetadata(0, 0, 4, Arrays.asList(0, 1), Collections.singletonList(0), 4);
        publishIndex(
                owner,
                new TableMetadata.IndexMetadata(
                        101, null, null, Collections.singletonList(recovered), false));
        TableMetadata restored = serverMetadataCache.getTableMetadata(path).get();
        assertThat(restored.getIndexMetadataList().get(0).getBucketMetadataList())
                .hasSize(3)
                .contains(recovered);
    }

    @Test
    void testPhysicalIndexMetadataSurvivesLeaderUpdateButNotDeletion() {
        long indexId = partitionTableId + 1;
        TableMetadata.IndexMetadata initial =
                new TableMetadata.IndexMetadata(indexId, "by_key", 3, initialBucketMetadata, false);
        assertThat(serverMetadataCache.getSnapshot().getPartitionTombstones())
                .doesNotContainKey(partitionTableId);
        publishIndex(initial);
        publishIndex(
                new TableMetadata.IndexMetadata(
                        indexId, null, null, changedBucket1BucketMetadata, false));
        assertThat(serverMetadataCache.getSnapshot().getIndexes().get(indexId).getMainTableId())
                .isEqualTo(partitionTableId);
        assertThat(serverMetadataCache.getSnapshot().getBucketMetadataForTable(indexId))
                .containsEntry(0, initialBucketMetadata.get(0))
                .containsEntry(1, changedBucket1BucketMetadata.get(0));
        assertThat(serverMetadataCache.getSnapshot().getTableId(partitionedTablePath))
                .hasValue(partitionTableId);
        assertThat(serverMetadataCache.getSnapshot().getTablePath(indexId))
                .contains(partitionedTablePath);
        publishIndex(
                new TableMetadata.IndexMetadata(
                        indexId, null, null, Collections.emptyList(), true));
        publishIndex(initial);
        assertThat(serverMetadataCache.getTablePath(indexId)).isEmpty();
        assertThat(serverMetadataCache.getSnapshot().getBucketMetadataForTable(indexId)).isEmpty();
    }

    private void publishIndex(TableMetadata.IndexMetadata update) {
        publishIndex(partitionTableInfo, update);
    }

    private void publishIndex(TableInfo tableInfo, TableMetadata.IndexMetadata update) {
        TableMetadata owner =
                new TableMetadata(
                        tableInfo,
                        Collections.emptyList(),
                        false,
                        null,
                        Collections.singletonList(update));
        serverMetadataCache.updateClusterMetadata(
                getUpdateMetadataRequestData(
                        makeUpdateMetadataRequest(
                                coordinatorServer,
                                1,
                                aliveTableServers,
                                Collections.singletonList(owner),
                                Collections.emptyList())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testOwnerRetiresIndexEvenWhenOldUpdateArrivesLater(boolean drop) {
        long indexId = partitionTableId + 10;
        TableMetadata.IndexMetadata initial =
                new TableMetadata.IndexMetadata(indexId, "by_key", 3, initialBucketMetadata, false);
        publishIndex(initial);
        TableMetadata ownerUpdate =
                drop
                        ? new TableMetadata(partitionTableInfo, Collections.emptyList(), true)
                        : new TableMetadata(
                                partitionTableInfo(partitionTableId + 20, 0),
                                Collections.emptyList());
        updateMetadata(Collections.singletonList(ownerUpdate), Collections.emptyList());
        publishIndex(initial);
        assertThat(serverMetadataCache.getTablePath(indexId)).isEmpty();
        assertThat(serverMetadataCache.getSnapshot().getBucketMetadataForTable(indexId)).isEmpty();
    }

    private void assertPartitionsRemoved(long... partitionIds) {
        ServerMetadataSnapshot snapshot = serverMetadataCache.getSnapshot();
        for (long partitionId : partitionIds) {
            assertThat(snapshot.getPartitionIdByPath()).doesNotContainValue(partitionId);
            assertThat(snapshot.getPhysicalTablePath(partitionId)).isEmpty();
            assertThat(snapshot.getBucketMetadataForPartition(partitionId)).isEmpty();
            assertThat(snapshot.getPartitionBucketCounts().keySet())
                    .extracting(TablePartition::getPartitionId)
                    .doesNotContain(partitionId);
        }
    }

    private void loadPartitionMetadata(Runnable beforeReturningBuckets) {
        try (ZooKeeperClient zkClient = new TestingZooKeeperClient(beforeReturningBuckets)) {
            TabletServerMetadataProvider provider =
                    new TabletServerMetadataProvider(
                            zkClient, metadataManager, serverMetadataCache);
            assertThat(
                            provider.getPartitionsMetadataFromZK(
                                    Collections.singletonList(
                                            PhysicalTablePath.of(
                                                    partitionedTablePath, partitionName1))))
                    .extracting(PartitionMetadata::getPartitionId)
                    .containsExactly(partitionId1);
        }
    }

    @Test
    void testUpdateTableMetadataMergeWithExisting() {
        // Given: existing table metadata in cache
        TableMetadata existingMetadata = new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata);
        serverMetadataCache.updateTableMetadata(existingMetadata);

        // When: update with new bucket metadata
        List<BucketMetadata> newBucketMetadata =
                Arrays.asList(
                        new BucketMetadata(0, 1, 1, Arrays.asList(1, 2, 3)),
                        new BucketMetadata(1, 2, 1, Arrays.asList(1, 2, 3)),
                        new BucketMetadata(2, 2, 0, Arrays.asList(2, 3, 4)));
        TableMetadata newMetadata = new TableMetadata(DATA1_TABLE_INFO, newBucketMetadata);
        serverMetadataCache.updateTableMetadata(newMetadata);

        // Then: verify the new metadata replaces the old one
        TableMetadata cachedMetadata = serverMetadataCache.getTableMetadata(DATA1_TABLE_PATH).get();
        assertThat(cachedMetadata.getBucketMetadataList()).hasSameElementsAs(newBucketMetadata);
        assertThat(cachedMetadata.getBucketMetadataList())
                .doesNotContainAnyElementsOf(initialBucketMetadata);
    }

    @Test
    void testCacheAsideLoadPopulatesPartitionMetadata() {
        updateMetadata(tableMetadataList, Collections.emptyList());
        PhysicalTablePath partitionPath =
                PhysicalTablePath.of(partitionedTablePath, partitionName1);

        loadPartitionMetadata(() -> {});

        assertThat(serverMetadataCache.getPhysicalTablePath(partitionId1)).hasValue(partitionPath);
        assertThat(serverMetadataCache.getPartitionMetadata(partitionPath))
                .hasValueSatisfying(
                        partition ->
                                assertThat(partition)
                                        .usingRecursiveComparison()
                                        .isEqualTo(partitionMetadataList.get(0)));
    }

    @Test
    void testUpdatePartitionMetadataWithoutTable() {
        // Given: no table metadata in cache
        String partitionName = "p_no_table";
        long partitionId = 2002L;
        PhysicalTablePath partitionPath = PhysicalTablePath.of(partitionedTablePath, partitionName);
        PartitionMetadata partitionMetadata =
                new PartitionMetadata(
                        partitionTableId, partitionName, partitionId, initialBucketMetadata, null);

        // When: update partition metadata without table
        serverMetadataCache.updatePartitionMetadata(partitionMetadata);

        // Then: partition metadata should not be cached
        assertThat(serverMetadataCache.getPhysicalTablePath(partitionId)).isEmpty();
        assertThat(serverMetadataCache.getPartitionMetadata(partitionPath)).isEmpty();
    }

    @Test
    void testUpdatePartitionMetadataMergeWithExisting() {
        // Given: existing partition metadata in cache (using existing partition table)
        TableMetadata tableMetadata = new TableMetadata(partitionTableInfo, initialBucketMetadata);
        serverMetadataCache.updateTableMetadata(tableMetadata);

        String partitionName = "p_merge";
        long partitionId = 2003L;
        PhysicalTablePath partitionPath = PhysicalTablePath.of(partitionedTablePath, partitionName);
        PartitionMetadata existingPartitionMetadata =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName,
                        partitionId,
                        initialBucketMetadata,
                        initialBucketMetadata.size());
        serverMetadataCache.updatePartitionMetadata(existingPartitionMetadata);

        // When: update with new bucket metadata
        List<BucketMetadata> newBucketMetadata =
                Arrays.asList(new BucketMetadata(0, 1, 1, Arrays.asList(1, 2, 3)));
        PartitionMetadata newPartitionMetadata =
                new PartitionMetadata(
                        partitionTableId,
                        partitionName,
                        partitionId,
                        newBucketMetadata,
                        newBucketMetadata.size());
        serverMetadataCache.updatePartitionMetadata(newPartitionMetadata);

        // Then: verify the new metadata replaces the old one
        PartitionMetadata cachedMetadata =
                serverMetadataCache.getPartitionMetadata(partitionPath).get();
        assertThat(cachedMetadata.getBucketMetadataList()).hasSameElementsAs(newBucketMetadata);
        assertThat(cachedMetadata.getBucketMetadataList())
                .doesNotContainAnyElementsOf(initialBucketMetadata);
    }

    @Test
    void testConcurrentUpdateTableMetadata() throws InterruptedException {
        // Given: multiple threads updating table metadata with existing test data
        int threadCount = 10;
        Thread[] threads = new Thread[threadCount];

        // When: concurrent updates
        for (int i = 0; i < threadCount; i++) {
            threads[i] =
                    new Thread(
                            () -> {
                                // Use a different bucket configuration for each thread
                                List<BucketMetadata> threadBucketMetadata =
                                        Arrays.asList(
                                                new BucketMetadata(
                                                        0,
                                                        0,
                                                        Thread.currentThread().hashCode() % 3,
                                                        Arrays.asList(0, 1, 2)));
                                TableMetadata tableMetadata =
                                        new TableMetadata(DATA1_TABLE_INFO, threadBucketMetadata);
                                serverMetadataCache.updateTableMetadata(tableMetadata);
                            });
        }

        for (Thread thread : threads) {
            thread.start();
        }

        for (Thread thread : threads) {
            thread.join();
        }

        // Then: verify the table path is still available (last update wins)
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID)).isPresent();
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID).get())
                .isEqualTo(DATA1_TABLE_PATH);
    }

    @Test
    void testMetadataViewUsesOneSnapshotWithoutLoadingSchema() {
        // A null MetadataManager makes any table/schema read fail immediately.
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID, "true", initialBucketMetadata)),
                        Collections.emptyList()));
        MetadataView original = cache.getMetadataView("CLIENT", path -> true);
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        Collections.emptySet(),
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID, "false", changedBucket1BucketMetadata)),
                        Collections.emptyList()));
        MetadataView current = cache.getMetadataView("CLIENT", path -> true);
        assertThat(original.getTabletServers()).hasSize(1);
        assertThat(current.getTabletServers()).isEmpty();
        assertThat(original.getTable(DATA1_TABLE_PATH).get().isKafkaEnabled()).isTrue();
        assertThat(current.getTable(DATA1_TABLE_ID).get().isKafkaEnabled()).isFalse();
        assertThat(original.getTable(DATA1_TABLE_ID).get().getBuckets())
                .containsExactlyInAnyOrderElementsOf(initialBucketMetadata);
        assertThat(current.getTable(DATA1_TABLE_ID).get().getBuckets())
                .containsExactlyInAnyOrderElementsOf(afterChangeBucketMetadata);
        MetadataView hidden = cache.getMetadataView("CLIENT", path -> false);
        assertThat(hidden.getTable(DATA1_TABLE_ID)).isEmpty();
        assertThat(hidden.getTable(DATA1_TABLE_PATH)).isEmpty();
    }

    @Test
    void testMetadataViewRetainsParsedBooleanWithoutProperties() {
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        TableMetadata table = kafkaTable(DATA1_TABLE_ID, "TrUe", initialBucketMetadata);
        Configuration properties = table.getTableInfo().getProperties();
        cache.updateTableMetadata(table);
        MetadataView.Table original =
                cache.getMetadataView("CLIENT", path -> true).getTable(DATA1_TABLE_ID).get();
        assertThat(original.isKafkaEnabled()).isTrue();

        // Removing the property replaces the flag with its default, but keeps the known table.
        properties.removeKey(ConfigOptions.TABLE_KAFKA_ENABLED.key());
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(table),
                        Collections.emptyList()));
        assertThat(cache.getMetadataView("CLIENT", path -> true).getTable(DATA1_TABLE_ID))
                .hasValueSatisfying(current -> assertThat(current.isKafkaEnabled()).isFalse());
        assertThat(original.isKafkaEnabled()).isTrue();

        properties.setString(ConfigOptions.TABLE_KAFKA_ENABLED.key(), "invalid");
        cache.updateTableMetadata(table);
        assertThat(cache.getMetadataView("CLIENT", path -> true).getTable(DATA1_TABLE_ID))
                .hasValueSatisfying(current -> assertThat(current.isKafkaEnabled()).isFalse());
    }

    @Test
    void testConcurrentUpdatesPublishRoutingAndPropertiesTogether() throws Exception {
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        ClusterMetadata enabled =
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID, "true", initialBucketMetadata)),
                        Collections.emptyList());
        ClusterMetadata disabled =
                new ClusterMetadata(
                        coordinatorServer,
                        Collections.emptySet(),
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID, "false", afterChangeBucketMetadata)),
                        Collections.emptyList());
        cache.updateClusterMetadata(enabled);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> writer =
                    executor.submit(
                            () -> {
                                start.await();
                                for (int i = 0; i < 1000; i++) {
                                    cache.updateClusterMetadata(i % 2 == 0 ? disabled : enabled);
                                }
                                return null;
                            });
            Future<?> reader =
                    executor.submit(
                            () -> {
                                start.await();
                                for (int i = 0; i < 1000; i++) {
                                    MetadataView view =
                                            cache.getMetadataView("CLIENT", path -> true);
                                    MetadataView.Table table = view.getTable(DATA1_TABLE_ID).get();
                                    boolean isEnabled = table.isKafkaEnabled();
                                    assertThat(view.getTabletServers()).hasSize(isEnabled ? 1 : 0);
                                    assertThat(table.getBuckets())
                                            .containsExactlyInAnyOrderElementsOf(
                                                    isEnabled
                                                            ? initialBucketMetadata
                                                            : afterChangeBucketMetadata);
                                }
                                return null;
                            });
            start.countDown();
            writer.get();
            reader.get();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testStaleCacheAsideLoadCannotUndoAlterOrDrop() {
        TabletServerMetadataCache cache = new TabletServerMetadataCache(null);
        TableMetadata enabled = kafkaTable(DATA1_TABLE_ID, "true", initialBucketMetadata);
        cache.updateTableMetadata(Collections.singletonList(enabled), cache.getSnapshot());
        ServerMetadataSnapshot beforeAlter = cache.getSnapshot();
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID, "false", Collections.emptyList())),
                        Collections.emptyList()));
        cache.updateTableMetadata(Collections.singletonList(enabled), beforeAlter);
        assertThat(cache.getMetadataView("CLIENT", path -> true).getTable(DATA1_TABLE_ID))
                .hasValueSatisfying(table -> assertThat(table.isKafkaEnabled()).isFalse());
        ServerMetadataSnapshot beforeDrop = cache.getSnapshot();
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                kafkaTable(DELETED_TABLE_ID, "false", Collections.emptyList())),
                        Collections.emptyList()));
        cache.updateTableMetadata(Collections.singletonList(enabled), beforeDrop);
        assertThat(cache.getSnapshot().getTableId(DATA1_TABLE_PATH).isPresent()).isFalse();
        assertThat(cache.getMetadataView("CLIENT", path -> true).getTablePaths()).isEmpty();

        // Reusing the same path must discard the previous ID and its cached properties.
        cache.updateTableMetadata(kafkaTable(DATA1_TABLE_ID + 1, "true", initialBucketMetadata));
        cache.updateClusterMetadata(
                new ClusterMetadata(
                        coordinatorServer,
                        aliveTableServers,
                        Collections.singletonList(
                                kafkaTable(DATA1_TABLE_ID + 2, "false", initialBucketMetadata)),
                        Collections.emptyList()));
        assertThat(cache.getSnapshot().getTablePath(DATA1_TABLE_ID + 1)).isEmpty();
        MetadataView recreated = cache.getMetadataView("CLIENT", path -> true);
        assertThat(recreated.getTable(DATA1_TABLE_ID + 1)).isEmpty();
        assertThat(recreated.getTable(DATA1_TABLE_PATH))
                .hasValueSatisfying(
                        table -> {
                            assertThat(table.getTableId()).isEqualTo(DATA1_TABLE_ID + 2);
                            assertThat(table.isKafkaEnabled()).isFalse();
                        });
        cache.clearTableMetadata();
        assertThat(cache.getMetadataView("CLIENT", path -> true).getTablePaths()).isEmpty();
    }

    private static List<BucketMetadata> bucketMetadata(int count) {
        List<BucketMetadata> buckets = new ArrayList<>();
        for (int bucketId = 0; bucketId < count; bucketId++) {
            buckets.add(new BucketMetadata(bucketId, 0, 0, Arrays.asList(0, 1, 2)));
        }
        return buckets;
    }

    private TableMetadata kafkaTable(long tableId, String enabled, List<BucketMetadata> buckets) {
        TableDescriptor descriptor =
                TableDescriptor.builder(DATA1_TABLE_DESCRIPTOR)
                        .property(ConfigOptions.TABLE_KAFKA_ENABLED.key(), enabled)
                        .build();
        return new TableMetadata(
                TableInfo.of(
                        DATA1_TABLE_PATH, tableId, 0, descriptor, DEFAULT_REMOTE_DATA_DIR, 0, 0),
                buckets);
    }

    @Test
    void testClearTableMetadata() {
        // Given: table and partition metadata in cache (using existing test data)
        TableMetadata tableMetadata = new TableMetadata(DATA1_TABLE_INFO, initialBucketMetadata);
        serverMetadataCache.updateTableMetadata(tableMetadata);

        TableMetadata partitionTableMetadata =
                new TableMetadata(partitionTableInfo, initialBucketMetadata);
        serverMetadataCache.updateTableMetadata(partitionTableMetadata);

        String partitionName = "p_clear";
        long partitionId = 2004L;
        PhysicalTablePath partitionPath = PhysicalTablePath.of(partitionedTablePath, partitionName);
        PartitionMetadata partitionMetadata =
                new PartitionMetadata(
                        partitionTableId, partitionName, partitionId, initialBucketMetadata, null);
        serverMetadataCache.updatePartitionMetadata(partitionMetadata);

        // When: clear table metadata
        serverMetadataCache.clearTableMetadata();

        // Then: verify all table metadata is cleared
        assertThat(serverMetadataCache.getTablePath(DATA1_TABLE_ID)).isEmpty();
        assertThat(serverMetadataCache.getTableMetadata(DATA1_TABLE_PATH)).isEmpty();
        assertThat(serverMetadataCache.getTablePath(partitionTableId)).isEmpty();
        assertThat(serverMetadataCache.getTableMetadata(partitionedTablePath)).isEmpty();
        assertThat(serverMetadataCache.getPhysicalTablePath(partitionId)).isEmpty();
        assertThat(serverMetadataCache.getPartitionMetadata(partitionPath)).isEmpty();
    }

    private final class TestingZooKeeperClient extends ZooKeeperClient {

        private final Runnable beforeReturningBuckets;

        private TestingZooKeeperClient(Runnable beforeReturningBuckets) {
            super(
                    new CuratorFrameworkWithUnhandledErrorListener(
                            CuratorFrameworkFactory.newClient(
                                    "localhost:2181", new RetryOneTime(0)),
                            (message, error) -> {}),
                    new Configuration()
                            .set(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR));
            this.beforeReturningBuckets = beforeReturningBuckets;
        }

        @Override
        public Map<TablePath, TableRegistration> getRawTableRegistrations(
                Collection<TablePath> tablePaths) {
            return Collections.singletonMap(
                    partitionedTablePath,
                    TableRegistration.newTable(
                            partitionTableId,
                            DEFAULT_REMOTE_DATA_DIR,
                            DATA1_PARTITIONED_TABLE_DESCRIPTOR));
        }

        @Override
        public Map<PhysicalTablePath, PartitionRegistration> getPartitionRegistrations(
                Collection<PhysicalTablePath> partitionPaths) {
            return Collections.singletonMap(
                    PhysicalTablePath.of(partitionedTablePath, partitionName1),
                    new PartitionRegistration(
                            partitionTableId,
                            partitionId1,
                            DEFAULT_REMOTE_DATA_DIR,
                            initialBucketMetadata.size()));
        }

        @Override
        public Map<Long, List<BucketMetadata>> getBucketMetadataForPartitions(
                Collection<Long> partitionIds) {
            beforeReturningBuckets.run();
            return Collections.singletonMap(partitionId1, initialBucketMetadata);
        }
    }

    private static final class TestingMetadataManager extends MetadataManager {

        private final Map<TablePath, TableInfo> tableInfoMap = new HashMap<>();
        private int partitionRegistrationReads;

        public TestingMetadataManager(List<TableInfo> tableInfos) {
            super(
                    null,
                    new Configuration(),
                    new LakeCatalogDynamicLoader(new Configuration(), null, true));
            tableInfos.forEach(tableInfo -> tableInfoMap.put(tableInfo.getTablePath(), tableInfo));
        }

        @Override
        public Map<String, PartitionRegistration> getPartitionRegistrations(
                TablePath tablePath, Collection<String> partitionNames) {
            partitionRegistrationReads++;
            return Collections.emptyMap();
        }

        @Override
        public TableInfo getTable(TablePath tablePath) throws TableNotExistException {
            TableInfo tableInfo = tableInfoMap.get(tablePath);
            if (tableInfo == null) {
                throw new TableNotExistException("Table '" + tablePath + "' does not exist.");
            }
            return tableInfo;
        }
    }
}
