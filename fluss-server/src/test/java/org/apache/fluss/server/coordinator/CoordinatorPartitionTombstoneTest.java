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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.messages.UpdateMetadataResponse;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TabletServerMetadataCache;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.indexedPartitionedTable;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getUpdateMetadataRequestData;
import static org.assertj.core.api.Assertions.assertThat;

class CoordinatorPartitionTombstoneTest extends CoordinatorEventProcessorTestBase {
    private static final int NEW_SERVER = 3;
    private final Map<Integer, UpdateMetadataRequest> baselines = new ConcurrentHashMap<>();
    private final ManuallyTriggeredScheduledExecutorService retries =
            new ManuallyTriggeredScheduledExecutorService();
    private final Set<Long> ordinaryPartitions = new HashSet<>();
    private TabletServerMetadataCache cache;
    private final Map<Integer, Runnable> failures = new ConcurrentHashMap<>();
    private boolean failRetries;

    @Test
    void testBaselineWithActivePartitionsAndOrdinaryUpdates() throws Exception {
        TablePath path = TablePath.of(defaultDatabase, "indexed");
        initCoordinatorChannel();
        long id = createIndexedTable(path);
        long partitionId = createPartition(path, id, "active");
        verifyIsr(new TableBucket(id, partitionId, 0), 0, Collections.singletonList(0));
        PartitionTombstone baseline = PartitionTombstone.EMPTY.withDeletedPartition(123);
        String tombstone = ZkData.PartitionTombstoneZNode.path(path, id);
        storeTombstone(tombstone, baseline);
        restart();
        assertBaseline(0, id, baseline);
        registerTabletServer(NEW_SERVER);
        retryVerifyContext(ctx -> assertBaseline(NEW_SERVER, id, baseline));
        zookeeperClient.getCuratorClient().delete().forPath(tombstone);
        long ordinary = createPartition(path, id, "ordinary");
        retryVerifyContext(ctx -> assertThat(ordinaryPartitions).contains(ordinary));
        assertThat(cached(id)).isEqualTo(baseline);
        assertThat(retries.getActiveNonPeriodicScheduledTask()).isEmpty();
    }

    @Test
    void testBatchRetryConvergesAndStopsWithCoordinator() throws Exception {
        TablePath path = TablePath.of(defaultDatabase, "unavailable");
        long id = createIndexedTable(path);
        long healthy = createIndexedTable(TablePath.of(defaultDatabase, "healthy"));
        registerTabletServer(NEW_SERVER);
        String tombstone = ZkData.PartitionTombstoneZNode.path(path, id);
        zookeeperClient.getCuratorClient().delete().forPath(tombstone);
        restart();
        assertThat(cached(id)).isNull();
        assertThat(cached(healthy)).isEqualTo(PartitionTombstone.EMPTY);
        storeTombstone(tombstone, PartitionTombstone.EMPTY);
        failRetries = true;
        fireRetry();
        removeNewServer();
        retryVerifyContext(
                ctx -> assertThat(ctx.getLiveTabletServers()).doesNotContainKey(NEW_SERVER));
        failRpc(NEW_SERVER);
        assertThat(retries.getActiveNonPeriodicScheduledTask()).isEmpty();

        PartitionTombstone latest = PartitionTombstone.EMPTY.withDeletedPartition(123);
        storeTombstone(tombstone, latest);
        failRpc(0);
        fireRetry();
        assertThat(cached(id)).isEqualTo(latest);

        failRpc(1);
        assertThat(retries.getActiveNonPeriodicScheduledTask()).hasSize(1);
        eventProcessor.shutdown();
        eventProcessor = null;
        assertThat(retries.getActiveNonPeriodicScheduledTask()).isEmpty();
    }

    private void restart() throws Exception {
        eventProcessor.shutdown();
        scheduler.shutdown();
        scheduler =
                new FlussScheduler(1) {
                    @Override
                    public ScheduledFuture<?> scheduleOnce(String name, Runnable task, long delay) {
                        return "partition-tombstone-retry".equals(name)
                                ? retries.schedule(task, delay, TimeUnit.MILLISECONDS)
                                : super.scheduleOnce(name, task, delay);
                    }
                };
        scheduler.startup();
        cache = new TabletServerMetadataCache(metadataManager);
        testCoordinatorChannelManager =
                new TestCoordinatorChannelManager() {
                    @Override
                    public void sendUpdateMetadataRequest(
                            int server,
                            UpdateMetadataRequest request,
                            BiConsumer<UpdateMetadataResponse, ? super Throwable> callback) {
                        if (request.getTableMetadatasList().stream()
                                .anyMatch(PbTableMetadata::hasDeletedPartitionIdsBitmap)) {
                            baselines.put(server, request);
                            Runnable fail = () -> callback.accept(null, new IOException("offline"));
                            if (failRetries && failures.putIfAbsent(server, fail) == null) {
                                return;
                            }
                        } else if (server == 0) {
                            request.getPartitionMetadatasList()
                                    .forEach(p -> ordinaryPartitions.add(p.getPartitionId()));
                        }
                        if (server == 0) {
                            cache.updateClusterMetadata(getUpdateMetadataRequestData(request));
                        }
                        callback.accept(new UpdateMetadataResponse(), null);
                    }
                };
        initCoordinatorChannel();
        eventProcessor = buildCoordinatorEventProcessor();
        eventProcessor.startup();
    }

    private void fireRetry() throws Exception {
        assertThat(retries.getActiveNonPeriodicScheduledTask()).hasSize(1);
        retries.triggerNonPeriodicScheduledTask();
        fromCtx(ctx -> null);
    }

    private void assertBaseline(int server, long id, PartitionTombstone expected) {
        assertThat(baselines).containsKey(server);
        assertThat(getUpdateMetadataRequestData(baselines.get(server)).getTableMetadataList())
                .filteredOn(t -> t.getTableInfo().getTableId() == id)
                .extracting(t -> t.getPartitionTombstone())
                .containsExactly(expected);
    }

    private PartitionTombstone cached(long id) {
        return cache.getSnapshot().getPartitionTombstones().get(id);
    }

    private void failRpc(int server) throws Exception {
        failures.get(server).run();
        fromCtx(ctx -> null);
    }

    @AfterEach
    void removeNewServer() throws Exception {
        String path = ZkData.ServerIdZNode.path(NEW_SERVER);
        zookeeperClient.getCuratorClient().delete().quietly().forPath(path);
    }

    private long createIndexedTable(TablePath path) {
        return metadataManager.createTable(
                path, remoteDataDir, indexedPartitionedTable("p"), null, false);
    }

    private void storeTombstone(String path, PartitionTombstone tombstone) throws Exception {
        byte[] data = ZkData.PartitionTombstoneZNode.encode(tombstone);
        zookeeperClient.getCuratorClient().create().orSetData().forPath(path, data);
    }

    private long createPartition(TablePath path, long id, String name) throws Exception {
        PartitionAssignment assignment =
                new PartitionAssignment(id, Collections.singletonMap(0, BucketAssignment.of(0)));
        ResolvedPartitionSpec spec =
                ResolvedPartitionSpec.fromPartitionName(Collections.singletonList("p"), name);
        metadataManager.createPartition(path, id, remoteDataDir, assignment, spec, false, 1);
        return zookeeperClient.getPartition(path, name).get().getPartitionId();
    }
}
