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
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.PartitionAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkData.PartitionTombstoneZNode;
import org.apache.fluss.server.zk.data.ZkData.ServerIdZNode;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static java.util.stream.Collectors.toSet;
import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.indexedPartitionedTable;
import static org.apache.fluss.server.coordinator.CoordinatorTestUtils.makeSendLeaderAndStopRequestAlwaysSuccess;
import static org.assertj.core.api.Assertions.assertThat;

class CoordinatorPartitionTombstoneTest extends CoordinatorEventProcessorTestBase {
    private static final int NEW_SERVER = 3;
    private static final String NEW_SERVER_NODE = ServerIdZNode.path(NEW_SERVER);
    private final ManuallyTriggeredScheduledExecutorService retries =
            new ManuallyTriggeredScheduledExecutorService();

    @Test
    void testTombstonePublicationAndRetryLifecycle() throws Exception {
        initCoordinatorChannel();
        TablePath path = TablePath.of(defaultDatabase, "indexed");
        TablePath missing = TablePath.of(defaultDatabase, "missing_bitmap");
        long id = createIndexedTable(path);
        long missingId = createIndexedTable(missing);
        long active = createPartition(path, id, "active");
        verifyIsr(new TableBucket(id, active, 0), 0, Collections.singletonList(0));
        String missingNode = PartitionTombstoneZNode.path(missing, missingId);
        zookeeperClient.getCuratorClient().delete().forPath(missingNode);
        restart();

        byte[] empty = PartitionTombstone.EMPTY.toBitmapBytes();
        assertPartitionUpdate(request(0, 0), id, active, empty);
        assertBitmap(request(0, 0), missingId, null);
        registerTabletServer(NEW_SERVER);
        retryVerifyContext(ctx -> assertThat(ctx.getLiveTabletServers()).containsKey(NEW_SERVER));
        assertPartitionUpdate(request(NEW_SERVER, 1), id, active, empty);

        storeTombstone(missingNode, PartitionTombstone.EMPTY);
        fireRetry();
        int recovery = lastIndex(0);
        removeNewServer();
        retryVerifyContext(
                ctx -> assertThat(ctx.getLiveTabletServers()).doesNotContainKey(NEW_SERVER));
        failRpc(NEW_SERVER, lastIndex(NEW_SERVER));
        assertThat(retries.getActiveNonPeriodicScheduledTask()).isEmpty();

        String healthyNode = PartitionTombstoneZNode.path(path, id);
        zookeeperClient.getCuratorClient().delete().forPath(healthyNode);
        long ordinary = createPartition(path, id, "ordinary");
        retryVerifyContext(
                ctx -> assertPartitionUpdate(request(0, lastIndex(0)), id, ordinary, null));
        assertThat(retries.getActiveNonPeriodicScheduledTask()).isEmpty();

        PartitionTombstone latest = PartitionTombstone.EMPTY.withDeletedPartition(123);
        storeTombstone(missingNode, latest);
        failRpc(0, recovery);
        fireRetry();
        assertBitmap(request(0, lastIndex(0)), missingId, latest.toBitmapBytes());
        failRpc(0, lastIndex(0));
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
        makeSendLeaderAndStopRequestAlwaysSuccess(
                testCoordinatorChannelManager,
                IntStream.rangeClosed(0, NEW_SERVER).boxed().collect(toSet()),
                Collections.emptySet());
        eventProcessor = buildCoordinatorEventProcessor();
        eventProcessor.startup();
    }

    private void fireRetry() throws Exception {
        assertThat(retries.getActiveNonPeriodicScheduledTask()).hasSize(1);
        retries.triggerNonPeriodicScheduledTask();
        fromCtx(ctx -> null);
    }

    private UpdateMetadataRequest request(int server, int index) {
        return (UpdateMetadataRequest) gateway(server).getRequest(index);
    }

    private TestTabletServerGateway gateway(int server) {
        return (TestTabletServerGateway)
                testCoordinatorChannelManager.getTabletServerGateway(server).get();
    }

    private int lastIndex(int server) {
        return gateway(server).pendingRequestSize() - 1;
    }

    private void failRpc(int server, int index) throws Exception {
        gateway(server).failRequest(index, new IOException("offline"));
        fromCtx(ctx -> null);
    }

    private void assertPartitionUpdate(
            UpdateMetadataRequest request, long id, long partitionId, byte[] bitmap) {
        assertThat(request.getPartitionMetadatasList())
                .anyMatch(p -> p.getTableId() == id && p.getPartitionId() == partitionId);
        assertBitmap(request, id, bitmap);
    }

    private void assertBitmap(UpdateMetadataRequest request, long id, byte[] bitmap) {
        assertThat(request.getTableMetadatasList())
                .filteredOn(t -> t.getTableId() == id)
                .extracting(
                        t ->
                                t.hasDeletedPartitionIdsBitmap()
                                        ? t.getDeletedPartitionIdsBitmap()
                                        : null)
                .containsExactly(bitmap);
    }

    @AfterEach
    void removeNewServer() throws Exception {
        zookeeperClient.getCuratorClient().delete().quietly().forPath(NEW_SERVER_NODE);
    }

    private long createIndexedTable(TablePath path) {
        TableAssignment indexAssignment =
                TableAssignment.builder().add(0, BucketAssignment.of(0)).build();
        return metadataManager.createTableWithIndexes(
                path,
                remoteDataDir,
                indexedPartitionedTable("p"),
                null,
                Collections.singletonMap("by_id", indexAssignment),
                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                false);
    }

    private void storeTombstone(String path, PartitionTombstone tombstone) throws Exception {
        byte[] data = PartitionTombstoneZNode.encode(tombstone);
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
