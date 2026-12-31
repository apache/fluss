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

package org.apache.fluss.server.replica;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.exception.NotEnoughReplicasException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.exception.OutOfOrderSequenceException;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.entity.PutIndexResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.entity.NotifyKvSnapshotOffsetData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.PutIndexDataForBucket;
import org.apache.fluss.server.kv.KvFlushScheduler;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.kv.TestingHoldableKvFlushScheduler;
import org.apache.fluss.server.kv.scan.OpenScanResult;
import org.apache.fluss.server.kv.snapshot.CompletedKvSnapshotCommitter;
import org.apache.fluss.server.kv.snapshot.CompletedSnapshot;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDataDownloader;
import org.apache.fluss.server.kv.snapshot.KvSnapshotDownloadSpec;
import org.apache.fluss.server.kv.snapshot.TestingCompletedKvSnapshotCommitter;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.ListOffsetsParam;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.log.LogReadInfo;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metadata.ClusterMetadata;
import org.apache.fluss.server.metadata.PartitionTombstone;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.testutils.KvTestUtils;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.testutils.DataTestUtils;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArraySlice;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.concurrent.Executors;
import org.apache.fluss.utils.function.FunctionWithException;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_BATCH_SEQUENCE;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_WRITER_ID;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA2;
import static org.apache.fluss.record.TestData.DATA2_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA2_SCHEMA;
import static org.apache.fluss.record.TestData.DATA3_KEY_TYPE;
import static org.apache.fluss.record.TestData.DATA3_SCHEMA_PK_AUTO_INC;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.assertTaggedWindow;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexBatch;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.registerIndex;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.assertLogRecordsEquals;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.createBasicMemoryLogRecords;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecords;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsWithWriterId;
import static org.apache.fluss.testutils.DataTestUtils.getKeyValuePairs;
import static org.apache.fluss.testutils.LogRecordsAssert.assertThatLogRecords;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/** Test for {@link Replica}. */
final class ReplicaTest extends ReplicaTestBase {
    // TODO add more tests refer to kafka's PartitionTest.
    // TODO add more tests to cover partition table

    private TestingHoldableKvFlushScheduler holdableKvFlushScheduler;

    private TableInfo indexOwner;

    private IndexTableInfo createIndexTable(boolean partitioned) throws Exception {
        TablePath tablePath =
                TablePath.of("test_db_idx", partitioned ? "orders_pt_idx" : "orders_idx");
        try (LakeCatalogDynamicLoader catalogs = new LakeCatalogDynamicLoader(conf, null, true)) {
            MetadataManager manager = new MetadataManager(zkClient, conf, catalogs);
            String dir = conf.get(ConfigOptions.REMOTE_DATA_DIR);
            BucketAssignment local = BucketAssignment.of(TABLET_SERVER_ID);
            TableAssignment buckets =
                    TableAssignment.builder().add(0, local).add(1, local).add(2, local).build();
            IndexTableInfo index =
                    registerIndex(manager, zkClient, tablePath, dir, buckets, partitioned);
            if (partitioned) {
                indexOwner = manager.getTable(tablePath);
                updateTombstone(indexOwner, PartitionTombstone.EMPTY);
            }
            return index;
        }
    }

    private void updateTombstone(TableInfo owner, PartitionTombstone tombstone) {
        TableMetadata metadata =
                new TableMetadata(owner, Collections.emptyList(), false, tombstone);
        serverMetadataCache.updateClusterMetadata(
                new ClusterMetadata(
                        null,
                        Collections.emptySet(),
                        Collections.singletonList(metadata),
                        Collections.emptyList()));
    }

    @Test
    void testPartitionedPutIndex() throws Exception {
        IndexTableInfo index = createIndexTable(true);
        TableBucket bucket = new TableBucket(index.getTableId(), 0);
        makeKvTableAsLeader(index.getTableId(), index.getTablePath(), 0);
        Replica leader = replicaManager.getReplicaOrException(bucket);
        BinaryRow row = compactedRow(index.getRowType(), new Object[] {7, 8L, 1, "p"});
        byte[] key = indexKey(index, row);
        KvRecordBatch records =
                DefaultKvRecordBatch.pointToByteBuffer(ByteBuffer.wrap(indexBatch(key, row)));
        long owner = index.getMainTableId();
        PutIndexDataForBucket window = new PutIndexDataForBucket(bucket, owner, 8L, 0, 5L, records);
        assertThat(leader.putIndexRecordsToLeader(window)).isNotNull();
        long end = leader.getLocalLogEndOffset();
        flushAndWait(leader.getKvTablet(), end);
        assertTaggedWindow(leader.getKvTablet(), key, 8L, 5L);
        assertThat(leader.putIndexRecordsToLeader(window)).isNull();
        updateTombstone(indexOwner, PartitionTombstone.EMPTY.withDeletedPartition(8L));
        PutIndexDataForBucket next = new PutIndexDataForBucket(bucket, owner, 8L, 0, 6L, records);
        assertThat(leader.putIndexRecordsToLeader(next)).isNull();
        assertThat(leader.getLocalLogEndOffset()).isEqualTo(end);
    }

    @Test
    void testPutIndexDelayedReplicationAndFlushGating() throws Exception {
        IndexTableInfo indexTable = createIndexTable(false);
        long indexTableId = indexTable.getTableId();
        TableBucket targetBucket = new TableBucket(indexTableId, 0);
        TableBucket flushedBucket = new TableBucket(indexTableId, 1);
        TableBucket missingBucket = new TableBucket(indexTableId, 2);
        int followerId = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, followerId);
        replicaManager.reconfigure(
                conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1));
        makeKvTableAsLeader(
                targetBucket,
                indexTable.getTablePath(),
                replicas,
                replicas,
                INITIAL_LEADER_EPOCH,
                false);
        makeKvTableAsLeader(indexTableId, indexTable.getTablePath(), 1);
        Replica leader = replicaManager.getReplicaOrException(targetBucket);
        Replica flushedLeader = replicaManager.getReplicaOrException(flushedBucket);
        PutIndexDataForBucket window = indexWindow(indexTable, targetBucket, 5L);
        PutIndexDataForBucket flushedWindow = indexWindow(indexTable, flushedBucket, 5L);
        assertThatThrownBy(
                        () ->
                                leader.putRecordsToLeader(
                                        window.records(), null, MergeMode.DEFAULT, -1))
                .isInstanceOf(InvalidTableException.class);
        assertThat(flushedLeader.putIndexRecordsToLeader(flushedWindow)).isNotNull();
        flushAndWait(flushedLeader.getKvTablet(), flushedLeader.getLocalLogEndOffset());

        holdableKvFlushScheduler.holdFlushes();
        CompletableFuture<List<PutIndexResultForBucket>> response = new CompletableFuture<>();
        replicaManager.putIndexRecords(
                30000,
                Arrays.asList(window, flushedWindow, indexWindow(indexTable, missingBucket, 5L)),
                response::complete);
        assertThat(response).isNotDone();
        long logEndOffset = leader.getLocalLogEndOffset();
        assertThat(logEndOffset).isPositive();
        assertThatThrownBy(() -> leader.putIndexRecordsToLeader(window))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(leader.getLocalLogEndOffset()).isEqualTo(logEndOffset);
        fetchRecords(leader, logEndOffset, followerId);
        assertThat(response).isNotDone();
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(response.get(10, TimeUnit.SECONDS))
                .extracting(
                        PutIndexResultForBucket::getTableBucket,
                        result -> result.getError().error(),
                        PutIndexResultForBucket::getWriteLogEndOffset)
                .containsExactlyInAnyOrder(
                        tuple(targetBucket, Errors.NONE, logEndOffset),
                        tuple(flushedBucket, Errors.NONE, -1L),
                        tuple(missingBucket, Errors.UNKNOWN_TABLE_OR_BUCKET_EXCEPTION, -1L));
    }

    @Test
    void testPutIndexMinInSyncReplicasAndReplay() throws Exception {
        IndexTableInfo indexTable = createIndexTable(false);
        TableBucket targetBucket = new TableBucket(indexTable.getTableId(), 0);
        replicaManager.reconfigure(
                conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1));
        makeKvTableAsLeader(indexTable.getTableId(), indexTable.getTablePath(), 0);
        Replica leader = replicaManager.getReplicaOrException(targetBucket);
        PutIndexDataForBucket window = indexWindow(indexTable, targetBucket, 5L);
        PutIndexDataForBucket nextWindow = indexWindow(indexTable, targetBucket, 6L);
        assertThat(leader.putIndexRecordsToLeader(window)).isNotNull();
        long logEndOffset = leader.getLocalLogEndOffset();
        flushAndWait(leader.getKvTablet(), logEndOffset);

        replicaManager.reconfigure(
                conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2));
        assertThatThrownBy(() -> leader.putIndexRecordsToLeader(window))
                .isInstanceOf(NotEnoughReplicasException.class);
        assertThatThrownBy(() -> leader.putIndexRecordsToLeader(nextWindow))
                .isInstanceOf(NotEnoughReplicasException.class);
        assertThat(leader.getLocalLogEndOffset()).isEqualTo(logEndOffset);

        replicaManager.reconfigure(
                conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1));
        CompletableFuture<List<PutIndexResultForBucket>> replay = new CompletableFuture<>();
        replicaManager.putIndexRecords(30000, Collections.singletonList(window), replay::complete);
        assertThat(replay).isCompleted();
        assertThat(replay.join())
                .extracting(PutIndexResultForBucket::succeeded)
                .containsExactly(true);
        assertThat(leader.getLocalLogEndOffset()).isEqualTo(logEndOffset);
        CompletableFuture<List<PutIndexResultForBucket>> empty = new CompletableFuture<>();
        replicaManager.putIndexRecords(30000, Collections.emptyList(), empty::complete);
        assertThat(empty).isCompletedWithValue(Collections.emptyList());
    }

    private static PutIndexDataForBucket indexWindow(
            IndexTableInfo indexTable, TableBucket targetBucket, long windowEndOffset)
            throws Exception {
        KvRecordBatch records =
                DefaultKvRecordBatch.pointToByteBuffer(ByteBuffer.wrap(indexBatch(null, null)));
        return new PutIndexDataForBucket(
                targetBucket, indexTable.getMainTableId(), null, 0, windowEndOffset, records);
    }

    @ParameterizedTest
    @CsvSource({"false, 1", "false, 2", "true, 1", "true, 2"})
    void testTableMinInSyncReplicas(boolean primaryKey, int minInSyncReplicas) throws Exception {
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        Replica replica = makeReplicaWithMinInSyncReplicas(primaryKey, minInSyncReplicas);

        for (int globalMinInSyncReplicas : new int[] {2, 1, 3}) {
            conf.set(
                    ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, globalMinInSyncReplicas);
            assertThat(replica.isUnderMinIsr()).isEqualTo(minInSyncReplicas > 1);
            assertThat(replica.isAtMinIsr()).isEqualTo(minInSyncReplicas == 1);
            if (minInSyncReplicas == 1) {
                appendWithAllAcks(replica);
            } else {
                assertThatThrownBy(() -> appendWithAllAcks(replica))
                        .isInstanceOf(NotEnoughReplicasException.class);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInheritedMinInSyncReplicas(boolean primaryKey) throws Exception {
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        Replica replica;
        if (primaryKey) {
            replica =
                    makeKvReplica(
                            DATA1_PHYSICAL_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1));
            makeKvReplicaAsLeader(replica);
        } else {
            replica = makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
            makeLogReplicaAsLeader(replica);
        }

        assertThat(replica.isUnderMinIsr()).isTrue();
        assertThat(replica.isAtMinIsr()).isFalse();
        assertThatThrownBy(() -> appendWithAllAcks(replica))
                .isInstanceOf(NotEnoughReplicasException.class);

        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1);
        assertThat(replica.isUnderMinIsr()).isFalse();
        assertThat(replica.isAtMinIsr()).isTrue();
        appendWithAllAcks(replica);

        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        assertThat(replica.isUnderMinIsr()).isTrue();
        assertThatThrownBy(() -> appendWithAllAcks(replica))
                .isInstanceOf(NotEnoughReplicasException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testTableMinInSyncReplicasForHighWatermarkAndAcks(int minInSyncReplicas) throws Exception {
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        Replica replica = makeReplicaWithMinInSyncReplicas(false, minInSyncReplicas);
        LogAppendInfo append = replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 1);
        long requiredOffset = append.lastOffset() + 1;

        if (minInSyncReplicas == 1) {
            assertThat(replica.getLogTablet().getHighWatermark()).isEqualTo(requiredOffset);
            assertThat(replica.checkEnoughReplicasReachOffset(requiredOffset))
                    .isEqualTo(Tuple2.of(true, Errors.NONE));
        } else {
            assertThat(replica.getLogTablet().getHighWatermark()).isZero();
            assertThat(replica.checkEnoughReplicasReachOffset(requiredOffset))
                    .isEqualTo(Tuple2.of(false, Errors.NONE));
        }
    }

    @Override
    protected KvFlushScheduler createTestKvFlushScheduler(Configuration conf) {
        // Pass-through by default; individual tests call holdFlushes() when they need
        // deterministic control over the asynchronous KV flush.
        holdableKvFlushScheduler = new TestingHoldableKvFlushScheduler(conf);
        return holdableKvFlushScheduler;
    }

    @Test
    void testMakeLeader() throws Exception {
        Replica logReplica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
        // log table.
        assertThat(logReplica.isKvTable()).isFalse();
        assertThat(logReplica.getLogTablet()).isNotNull();
        assertThat(logReplica.getKvTablet()).isNull();
        makeLogReplicaAsLeader(logReplica);
        assertThat(logReplica.getLogTablet()).isNotNull();
        assertThat(logReplica.getKvTablet()).isNull();

        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1));
        // Kv table.
        assertThat(kvReplica.isKvTable()).isTrue();
        assertThat(kvReplica.getLogTablet()).isNotNull();
        makeKvReplicaAsLeader(kvReplica);
        assertThat(kvReplica.getLogTablet()).isNotNull();
        assertThat(kvReplica.getKvTablet()).isNotNull();
    }

    @Test
    void testGetOffsetRequiresLeader() throws Exception {
        Replica replica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));

        assertThat(replica.isLeader()).isFalse();
        assertThatThrownBy(
                        () ->
                                replica.getOffset(
                                        remoteLogManager,
                                        new ListOffsetsParam(
                                                -1, ListOffsetsParam.LATEST_OFFSET_TYPE, null)))
                .isInstanceOf(NotLeaderOrFollowerException.class);
    }

    @Test
    void testAppendRecordsToLeader() throws Exception {
        Replica logReplica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
        SchemaGetter schemaGetter = logReplica.getSchemaGetter();

        makeLogReplicaAsLeader(logReplica);

        MemoryLogRecords mr = genMemoryLogRecordsByObject(DATA1);
        LogAppendInfo appendInfo = logReplica.appendRecordsToLeader(mr, 0);
        assertThat(appendInfo.shallowCount()).isEqualTo(1);

        FetchParams fetchParams =
                new FetchParamsBuilder(
                                -1,
                                (int)
                                        conf.get(ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES)
                                                .getBytes())
                        .build();
        ProjectionPushdownCache projectionCache = new ProjectionPushdownCache();
        fetchParams.setCurrentFetch(
                DATA1_TABLE_ID,
                0,
                Integer.MAX_VALUE,
                schemaGetter,
                DEFAULT_COMPRESSION,
                null,
                projectionCache,
                Collections.emptyMap());
        LogReadInfo logReadInfo = logReplica.fetchRecords(fetchParams);
        assertLogRecordsEquals(
                DATA1_ROW_TYPE, logReadInfo.getFetchedData().getRecords(), DATA1, schemaGetter);

        // schema evolution.
        serverMetadataCache.updateLatestSchema(
                DATA1_TABLE_ID, new SchemaInfo(DATA2_SCHEMA, (short) 2));
        mr =
                createRecordsWithoutBaseLogOffset(
                        DATA2_ROW_TYPE,
                        2,
                        0,
                        System.currentTimeMillis(),
                        CURRENT_LOG_MAGIC_VALUE,
                        DATA2,
                        LogFormat.ARROW);
        appendInfo = logReplica.appendRecordsToLeader(mr, 0);
        assertThat(appendInfo.shallowCount()).isEqualTo(1);
        fetchParams.setCurrentFetch(
                DATA1_TABLE_ID,
                appendInfo.firstOffset(),
                Integer.MAX_VALUE,
                schemaGetter,
                DEFAULT_COMPRESSION,
                null,
                projectionCache,
                Collections.emptyMap());
        logReadInfo = logReplica.fetchRecords(fetchParams);
        assertLogRecordsEquals(
                2, DATA2_ROW_TYPE, logReadInfo.getFetchedData().getRecords(), DATA2, schemaGetter);

        // read with old schema id.
        assertLogRecordsEquals(
                DATA1_ROW_TYPE, logReadInfo.getFetchedData().getRecords(), DATA2, schemaGetter);
    }

    @Test
    void testBucketPhysicalStorageLocalLogSizeIncludesFollower() throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID, 1);
        Replica logReplica = makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, tableBucket);
        makeLogReplicaAsLeader(logReplica);
        logReplica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);

        Gauge<Long> localLogSizeGauge = getBucketLocalLogSizeGauge(logReplica);
        long localLogSize = logReplica.getLogTablet().logSize();
        assertThat(localLogSize).isPositive();
        assertThat(localLogSizeGauge.getValue()).isEqualTo(localLogSize);

        int followerLeaderEpoch = INITIAL_LEADER_EPOCH + 1;
        int newLeaderId = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, newLeaderId);
        logReplica.makeFollower(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH,
                        tableBucket,
                        replicas,
                        new LeaderAndIsr(
                                newLeaderId,
                                followerLeaderEpoch,
                                replicas,
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                followerLeaderEpoch),
                        3,
                        0L));

        assertThat(logReplica.isLeader()).isFalse();
        assertThat(localLogSizeGauge.getValue()).isEqualTo(localLogSize);
    }

    @Test
    void testPhysicalStorageLocalLogSizeIsScopedPerBucket() throws Exception {
        TableBucket firstTableBucket = new TableBucket(DATA1_TABLE_ID, 1);
        TableBucket secondTableBucket = new TableBucket(DATA1_TABLE_ID, 2);
        Replica firstReplica = makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, firstTableBucket);
        Replica secondReplica = makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, secondTableBucket);
        makeLeaderReplica(firstReplica, DATA1_TABLE_PATH, firstTableBucket, INITIAL_LEADER_EPOCH);
        makeLeaderReplica(secondReplica, DATA1_TABLE_PATH, secondTableBucket, INITIAL_LEADER_EPOCH);

        firstReplica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), 0);

        Gauge<Long> firstBucketGauge = getBucketLocalLogSizeGauge(firstReplica);
        Gauge<Long> secondBucketGauge = getBucketLocalLogSizeGauge(secondReplica);
        assertThat(firstBucketGauge.getValue())
                .isEqualTo(firstReplica.getLogTablet().logSize())
                .isGreaterThan(secondBucketGauge.getValue());
        assertThat(secondBucketGauge.getValue()).isEqualTo(secondReplica.getLogTablet().logSize());
        assertThat(firstReplica.bucketMetrics().getAllVariables())
                .containsEntry("partition", "")
                .containsEntry("bucket", "1");
        assertThat(secondReplica.bucketMetrics().getAllVariables())
                .containsEntry("partition", "")
                .containsEntry("bucket", "2");
    }

    @Test
    void testAppendRecordsWithOutOfOrderBatchSequence() throws Exception {
        Replica logReplica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
        makeLogReplicaAsLeader(logReplica);

        long writerId = 101L;

        // 1. append a batch with batchSequence = 0
        logReplica.appendRecordsToLeader(genMemoryLogRecordsWithWriterId(DATA1, writerId, 0, 0), 0);

        // manual advance time and remove expired writer, the state of writer 101 will be removed
        manualClock.advanceTime(Duration.ofHours(12));
        manualClock.advanceTime(Duration.ofSeconds(1));
        assertThat(logReplica.getLogTablet().writerStateManager().activeWriters().size())
                .isEqualTo(1);
        logReplica.getLogTablet().removeExpiredWriter(manualClock.milliseconds());
        assertThat(logReplica.getLogTablet().writerStateManager().activeWriters().size())
                .isEqualTo(0);

        // 2. try to append an out of ordered batch as leader, will throw
        // OutOfOrderSequenceException
        assertThatThrownBy(
                        () ->
                                logReplica.appendRecordsToLeader(
                                        genMemoryLogRecordsWithWriterId(DATA1, writerId, 2, 10), 0))
                .isInstanceOf(OutOfOrderSequenceException.class);
        assertThat(logReplica.getLocalLogEndOffset()).isEqualTo(10);

        // 3. try to append an out of ordered batch as follower
        logReplica.appendRecordsToFollower(genMemoryLogRecordsWithWriterId(DATA1, writerId, 2, 10));
        assertThat(logReplica.getLocalLogEndOffset()).isEqualTo(20);
    }

    @Test
    void testPartialPutRecordsToLeader() throws Exception {
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1));
        makeKvReplicaAsLeader(kvReplica);

        // two records in a batch with same key, should also generate +I/-U/+U
        KvRecordTestUtils.KvRecordFactory kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_ROW_TYPE);
        KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
                KvRecordTestUtils.KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);
        KvRecordBatch kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, null}),
                        kvRecordFactory.ofRecord("k1", new Object[] {2, null}),
                        kvRecordFactory.ofRecord("k2", new Object[] {3, null}));

        int[] targetColumns = new int[] {0};
        // put records
        putRecordsToLeader(kvReplica, kvRecords, targetColumns);

        targetColumns = new int[] {0, 1};
        kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {2, "aa"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {3, "bb2"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {3, "bb4"}));
        LogAppendInfo logAppendInfo = putRecordsToLeader(kvReplica, kvRecords, targetColumns);

        assertThat(logAppendInfo.lastOffset()).isEqualTo(9);

        MemoryLogRecords expected =
                logRecords(
                        4,
                        Arrays.asList(
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                // for k1
                                new Object[] {2, null},
                                new Object[] {2, "aa"},
                                // for k2
                                new Object[] {3, null},
                                new Object[] {3, "bb2"},
                                // for k2
                                new Object[] {3, "bb2"},
                                new Object[] {3, "bb4"}));

        assertThatLogRecords(fetchRecords(kvReplica, 4))
                .withSchema(DATA1_ROW_TYPE)
                .withSchemaGetter(kvReplica.getSchemaGetter())
                .isEqualTo(expected);
    }

    @Test
    void testFlushRechecksReplicationBoundAfterIsrExpansion() throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        Replica replica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket);
        makeKvReplicaAsLeader(replica);
        holdableKvFlushScheduler.holdFlushes();
        for (int i = 1; i <= 2; i++) {
            replica.putRecordsToLeader(
                    genKvRecordBatch(Tuple2.of("k" + i, new Object[] {i, "v"})),
                    null,
                    MergeMode.DEFAULT,
                    -1);
        }

        // The old ISR authorized a flush to 2. The new follower has only fetched through 1.
        int follower = TABLET_SERVER_ID + 1;
        List<Integer> expanded = Arrays.asList(TABLET_SERVER_ID, follower);
        replica.makeLeader(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        bucket,
                        expanded,
                        new LeaderAndIsr(
                                TABLET_SERVER_ID,
                                INITIAL_LEADER_EPOCH,
                                expanded,
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                INITIAL_LEADER_EPOCH + 1),
                        3,
                        0L));
        fetchRecords(replica, 1, follower);
        holdableKvFlushScheduler.runHeldFlushes();

        List<byte[]> keys = Arrays.asList("k1".getBytes(), "k2".getBytes());
        assertThat(replica.getKvTablet().getFlushedLogOffset()).isEqualTo(2);
        assertThat(replica.getLogHighWatermark()).isZero();
        assertThat(replica.getRowCount()).isZero();
        assertThat(replica.lookups(keys)).containsOnlyNulls();
        assertThat(replica.checkEnoughReplicasReachOffset(1))
                .isEqualTo(Tuple2.of(false, Errors.NONE));

        fetchRecords(replica, 2, follower);
        assertThat(replica.checkEnoughReplicasReachOffset(1))
                .isEqualTo(Tuple2.of(true, Errors.NONE));
        assertThat(replica.getLogHighWatermark()).isEqualTo(2);
        assertThat(replica.getRowCount()).isEqualTo(2);
        assertThat(replica.lookups(keys)).doesNotContainNull();
    }

    @Test
    void testHighWatermarkAdvancesToCompletedFlushOffsetBeforeNewerTarget() throws Exception {
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1));
        makeKvReplicaAsLeader(kvReplica);
        KvTablet kvTablet = checkNotNull(kvReplica.getKvTablet());

        KvRecordTestUtils.KvRecordFactory kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_ROW_TYPE);
        KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
                KvRecordTestUtils.KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);

        // Hold asynchronous flushes and detach the flush-complete listener, so the test controls
        // exactly which flush progress each high watermark attempt observes. The attempts under
        // test are the real ones performed by putRecordsToLeader.
        holdableKvFlushScheduler.holdFlushes();
        kvTablet.setFlushCompleteListener(null);

        // Write 1: LEO = 1 while the flush is held at 0, so the HW cannot advance yet.
        kvReplica.putRecordsToLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "a"})),
                null,
                MergeMode.DEFAULT,
                0);
        assertThat(kvReplica.getLocalLogEndOffset()).isEqualTo(1);
        assertThat(kvReplica.getLogHighWatermark()).isEqualTo(0);

        // Run the held flush synchronously: the flush target 1 is now fully materialized.
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(1);

        // Write 2 moves the HW candidate to 2 while the completed flush is still at 1. The HW
        // attempt during this write must advance the HW to the completed flush offset 1 instead
        // of returning without progress just because a newer candidate appeared.
        kvReplica.putRecordsToLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k2", new Object[] {2, "b"})),
                null,
                MergeMode.DEFAULT,
                0);
        assertThat(kvReplica.getLocalLogEndOffset()).isEqualTo(2);
        assertThat(kvReplica.getLogHighWatermark()).isEqualTo(1);

        // After the remaining flush completes, the next attempt publishes the final HW.
        holdableKvFlushScheduler.runHeldFlushes();
        assertThat(kvTablet.getFlushedLogOffset()).isEqualTo(2);
        List<byte[]> keys = Arrays.asList("k1".getBytes(), "k2".getBytes());
        List<ByteArraySlice> rows = kvReplica.lookups(keys);
        assertThat(rows.get(0)).isNotNull();
        assertThat(rows.get(1)).isNull();
        assertThat(kvReplica.getRowCount()).isEqualTo(1);
        kvReplica.putRecordsToLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k3", new Object[] {3, "c"})),
                null,
                MergeMode.DEFAULT,
                0);
        assertThat(kvReplica.getLogHighWatermark()).isEqualTo(2);
        assertThat(kvReplica.lookups(keys)).doesNotContainNull();
    }

    @Test
    void testPutRecordsToLeader() throws Exception {
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1));
        SchemaGetter schemaGetter = kvReplica.getSchemaGetter();
        makeKvReplicaAsLeader(kvReplica);

        // two records in a batch with same key, should also generate +I/-U/+U
        KvRecordTestUtils.KvRecordFactory kvRecordFactory =
                KvRecordTestUtils.KvRecordFactory.of(DATA1_ROW_TYPE);
        KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
                KvRecordTestUtils.KvRecordBatchFactory.of(DEFAULT_SCHEMA_ID);
        KvRecordBatch kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "a"}),
                        kvRecordFactory.ofRecord("k1", new Object[] {2, "b"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {3, "b1"}));
        LogAppendInfo logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(3);
        MemoryLogRecords expected =
                logRecords(
                        0L,
                        Arrays.asList(
                                ChangeType.INSERT,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.INSERT),
                        Arrays.asList(
                                new Object[] {1, "a"},
                                new Object[] {1, "a"},
                                new Object[] {2, "b"},
                                new Object[] {3, "b1"}));
        assertThatLogRecords(fetchRecords(kvReplica))
                .withSchema(DATA1_ROW_TYPE)
                .withSchemaGetter(kvReplica.getSchemaGetter())
                .isEqualTo(expected);
        int currentOffset = 4;

        // now, append another batch, it should also produce
        // delete & update_before & update_after message
        kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", null),
                        kvRecordFactory.ofRecord("k2", new Object[] {4, "b2"}),
                        kvRecordFactory.ofRecord("k2", new Object[] {5, "b4"}));
        logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(8);
        expected =
                logRecords(
                        currentOffset,
                        Arrays.asList(
                                ChangeType.DELETE,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER,
                                ChangeType.UPDATE_BEFORE,
                                ChangeType.UPDATE_AFTER),
                        Arrays.asList(
                                // for k1
                                new Object[] {2, "b"},
                                // for k2
                                new Object[] {3, "b1"},
                                new Object[] {4, "b2"},
                                // for k2
                                new Object[] {4, "b2"},
                                new Object[] {5, "b4"}));
        assertThatLogRecords(fetchRecords(kvReplica, currentOffset))
                .withSchema(DATA1_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .isEqualTo(expected);
        currentOffset += 5;

        // put for k1, delete for k2, put for k3; it should produce
        // +I for k1 since k1 has been deleted, -D for k2; +I for k3
        kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "a1"}),
                        kvRecordFactory.ofRecord("k2", null),
                        kvRecordFactory.ofRecord("k3", new Object[] {6, "b4"}));
        logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(11);
        expected =
                logRecords(
                        currentOffset,
                        Arrays.asList(ChangeType.INSERT, ChangeType.DELETE, ChangeType.INSERT),
                        Arrays.asList(
                                // for k1
                                new Object[] {1, "a1"},
                                // for k2
                                new Object[] {5, "b4"},
                                // for k3
                                new Object[] {6, "b4"}));
        assertThatLogRecords(fetchRecords(kvReplica, currentOffset))
                .withSchema(DATA1_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .isEqualTo(expected);
        currentOffset += 3;

        // delete k2 again, will produce a batch with empty record.
        kvRecords = kvRecordBatchFactory.ofRecords(kvRecordFactory.ofRecord("k2", null));
        logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(12);
        LogRecords logRecords = fetchRecords(kvReplica, currentOffset);
        Iterator<LogRecordBatch> iterator = logRecords.batches().iterator();
        assertThat(iterator.hasNext()).isTrue();
        LogRecordBatch batch = iterator.next();
        assertThat(batch.getRecordCount()).isEqualTo(0);
        currentOffset += 1;

        // delete k1 and put k1 again, should produce -D, +I
        kvRecords =
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord("k1", null),
                        kvRecordFactory.ofRecord("k1", new Object[] {1, "aaa"}));
        logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(14);
        expected =
                logRecords(
                        currentOffset,
                        Arrays.asList(ChangeType.DELETE, ChangeType.INSERT),
                        Arrays.asList(new Object[] {1, "a1"}, new Object[] {1, "aaa"}));
        assertThatLogRecords(fetchRecords(kvReplica, currentOffset))
                .withSchema(DATA1_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .isEqualTo(expected);

        // test schema change
        currentOffset += 2;
        short newSchemaId = 2;
        serverMetadataCache.updateLatestSchema(
                DATA1_TABLE_ID, new SchemaInfo(DATA2_SCHEMA, newSchemaId));
        KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory2 =
                KvRecordTestUtils.KvRecordBatchFactory.of(newSchemaId);
        KvRecordTestUtils.KvRecordFactory kvRecordFactory2 =
                KvRecordTestUtils.KvRecordFactory.of(DATA2_ROW_TYPE);
        kvRecords =
                kvRecordBatchFactory2.ofRecords(
                        kvRecordFactory2.ofRecord("k1", null),
                        kvRecordFactory2.ofRecord("k1", new Object[] {1, "aaaa", "bbb"}));
        logAppendInfo = putRecordsToLeader(kvReplica, kvRecords);
        assertThat(logAppendInfo.lastOffset()).isEqualTo(16);
        expected =
                logRecords(
                        (short) 2,
                        DATA2_ROW_TYPE,
                        currentOffset,
                        Arrays.asList(ChangeType.DELETE, ChangeType.INSERT),
                        Arrays.asList(
                                new Object[] {1, "aaa", null}, new Object[] {1, "aaaa", "bbb"}));
        assertThatLogRecords(fetchRecords(kvReplica, currentOffset))
                .withSchema(DATA2_ROW_TYPE)
                .withSchemaGetter(schemaGetter)
                .isEqualTo(expected);
    }

    @Test
    void testStalledIndexStopsOnDemotion() throws Exception {
        Replica replica = makeIndexedLeader();
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k", new Object[] {1, "v"})));
        Gauge<?> stalled =
                (Gauge<?>)
                        replica.tableMetrics()
                                .getIndexReplicationMetricGroup("by_b")
                                .getMetrics()
                                .get(MetricNames.INDEX_REPLICATION_MAX_NO_PROGRESS_TIME_MS);
        waitUntil(
                () -> {
                    manualClock.advanceTime(60, TimeUnit.SECONDS);
                    return stalled.getValue().equals(60000L);
                },
                Duration.ofSeconds(5),
                "The high watermark did not start the index stall timer");

        makeKvReplicaAsFollower(replica, INITIAL_LEADER_EPOCH + 1);
        assertThat(replica.tableMetrics().getIndexReplicationMetricGroup("by_b")).isNull();
    }

    @Test
    void testSnapshotNotificationSkipsOnlyIndexedMainTable() throws Exception {
        Replica main = makeIndexedLeader();
        makeKvTableAsLeader(INDEX_ID, INDEXED_PATH, 0);
        makeKvTableAsLeader(DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, 0);
        Replica index = replicaManager.getReplicaOrException(new TableBucket(INDEX_ID, 0));
        assertThat(index.getTableInfo().isIndexTable()).isTrue();
        Replica ordinary =
                replicaManager.getReplicaOrException(new TableBucket(DATA1_TABLE_ID_PK, 0));
        for (Replica replica : Arrays.asList(main, index, ordinary)) {
            makeKvReplicaAsFollower(replica, INITIAL_LEADER_EPOCH + 1);
            CompletableFuture<Void> notified = new CompletableFuture<>();
            replicaManager.notifyKvSnapshotOffset(
                    new NotifyKvSnapshotOffsetData(
                            replica.getTableBucket(), 7L, INITIAL_COORDINATOR_EPOCH),
                    response -> notified.complete(null));
            notified.get(10, TimeUnit.SECONDS);
            assertThat(replica.getLogTablet().getMinRetainOffset())
                    .isEqualTo(replica == main ? 0L : 7L);
        }
    }

    @ParameterizedTest
    @EnumSource(IndexVisibility.class)
    void testIndexedSnapshotRetention(IndexVisibility visibility, @TempDir File dir)
            throws Exception {
        TestSnapshotContext context = new TestSnapshotContext(dir.getPath());
        Replica replica = indexedLeader(context, visibility, false, 2);
        replica.updateAllIndexAckedOffset(1L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isZero();
        completeIndexedSnapshot(context, replica, 2L);
        boolean sync = visibility == IndexVisibility.SYNC;
        assertThat(replica.getLogTablet().getMinRetainOffset()).isEqualTo(sync ? 0L : 1L);
        replica.updateAllIndexAckedOffset(3L);
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(sync ? 2L : -1L);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(2L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isEqualTo(sync ? 0L : 2L);
    }

    @Test
    void testSyncOnlyAdvanceDoesNotReleaseWalOrSurviveDemotion(@TempDir File dir) throws Exception {
        Replica replica =
                indexedReplica(new TestSnapshotContext(dir.getPath()), IndexVisibility.SYNC, false);
        makeKvReplicaAsLeader(replica, 0);
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k1", new Object[] {1, "a"})));
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k2", new Object[] {2, "b"})));
        replica.updateAllIndexAckedOffset(1L);
        replica.updateIndexProgress(3L, 1L);
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(2L);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isZero();

        makeKvReplicaAsFollower(replica, 1);
        replica.updateIndexProgress(2L, 2L);
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(-1L);
        makeKvReplicaAsLeader(replica, 2);
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(1L);
    }

    @Test
    void testDemotionFencesPendingSnapshotCommit(@TempDir File dir) throws Exception {
        CyclicBarrier release = new CyclicBarrier(2);
        ExecutorService worker = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            TestSnapshotContext context =
                    new TestSnapshotContext(dir.getPath()) {
                        @Override
                        public CompletedKvSnapshotCommitter getCompletedSnapshotReporter() {
                            return (snapshot, coordinator, leader, previous, syncOffset) -> {
                                long retain =
                                        testKvSnapshotStore.commitKvSnapshot(
                                                snapshot,
                                                coordinator,
                                                leader,
                                                previous,
                                                syncOffset);
                                release.await(10, TimeUnit.SECONDS);
                                return retain;
                            };
                        }

                        @Override
                        public ExecutorService getAsyncOperationsThreadPool() {
                            return worker;
                        }
                    };
            Replica replica = indexedLeader(context, IndexVisibility.ASYNC, false, 2);
            replica.updateAllIndexAckedOffset(1L);
            assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
            context.scheduledExecutorService.triggerAllNonPeriodicTasks();
            context.testKvSnapshotStore.waitUntilSnapshotComplete(replica.getTableBucket(), 0);
            makeKvReplicaAsFollower(replica, 1);
            replica.updateAllIndexAckedOffset(2L);
            assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
            release.await(10, TimeUnit.SECONDS);
            worker.submit(() -> {}).get(10, TimeUnit.SECONDS);
            assertThat(replica.getLogTablet().getMinRetainOffset()).isZero();
        } finally {
            worker.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPromotionPreservesFetchedIndexProgress(boolean truncate, @TempDir File dir)
            throws Exception {
        TestSnapshotContext context = new TestSnapshotContext(dir.getPath());
        Replica replica = indexedLeader(context, IndexVisibility.ASYNC, false, 2);
        makeKvReplicaAsFollower(replica, 1);
        replica.updateFollowerWatermarks(0L, 2L);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(2L);
        if (truncate) {
            replica.truncateTo(1L);
            assertThat(replica.getLogHighWatermark()).isEqualTo(1L);
            assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
        }
        makeKvReplicaAsLeader(replica, 2);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(truncate ? 1L : 2L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isZero();
    }

    @Test
    void testLeaderReactivationRestoresSnapshotBoundAndKeepsIndexProgress(@TempDir File dir)
            throws Exception {
        TestSnapshotContext context = new TestSnapshotContext(dir.getPath());
        Replica replica = indexedLeader(context, IndexVisibility.ASYNC, false, 3);
        replica.updateAllIndexAckedOffset(1L);
        completeIndexedSnapshot(context, replica, 3L);
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k4", new Object[] {4, "d"})));

        makeKvReplicaAsLeader(replica, 1);
        LogTablet log = replica.getLogTablet();
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
        assertThat(log.getMinRetainOffset()).isEqualTo(1L);
        replica.updateAllIndexAckedOffset(2L);
        assertThat(log.getMinRetainOffset()).isEqualTo(2L);
        replica.updateAllIndexAckedOffset(4L);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(4L);
        assertThat(log.getMinRetainOffset()).isEqualTo(3L);
    }

    @Test
    void testIndexedRecoveryExcludesLakeHistory(@TempDir File dir) throws Exception {
        TestSnapshotContext context = new TestSnapshotContext(dir.getPath());
        Replica replica = indexedLeader(context, IndexVisibility.ASYNC, true, 1);
        context.scheduledExecutorService.triggerAllNonPeriodicTasks();
        context.testKvSnapshotStore.waitUntilSnapshotComplete(replica.getTableBucket(), 0);
        makeKvReplicaAsFollower(replica, 1);
        LogTablet log = replica.getLogTablet();
        replica.truncateFullyAndStartAt(1L);
        log.updateLakeLogStartOffset(0L);
        log.updateRemoteLogOffsets(1L, 2L, 2L);
        assertThat(log.logStartOffset()).isZero();
        assertThat(log.logStartOffsetExcludingLake()).isEqualTo(1L);
        makeKvReplicaAsLeader(replica, 2);
        assertThat(replica.getAllIndexAckedOffset()).isEqualTo(1L);
        assertThat(log.getMinRetainOffset()).isEqualTo(1L);
    }

    @Test
    void testIndexedRecoveryRejectsLogStartOffsetAboveHighWatermark(@TempDir File dir)
            throws Exception {
        Replica replica =
                indexedReplica(new TestSnapshotContext(dir.getPath()), IndexVisibility.ASYNC, true);
        replica.getLogTablet().updateLakeLogStartOffset(0L);
        replica.getLogTablet().updateRemoteLogOffsets(1L, 2L, 2L);
        assertThatThrownBy(() -> makeKvReplicaAsLeader(replica))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("WAL start offset 1 exceeds high watermark 0");
        assertThat(replica.getKvTablet()).isNull();
    }

    private Replica indexedLeader(
            TestSnapshotContext context, IndexVisibility visibility, boolean lake, int rows)
            throws Exception {
        Replica replica = indexedReplica(context, visibility, lake);
        makeKvReplicaAsLeader(replica, 0);
        for (int i = 1; i <= rows; i++) {
            putRecordsToLeader(
                    replica, genKvRecordBatch(Tuple2.of("k" + i, new Object[] {i, "v"})));
        }
        return replica;
    }

    private void completeIndexedSnapshot(TestSnapshotContext context, Replica replica, long offset)
            throws Exception {
        context.scheduledExecutorService.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                context.testKvSnapshotStore.waitUntilSnapshotComplete(replica.getTableBucket(), 0);
        assertThat(snapshot.getLogOffset()).isEqualTo(offset);
        context.scheduledExecutorService.triggerNextNonPeriodicScheduledTask(
                Duration.ofSeconds(10));
    }

    @Test
    void testDropLastSyncIndex(@TempDir File dir) throws Exception {
        TestSnapshotContext context = new TestSnapshotContext(dir.getPath());
        Schema async = indexedSchema(IndexVisibility.ASYNC);
        Replica replica =
                indexedReplica(
                        context,
                        Schema.newBuilder().fromSchema(async).index("sync", "b", "a").build(),
                        false);
        makeKvReplicaAsLeader(replica, 0);
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k", new Object[] {1, "v"})));
        completeIndexedSnapshot(context, replica, 1L);
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k2", new Object[] {2, "v"})));
        assertThat(replica.checkWriteAcknowledged(2, 1).f0).isFalse();
        replica.updateIndexProgress(2L, 0L);
        assertThat(replica.checkWriteAcknowledged(2, 1).f0).isTrue();
        replica.updateIndexProgress(2L, 2L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isZero();
        TableInfo old = replica.getTableInfo();
        replica.updateTableInfo(
                TableInfo.of(
                        old.getTablePath(),
                        old.getTableId(),
                        old.getSchemaId() + 1,
                        TableDescriptor.builder(old.toTableDescriptor()).schema(async).build(),
                        old.getRemoteDataDir(),
                        0,
                        0));
        replica.updateTableInfo(old);
        assertThat(replica.hasSyncIndexes()).isFalse();
        assertThat(replica.getSyncIndexAckedOffset()).isEqualTo(-1L);
        assertThat(replica.getLogTablet().getMinRetainOffset()).isOne();
    }

    private Replica indexedReplica(
            TestSnapshotContext context, IndexVisibility visibility, boolean lake)
            throws Exception {
        return indexedReplica(context, indexedSchema(visibility), lake);
    }

    private Replica indexedReplica(TestSnapshotContext context, Schema schema, boolean lake)
            throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(3, "a")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, lake)
                        .build();
        TableInfo info =
                TableInfo.of(
                        DATA1_TABLE_PATH_PK,
                        DATA1_TABLE_ID_PK,
                        DEFAULT_SCHEMA_ID,
                        descriptor,
                        conf.get(ConfigOptions.REMOTE_DATA_DIR),
                        0L,
                        0L);
        return makeReplica(
                DATA1_PHYSICAL_TABLE_PATH_PK,
                new TableBucket(DATA1_TABLE_ID_PK, 1),
                true,
                context,
                info);
    }

    @Test
    void testKvReplicaSnapshot(@TempDir File snapshotKvTabletDir) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);

        // create test context
        TestSnapshotContext testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath());
        ManuallyTriggeredScheduledExecutorService scheduledExecutorService =
                testKvSnapshotContext.scheduledExecutorService;
        TestingCompletedKvSnapshotCommitter kvSnapshotStore =
                testKvSnapshotContext.testKvSnapshotStore;

        // make a kv replica
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        makeKvReplicaAsLeader(kvReplica);
        KvRecordBatch kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k1", new Object[] {1, "a"}),
                        Tuple2.of("k1", new Object[] {2, "b"}),
                        Tuple2.of("k2", new Object[] {3, "b1"}));
        putRecordsToLeader(kvReplica, kvRecords);

        long uploadedBytesBefore = kvReplica.tableMetrics().remoteKvCopyBytes().getCount();
        // trigger one snapshot (task has been scheduled after becoming leader)
        scheduledExecutorService.triggerAllNonPeriodicTasks();

        // wait until the snapshot 0 success
        CompletedSnapshot completedSnapshot0 =
                kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 0);

        // check snapshot
        long expectedLogOffset = 4;
        List<Tuple2<byte[], byte[]>> expectedKeyValues =
                getKeyValuePairs(
                        genKvRecords(
                                Tuple2.of("k1", new Object[] {2, "b"}),
                                Tuple2.of("k2", new Object[] {3, "b1"})));
        KvTestUtils.checkSnapshot(completedSnapshot0, expectedKeyValues, expectedLogOffset);
        assertThat(kvReplica.tableMetrics().remoteKvCopyBytes().getCount())
                .isEqualTo(
                        uploadedBytesBefore
                                + completedSnapshot0.getKvSnapshotHandle().getIncrementalSize());

        // put some data again
        kvRecords =
                genKvRecordBatch(Tuple2.of("k2", new Object[] {4, "bk2"}), Tuple2.of("k1", null));
        putRecordsToLeader(kvReplica, kvRecords);

        // trigger next checkpoint
        scheduledExecutorService.triggerNextNonPeriodicScheduledTask(Duration.ofSeconds(30));
        // wait until the snapshot 1 success
        CompletedSnapshot completedSnapshot1 =
                kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 1);

        // check snapshot
        expectedLogOffset = 7;
        expectedKeyValues =
                getKeyValuePairs(genKvRecords(Tuple2.of("k2", new Object[] {4, "bk2"})));
        KvTestUtils.checkSnapshot(completedSnapshot1, expectedKeyValues, expectedLogOffset);
        assertThat(kvReplica.tableMetrics().remoteKvCopyBytes().getCount())
                .isEqualTo(
                        uploadedBytesBefore
                                + completedSnapshot0.getKvSnapshotHandle().getIncrementalSize()
                                + completedSnapshot1.getKvSnapshotHandle().getIncrementalSize());

        // check the snapshot should be incremental, with only one newly file
        KvTestUtils.checkSnapshotIncrementWithNewlyFiles(
                completedSnapshot1.getKvSnapshotHandle(),
                completedSnapshot0.getKvSnapshotHandle(),
                1);
        // now, make the replica as follower to make kv can be destroyed
        makeKvReplicaAsFollower(kvReplica, 1);

        // make a new kv replica
        testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath(), kvSnapshotStore);
        kvReplica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        scheduledExecutorService = testKvSnapshotContext.scheduledExecutorService;
        kvSnapshotStore = testKvSnapshotContext.testKvSnapshotStore;
        makeKvReplicaAsFollower(kvReplica, 1);

        // check the kv tablet should be null since it has become follower
        assertThat(kvReplica.getKvTablet()).isNull();

        // The local HW checkpoint is missing and the ISR cannot advance HW yet.
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 2);
        makeKvReplicaAsLeader(kvReplica, 2);
        verifyGetKeyValues(kvReplica.getKvTablet(), expectedKeyValues);
        assertThat(kvReplica.getRowCount()).isEqualTo(1);
        OpenScanResult scan = scannerManager.createScanner(kvReplica, null);
        assertThat(scan.getContext()).isNotNull();
        try {
            assertThat(scan.getLogOffset()).isEqualTo(expectedLogOffset);
            assertThat(scan.getContext().currentValue()).isEqualTo(expectedKeyValues.get(0).f1);
            scan.getContext().advance();
            assertThat(scan.getContext().isValid()).isFalse();
        } finally {
            scannerManager.removeScanner(scan.getContext());
        }
        assertThat(kvReplica.getLogHighWatermark()).isZero();

        // A same-epoch update recomputes HW without recovering the tablet again.
        conf.set(ConfigOptions.LOG_REPLICA_MIN_IN_SYNC_REPLICAS_NUMBER, 1);
        makeKvReplicaAsLeader(kvReplica, 2);
        assertThat(kvReplica.getLogHighWatermark()).isEqualTo(expectedLogOffset);

        // put some data
        kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k2", new Object[] {4, "bk21"}),
                        Tuple2.of("k3", new Object[] {5, "k3"}));
        putRecordsToLeader(kvReplica, kvRecords);

        // trigger another one snapshot (task has been scheduled after becoming leader)
        scheduledExecutorService.triggerAllNonPeriodicTasks();
        //  wait until the snapshot 2 success
        CompletedSnapshot completedSnapshot2 =
                kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 2);
        expectedLogOffset = 10;
        expectedKeyValues =
                getKeyValuePairs(
                        genKvRecords(
                                Tuple2.of("k2", new Object[] {4, "bk21"}),
                                Tuple2.of("k3", new Object[] {5, "k3"})));
        KvTestUtils.checkSnapshot(completedSnapshot2, expectedKeyValues, expectedLogOffset);
    }

    @Test
    void testSnapshotLookupFailurePreventsEmptyRecovery(@TempDir File snapshotDir)
            throws Exception {
        TestSnapshotContext context =
                new TestSnapshotContext(snapshotDir.getPath()) {
                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        return bucket -> {
                            throw new IOException("Snapshot metadata unavailable");
                        };
                    }
                };
        Replica replica =
                makeKvReplica(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        new TableBucket(DATA1_TABLE_ID_PK, 1),
                        context);
        assertThatThrownBy(() -> makeKvReplicaAsLeader(replica, 0))
                .isInstanceOf(KvStorageException.class)
                .hasRootCauseMessage("Snapshot metadata unavailable");
        assertThat(replica.getKvTablet()).isNull();
        assertThat(replica.getLocalLogEndOffset()).isZero();
    }

    @Test
    void testRecoveryMetadataFailurePreservesLiveKv(@TempDir File snapshotDir) throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        AtomicBoolean failLookup = new AtomicBoolean(false);
        ZooKeeperClient failingRemoteMetadata = spy(zkClient);
        doThrow(new IOException("Remote manifest metadata unavailable"))
                .when(failingRemoteMetadata)
                .getRemoteLogManifestHandle(bucket);
        TestSnapshotContext context =
                new TestSnapshotContext(snapshotDir.getPath()) {
                    @Override
                    public ZooKeeperClient getZooKeeperClient() {
                        return failingRemoteMetadata;
                    }

                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        FunctionWithException<TableBucket, CompletedSnapshot, Exception> provider =
                                super.getLatestCompletedSnapshotProvider();
                        return target -> {
                            if (failLookup.get()) {
                                throw new IOException("Snapshot metadata unavailable");
                            }
                            return provider.apply(target);
                        };
                    }
                };
        Replica replica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, context);
        makeKvReplicaAsLeader(replica, 0);
        putRecordsToLeader(replica, genKvRecordBatch(Tuple2.of("k1", new Object[] {1, "a"})));
        context.scheduledExecutorService.triggerAllNonPeriodicTasks();
        context.testKvSnapshotStore.waitUntilSnapshotComplete(bucket, 0);
        KvTablet liveKv = replica.getKvTablet();
        long logEndOffset = replica.getLocalLogEndOffset();
        failLookup.set(true);
        assertThatThrownBy(() -> makeKvReplicaAsLeader(replica, 1))
                .isInstanceOf(KvStorageException.class);
        assertThat(replica.getLeaderEpoch()).isZero();
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica.getKvTablet()).isSameAs(liveKv);
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(logEndOffset);
        verifyGetKeyValues(
                replica.getKvTablet(),
                getKeyValuePairs(genKvRecords(Tuple2.of("k1", new Object[] {1, "a"}))));
        failLookup.set(false);
        makeKvReplicaAsLeader(replica, 1);
        assertThat(replica.getLeaderEpoch()).isEqualTo(1);
        verifyGetKeyValues(
                replica.getKvTablet(),
                getKeyValuePairs(genKvRecords(Tuple2.of("k1", new Object[] {1, "a"}))));
    }

    @Test
    void testSnapshotOnlyRecoveryInitializesLogAfterDownload(@TempDir File snapshotDir)
            throws Exception {
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        TestSnapshotContext source = new TestSnapshotContext(snapshotDir.getPath());
        Replica producer = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, source);
        makeKvReplicaAsLeader(producer);
        putRecordsToLeader(producer, genKvRecordBatch(Tuple2.of("k1", new Object[] {1, "a"})));
        source.scheduledExecutorService.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                source.testKvSnapshotStore.waitUntilSnapshotComplete(bucket, 0);
        CompletedSnapshot external =
                new CompletedSnapshot(
                        bucket,
                        snapshot.getSnapshotID(),
                        snapshot.getSnapshotLocation(),
                        snapshot.getKvSnapshotHandle(),
                        10_017L,
                        snapshot.getRowCount(),
                        snapshot.getAutoIncIDRanges());
        makeKvReplicaAsFollower(producer, 1);
        producer.truncateFullyAndStartAt(0L);
        CountingZooKeeperClient recoveryClient = new CountingZooKeeperClient();
        AtomicBoolean failDownload = new AtomicBoolean(true);
        TestSnapshotContext context =
                new TestSnapshotContext(snapshotDir.getPath()) {
                    @Override
                    public ZooKeeperClient getZooKeeperClient() {
                        return recoveryClient;
                    }

                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        return ignored -> external;
                    }

                    @Override
                    public KvSnapshotDataDownloader getSnapshotDataDownloader() {
                        return new KvSnapshotDataDownloader(executorService) {
                            @Override
                            public void transferAllDataToDirectory(
                                    KvSnapshotDownloadSpec spec, CloseableRegistry registry)
                                    throws Exception {
                                if (failDownload.get()) {
                                    throw new IOException("Snapshot download unavailable");
                                }
                                super.transferAllDataToDirectory(spec, registry);
                            }
                        };
                    }
                };
        Replica replica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, context);
        assertThatThrownBy(() -> makeKvReplicaAsLeader(replica, 2))
                .isInstanceOf(KvStorageException.class);
        assertThat(replica.isLeader()).isFalse();
        assertThat(replica.getLocalLogEndOffset()).isZero();
        assertThat(replica.getLogHighWatermark()).isZero();
        assertThat(recoveryClient.tableReads).isZero();
        failDownload.set(false);
        makeKvReplicaAsLeader(replica, 3);
        assertThat(recoveryClient.tableReads).isOne();
        assertThat(replica.getLocalLogEndOffset()).isEqualTo(10_017L);
        assertThat(replica.getLogHighWatermark()).isEqualTo(10_017L);
        assertThat(replica.getLeaderEndOffsetSnapshot()).isEqualTo(10_017L);
        verifyGetKeyValues(
                replica.getKvTablet(),
                getKeyValuePairs(genKvRecords(Tuple2.of("k1", new Object[] {1, "a"}))));
    }

    @Test
    void testSnapshotUseLatestLeaderEpoch(@TempDir File snapshotKvTabletDir) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        // create test context
        ImmediateTriggeredScheduledExecutorService immediateTriggeredScheduledExecutorService =
                new ImmediateTriggeredScheduledExecutorService();
        TestSnapshotContext testKvSnapshotContext =
                new TestSnapshotContext(
                        snapshotKvTabletDir.getPath(), immediateTriggeredScheduledExecutorService);
        TestingCompletedKvSnapshotCommitter kvSnapshotStore =
                testKvSnapshotContext.testKvSnapshotStore;

        // make a kv replica
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        // now, make the replica as leader
        makeKvReplicaAsLeader(kvReplica, 0);
        KvRecordBatch kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k1", new Object[] {1, "a"}),
                        Tuple2.of("k2", new Object[] {2, "b"}));
        putRecordsToLeader(kvReplica, kvRecords);

        // make leader again with a new epoch, check the snapshot should use the new epoch
        immediateTriggeredScheduledExecutorService.reset();
        int latestLeaderEpoch = 1;
        int snapshot = 0;
        makeKvReplicaAsLeader(kvReplica, latestLeaderEpoch);
        kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, snapshot);
        assertThat(kvSnapshotStore.getSnapshotLeaderEpoch(tableBucket, snapshot))
                .isEqualTo(latestLeaderEpoch);
    }

    @Test
    void testTransientMissingSnapshotExceptionKeepsHealthySnapshot(
            @TempDir File snapshotKvTabletDir) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        TestSnapshotContext testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath());
        ManuallyTriggeredScheduledExecutorService scheduledExecutorService =
                testKvSnapshotContext.scheduledExecutorService;
        TestingCompletedKvSnapshotCommitter kvSnapshotStore =
                testKvSnapshotContext.testKvSnapshotStore;

        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        makeKvReplicaAsLeader(kvReplica);
        KvRecordBatch kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k1", new Object[] {1, "a"}),
                        Tuple2.of("k2", new Object[] {2, "b"}));
        putRecordsToLeader(kvReplica, kvRecords);

        scheduledExecutorService.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot = kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 0);
        assertThat(snapshot.getKvSnapshotHandle().getSharedKvFileHandles()).isNotEmpty();
        String existingSnapshotFilePath =
                snapshot.getKvSnapshotHandle()
                        .getSharedKvFileHandles()
                        .get(0)
                        .getKvFileHandle()
                        .getFilePath();
        FsPath existingSnapshotFile = new FsPath(existingSnapshotFilePath);
        assertThat(existingSnapshotFile.getFileSystem().exists(existingSnapshotFile)).isTrue();

        makeKvReplicaAsFollower(kvReplica, 1);

        AtomicBoolean failNextDownload = new AtomicBoolean(true);
        List<Long> attemptedSnapshotIds = new ArrayList<>();
        List<Long> brokenSnapshotIds = new ArrayList<>();
        testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath(), kvSnapshotStore) {
                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                                snapshotProvider = super.getLatestCompletedSnapshotProvider();
                        return bucket -> {
                            CompletedSnapshot latestSnapshot = snapshotProvider.apply(bucket);
                            if (latestSnapshot != null) {
                                attemptedSnapshotIds.add(latestSnapshot.getSnapshotID());
                            }
                            return latestSnapshot;
                        };
                    }

                    @Override
                    public KvSnapshotDataDownloader getSnapshotDataDownloader() {
                        return new KvSnapshotDataDownloader(executorService) {
                            @Override
                            public void transferAllDataToDirectory(
                                    KvSnapshotDownloadSpec downloadSpec,
                                    CloseableRegistry closeableRegistry)
                                    throws Exception {
                                if (failNextDownload.compareAndSet(true, false)) {
                                    throw new IOException(
                                            "Fail to download kv snapshot.",
                                            new FileNotFoundException(
                                                    "File does not exist: "
                                                            + existingSnapshotFilePath));
                                }
                                super.transferAllDataToDirectory(downloadSpec, closeableRegistry);
                            }
                        };
                    }

                    @Override
                    public void handleSnapshotBroken(CompletedSnapshot snapshot) throws Exception {
                        brokenSnapshotIds.add(snapshot.getSnapshotID());
                        super.handleSnapshotBroken(snapshot);
                    }
                };
        kvReplica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        makeKvReplicaAsLeader(kvReplica, 2);

        assertThat(failNextDownload).isFalse();
        assertThat(attemptedSnapshotIds).containsExactly(0L, 0L);
        assertThat(brokenSnapshotIds).isEmpty();
        assertThat(kvSnapshotStore.getLatestCompletedSnapshot(tableBucket).getSnapshotID())
                .isEqualTo(0);
        assertThat(existingSnapshotFile.getFileSystem().exists(existingSnapshotFile)).isTrue();
        assertThat(kvReplica.getKvTablet()).isNotNull();
        verifyGetKeyValues(
                kvReplica.getKvTablet(),
                getKeyValuePairs(
                        genKvRecords(
                                Tuple2.of("k1", new Object[] {1, "a"}),
                                Tuple2.of("k2", new Object[] {2, "b"}))));
    }

    @Test
    void testBrokenSnapshotRecovery(@TempDir File snapshotKvTabletDir) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);

        // create test context with custom snapshot store
        TestSnapshotContext testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath());
        ManuallyTriggeredScheduledExecutorService scheduledExecutorService =
                testKvSnapshotContext.scheduledExecutorService;
        TestingCompletedKvSnapshotCommitter kvSnapshotStore =
                testKvSnapshotContext.testKvSnapshotStore;

        // create a replica and make it leader
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        makeKvReplicaAsLeader(kvReplica);

        // put initial data and create first snapshot
        KvRecordBatch kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k1", new Object[] {1, "a"}),
                        Tuple2.of("k2", new Object[] {2, "b"}));
        putRecordsToLeader(kvReplica, kvRecords);

        // trigger first snapshot (task has been scheduled after becoming leader)
        scheduledExecutorService.triggerAllNonPeriodicTasks();
        kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 0);

        // put more data and create second snapshot
        kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k1", new Object[] {3, "c"}),
                        Tuple2.of("k3", new Object[] {4, "d"}));
        putRecordsToLeader(kvReplica, kvRecords);

        // trigger second snapshot (may need to wait the task being scheduled)
        scheduledExecutorService.triggerNextNonPeriodicScheduledTask(Duration.ofSeconds(30));
        CompletedSnapshot snapshot1 = kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 1);

        // put more data and create third snapshot (this will be the broken one)
        kvRecords =
                genKvRecordBatch(
                        Tuple2.of("k4", new Object[] {5, "e"}),
                        Tuple2.of("k5", new Object[] {6, "f"}));
        putRecordsToLeader(kvReplica, kvRecords);

        // trigger third snapshot (may need to wait the task being scheduled)
        scheduledExecutorService.triggerNextNonPeriodicScheduledTask(Duration.ofSeconds(30));
        CompletedSnapshot snapshot2 = kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 2);

        // verify that snapshot2 is the latest one before we break it
        assertThat(kvSnapshotStore.getLatestCompletedSnapshot(tableBucket).getSnapshotID())
                .isEqualTo(2);

        Set<String> sharedFilePathsUsedByBothSnapshots =
                snapshot1.getKvSnapshotHandle().getSharedKvFileHandles().stream()
                        .map(handle -> handle.getKvFileHandle().getFilePath())
                        .collect(Collectors.toSet());
        sharedFilePathsUsedByBothSnapshots.retainAll(
                snapshot2.getKvSnapshotHandle().getSharedKvFileHandles().stream()
                        .map(handle -> handle.getKvFileHandle().getFilePath())
                        .collect(Collectors.toSet()));
        assertThat(sharedFilePathsUsedByBothSnapshots).isNotEmpty();
        for (String sharedFilePath : sharedFilePathsUsedByBothSnapshots) {
            FsPath path = new FsPath(sharedFilePath);
            assertThat(path.getFileSystem().exists(path)).isTrue();
        }

        // Simulate snapshot corruption by deleting only one private file while its metadata and
        // shared files remain intact.
        assertThat(snapshot2.getKvSnapshotHandle().getPrivateFileHandles()).isNotEmpty();
        snapshot2.getKvSnapshotHandle().getPrivateFileHandles().get(0).getKvFileHandle().discard();
        assertThat(kvSnapshotStore.getLatestCompletedSnapshot(tableBucket).getSnapshotID())
                .isEqualTo(2);

        // make the replica follower to destroy the current kv tablet
        makeKvReplicaAsFollower(kvReplica, 1);

        // create a new replica with the same snapshot context
        // During initialization, it will try to use snapshot2 but find it broken,
        // then handle the broken snapshot and fall back to snapshot1
        List<Long> attemptedSnapshotIds = new ArrayList<>();
        testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDir.getPath(), kvSnapshotStore) {
                    @Override
                    public FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                            getLatestCompletedSnapshotProvider() {
                        FunctionWithException<TableBucket, CompletedSnapshot, Exception>
                                snapshotProvider = super.getLatestCompletedSnapshotProvider();
                        return bucket -> {
                            CompletedSnapshot snapshot = snapshotProvider.apply(bucket);
                            if (snapshot != null) {
                                attemptedSnapshotIds.add(snapshot.getSnapshotID());
                            }
                            return snapshot;
                        };
                    }

                    @Override
                    public void handleSnapshotBroken(CompletedSnapshot snapshot) throws Exception {
                        testKvSnapshotStore.removeSnapshot(
                                snapshot.getTableBucket(), snapshot.getSnapshotID());
                        snapshot.discardAsync(Executors.directExecutor()).get();
                    }
                };
        kvReplica = makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);

        // make it leader again - this should trigger the broken snapshot recovery logic
        // The system should detect that snapshot2 files are missing, clean up its metadata,
        // and successfully recover using snapshot1
        makeKvReplicaAsLeader(kvReplica, 2);

        // verify that KvTablet is successfully initialized despite the broken snapshot
        assertThat(kvReplica.getKvTablet()).isNotNull();
        KvTablet kvTablet = kvReplica.getKvTablet();

        assertThat(attemptedSnapshotIds).containsExactly(2L, 1L);
        assertThat(kvSnapshotStore.getLatestCompletedSnapshot(tableBucket).getSnapshotID())
                .isEqualTo(1);
        for (String sharedFilePath : sharedFilePathsUsedByBothSnapshots) {
            FsPath path = new FsPath(sharedFilePath);
            assertThat(path.getFileSystem().exists(path)).isTrue();
        }

        // Snapshot1 is restored after snapshot2 is discarded.
        List<Tuple2<byte[], byte[]>> expectedKeyValues =
                getKeyValuePairs(
                        genKvRecords(
                                Tuple2.of("k1", new Object[] {3, "c"}),
                                Tuple2.of("k2", new Object[] {2, "b"}),
                                Tuple2.of("k3", new Object[] {4, "d"})));
        verifyGetKeyValues(kvTablet, expectedKeyValues);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 4})
    void testAutoIncrementIdsRemainUniqueAfterSnapshotRecovery(
            int lastKeyBeforeRecovery, @TempDir File snapshotDir) throws Exception {
        TablePath path = new TestTableNames().tablePath("test_db", "auto_inc_recovery");
        long tableId =
                registerTableInZkClient(
                        path,
                        DATA3_SCHEMA_PK_AUTO_INC,
                        150005L,
                        Collections.singletonList("a"),
                        Collections.singletonMap(
                                ConfigOptions.TABLE_AUTO_INCREMENT_CACHE_SIZE.key(), "2"));
        TableBucket bucket = new TableBucket(tableId, 0);
        TestSnapshotContext context = new TestSnapshotContext(snapshotDir.getPath());
        TableInfo tableInfo = TabletManagerBase.getTableInfo(zkClient, path);
        Replica replica = makeReplica(PhysicalTablePath.of(path), bucket, true, context, tableInfo);
        makeLeaderReplica(replica, path, bucket, INITIAL_LEADER_EPOCH);

        // The snapshot has one unused ID in the first segment [1, 2].
        putAutoIncrementKey(replica, 1);
        context.scheduledExecutorService.triggerAllNonPeriodicTasks();
        CompletedSnapshot snapshot =
                context.testKvSnapshotStore.waitUntilSnapshotComplete(bucket, 0);
        assertThat(snapshot.getLogOffset()).isEqualTo(1);

        // Replay up to the end of the first segment, partway through the next, or its end.
        for (int key = 2; key <= lastKeyBeforeRecovery; key++) {
            putAutoIncrementKey(replica, key);
        }
        waitUntil(
                () -> replica.getLogHighWatermark() == lastKeyBeforeRecovery,
                Duration.ofSeconds(10),
                "Waiting for WAL writes to commit");
        makeLeaderReplica(replica, path, bucket, INITIAL_LEADER_EPOCH + 1);

        // Write past the next segment boundary to expose any overlap with the counter.
        for (int key = lastKeyBeforeRecovery + 1; key <= 7; key++) {
            putAutoIncrementKey(replica, key);
        }
        ValueDecoder decoder =
                new ValueDecoder(
                        replica.getSchemaGetter(), tableInfo.getTableConfig().getKvFormat());
        assertThat(replica.getKvTablet().limitScan(7))
                .extracting(value -> decoder.decodeValue(value.toByteArray()).row.getLong(2))
                .as("Auto-increment IDs after snapshot recovery")
                .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L, 7L);
    }

    @Test
    void testRestore(@TempDir Path snapshotKvTabletDirPath) throws Exception {
        TableBucket tableBucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        TestSnapshotContext testKvSnapshotContext =
                new TestSnapshotContext(snapshotKvTabletDirPath.toString());
        ManuallyTriggeredScheduledExecutorService scheduledExecutorService =
                testKvSnapshotContext.scheduledExecutorService;
        TestingCompletedKvSnapshotCommitter kvSnapshotStore =
                testKvSnapshotContext.testKvSnapshotStore;

        // make a kv replica
        Replica kvReplica =
                makeKvReplica(DATA1_PHYSICAL_TABLE_PATH_PK, tableBucket, testKvSnapshotContext);
        makeKvReplicaAsLeader(kvReplica);
        putRecordsToLeader(
                kvReplica,
                DataTestUtils.genKvRecordBatch(new Object[] {1, "a"}, new Object[] {2, "b"}));
        makeKvReplicaAsFollower(kvReplica, 1);

        // make a kv replica again, should restore from log
        makeKvReplicaAsLeader(kvReplica, 2);
        assertThat(kvReplica.getKvTablet()).isNotNull();
        KvTablet kvTablet = kvReplica.getKvTablet();

        // check result
        List<Tuple2<byte[], byte[]>> expectedKeyValues =
                getKeyValuePairs(genKvRecords(new Object[] {1, "a"}, new Object[] {2, "b"}));
        verifyGetKeyValues(kvTablet, expectedKeyValues);

        // trigger first snapshot (task has been scheduled after becoming leader)
        scheduledExecutorService.triggerAllNonPeriodicTasks();
        // wait until the snapshot success
        kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 0);

        // write data again
        putRecordsToLeader(
                kvReplica,
                DataTestUtils.genKvRecordBatch(new Object[] {2, "bbb"}, new Object[] {3, "c"}));

        // restore again
        makeKvReplicaAsLeader(kvReplica, 3);
        expectedKeyValues =
                getKeyValuePairs(
                        genKvRecords(
                                new Object[] {1, "a"},
                                new Object[] {2, "bbb"},
                                new Object[] {3, "c"}));
        kvTablet = kvReplica.getKvTablet();
        verifyGetKeyValues(kvTablet, expectedKeyValues);

        // test recover with schema evolution.
        short newSchemaId = 2;
        // trigger second snapshot (task has been scheduled after becoming leader again)
        scheduledExecutorService.triggerAllNonPeriodicTasks();
        // wait until the snapshot success
        kvSnapshotStore.waitUntilSnapshotComplete(tableBucket, 1);
        // write data with old schema
        putRecordsToLeader(
                kvReplica,
                DataTestUtils.genKvRecordBatch(new Object[] {4, "555"}, new Object[] {3, "d"}));
        // update schema.
        zkClient.registerSchema(DATA1_TABLE_PATH_PK, DATA2_SCHEMA, newSchemaId);
        serverMetadataCache.updateLatestSchema(
                DATA1_TABLE_ID, new SchemaInfo(DATA2_SCHEMA, newSchemaId));
        // write data with new schema
        putRecordsToLeader(
                kvReplica,
                DataTestUtils.genKvRecordBatch(
                        newSchemaId,
                        DATA2_ROW_TYPE,
                        new Object[] {5, "555", "666"},
                        new Object[] {4, "555", "666"}));
        expectedKeyValues =
                getKeyValuePairs(genKvRecords(new Object[] {1, "a"}, new Object[] {2, "bbb"}));
        expectedKeyValues.addAll(
                getKeyValuePairs(
                        newSchemaId,
                        genKvRecords(
                                DATA2_ROW_TYPE,
                                new Object[] {3, "d", null},
                                new Object[] {4, "555", "666"},
                                new Object[] {5, "555", "666"})));
        // restore again and apply the schema.
        makeKvReplicaAsLeader(kvReplica, 4);
        kvTablet = kvReplica.getKvTablet();
        verifyGetKeyValues(kvTablet, expectedKeyValues);
    }

    @Test
    void testPendingRecordsLagStartsFromNewBacklogAfterIdle() throws Exception {
        Replica logReplica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
        makeLogReplicaAsLeader(logReplica);
        updateTableConfig(logReplica, ConfigOptions.TABLE_DATALAKE_ENABLED, "true");

        long initialTimestamp = manualClock.milliseconds();
        MemoryLogRecords firstBatch =
                createRecordsWithoutBaseLogOffset(
                        DATA1_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0,
                        initialTimestamp,
                        CURRENT_LOG_MAGIC_VALUE,
                        DATA1,
                        LogFormat.ARROW);
        logReplica.appendRecordsToLeader(firstBatch, 0);
        logReplica.getLogTablet().updateHighWatermark(logReplica.getLocalLogEndOffset());
        logReplica.getLogTablet().updateLakeLogEndOffset(logReplica.getLocalLogEndOffset());
        logReplica.getLogTablet().updateLakeMaxTimestamp(initialTimestamp);

        assertThat(getLakeTieringGaugeValue(logReplica, MetricNames.LAKE_PENDING_RECORDS_LAG))
                .isZero();

        manualClock.advanceTime(Duration.ofMinutes(10));
        long newBatchTimestamp = manualClock.milliseconds();
        MemoryLogRecords secondBatch =
                createRecordsWithoutBaseLogOffset(
                        DATA1_ROW_TYPE,
                        DEFAULT_SCHEMA_ID,
                        0,
                        newBatchTimestamp,
                        CURRENT_LOG_MAGIC_VALUE,
                        DATA1,
                        LogFormat.ARROW);
        logReplica.appendRecordsToLeader(secondBatch, 0);
        logReplica.getLogTablet().updateHighWatermark(logReplica.getLocalLogEndOffset());

        assertThat(getLakeTieringGaugeValue(logReplica, MetricNames.LOG_LAKE_TIMESTAMP_LAG))
                .isEqualTo(Duration.ofMinutes(10).toMillis());
        assertThat(getLakeTieringGaugeValue(logReplica, MetricNames.LAKE_PENDING_RECORDS_LAG))
                .isZero();
        assertThat(logReplica.getLogTablet().getEstimatedPendingStartTimeMs())
                .isEqualTo(manualClock.milliseconds());

        manualClock.advanceTime(Duration.ofSeconds(5));
        assertThat(getLakeTieringGaugeValue(logReplica, MetricNames.LAKE_PENDING_RECORDS_LAG))
                .isEqualTo(Duration.ofSeconds(5).toMillis());
    }

    @Test
    void testUpdateTableInfoChangesDataLakeEnabled() throws Exception {
        Replica logReplica =
                makeLogReplica(DATA1_PHYSICAL_TABLE_PATH, new TableBucket(DATA1_TABLE_ID, 1));
        makeLogReplicaAsLeader(logReplica);

        // initial state should be false
        assertThat(logReplica.getLogTablet().isDataLakeEnabled()).isFalse();

        // update to true
        updateTableConfig(logReplica, ConfigOptions.TABLE_DATALAKE_ENABLED, "true");
        assertThat(logReplica.getLogTablet().isDataLakeEnabled()).isTrue();

        // update with same value should not change anything (no-op)
        updateTableConfig(logReplica, ConfigOptions.TABLE_DATALAKE_ENABLED, "true");
        assertThat(logReplica.getLogTablet().isDataLakeEnabled()).isTrue();

        // update to false
        updateTableConfig(logReplica, ConfigOptions.TABLE_DATALAKE_ENABLED, "false");
        assertThat(logReplica.getLogTablet().isDataLakeEnabled()).isFalse();
    }

    @SuppressWarnings("unchecked")
    private long getLakeTieringGaugeValue(Replica replica, String metricName) {
        MetricGroup lakeTieringMetricGroup = replica.bucketMetrics().addGroup("lakeTiering");
        Gauge<Long> gauge =
                (Gauge<Long>)
                        ((AbstractMetricGroup) lakeTieringMetricGroup).getMetrics().get(metricName);
        return gauge.getValue();
    }

    @SuppressWarnings("unchecked")
    private Gauge<Long> getBucketLocalLogSizeGauge(Replica replica) {
        MetricGroup physicalStorageMetricGroup =
                replica.bucketMetrics().addGroup("physicalStorage");
        return (Gauge<Long>)
                ((AbstractMetricGroup) physicalStorageMetricGroup)
                        .getMetrics()
                        .get(MetricNames.BUCKET_PHYSICAL_STORAGE_LOCAL_LOG_SIZE);
    }

    private void makeLogReplicaAsLeader(Replica replica) throws Exception {
        makeLeaderReplica(
                replica,
                DATA1_TABLE_PATH,
                new TableBucket(DATA1_TABLE_ID, 1),
                INITIAL_LEADER_EPOCH);
    }

    private void makeKvReplicaAsLeader(Replica replica) throws Exception {
        makeLeaderReplica(
                replica,
                DATA1_TABLE_PATH_PK,
                new TableBucket(DATA1_TABLE_ID_PK, 1),
                INITIAL_LEADER_EPOCH);
    }

    private void makeKvReplicaAsLeader(Replica replica, int leaderEpoch) throws Exception {
        makeLeaderReplica(
                replica, DATA1_TABLE_PATH_PK, new TableBucket(DATA1_TABLE_ID_PK, 1), leaderEpoch);
    }

    private void makeKvReplicaAsFollower(Replica replica, int leaderEpoch) {
        int newLeaderId = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, newLeaderId);
        replica.makeFollower(
                new NotifyLeaderAndIsrData(
                        replica.getPhysicalTablePath(),
                        replica.getTableBucket(),
                        replicas,
                        new LeaderAndIsr(
                                newLeaderId,
                                leaderEpoch,
                                replicas,
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                // we also use the leader epoch as bucket epoch
                                leaderEpoch),
                        3,
                        0L));
        assertThat(replica.isLeader()).isFalse();
    }

    private void makeLeaderReplica(
            Replica replica, TablePath tablePath, TableBucket tableBucket, int leaderEpoch)
            throws Exception {
        replica.makeLeader(
                new NotifyLeaderAndIsrData(
                        PhysicalTablePath.of(tablePath),
                        tableBucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                TABLET_SERVER_ID,
                                leaderEpoch,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                INITIAL_COORDINATOR_EPOCH,
                                // we also use the leader epoch as bucket epoch
                                leaderEpoch),
                        3,
                        0L));
    }

    private static LogRecords fetchRecords(Replica replica) throws IOException {
        return fetchRecords(replica, 0);
    }

    private static LogRecords fetchRecords(Replica replica, long offset) throws IOException {
        return fetchRecords(replica, offset, -1);
    }

    private static LogRecords fetchRecords(Replica replica, long offset, int follower)
            throws IOException {
        FetchParams fetchParams = new FetchParamsBuilder(follower, Integer.MAX_VALUE).build();
        fetchParams.setCurrentFetch(
                replica.getTableBucket().getTableId(),
                offset,
                Integer.MAX_VALUE,
                replica.getSchemaGetter(),
                DEFAULT_COMPRESSION,
                null,
                new ProjectionPushdownCache(),
                Collections.emptyMap());
        LogReadInfo logReadInfo = replica.fetchRecords(fetchParams);
        return logReadInfo.getFetchedData().getRecords();
    }

    private static MemoryLogRecords logRecords(
            long baseOffset, List<ChangeType> changeTypes, List<Object[]> values) throws Exception {
        return logRecords(DEFAULT_SCHEMA_ID, DATA1_ROW_TYPE, baseOffset, changeTypes, values);
    }

    private static MemoryLogRecords logRecords(
            short schemaId,
            RowType rowType,
            long baseOffset,
            List<ChangeType> changeTypes,
            List<Object[]> values)
            throws Exception {
        return createBasicMemoryLogRecords(
                rowType,
                schemaId,
                baseOffset,
                -1L,
                CURRENT_LOG_MAGIC_VALUE,
                NO_WRITER_ID,
                NO_BATCH_SEQUENCE,
                changeTypes,
                values,
                LogFormat.ARROW,
                DEFAULT_COMPRESSION);
    }

    private void putAutoIncrementKey(Replica replica, int key) throws Exception {
        putRecordsToLeader(
                replica,
                genKvRecordBatch(DEFAULT_SCHEMA_ID, DATA3_KEY_TYPE, new Object[] {key}),
                new int[] {0});
    }

    private LogAppendInfo putRecordsToLeader(
            Replica replica, KvRecordBatch kvRecords, int[] targetColumns) throws Exception {
        // Use DEFAULT mode as default for tests
        LogAppendInfo logAppendInfo =
                replica.putRecordsToLeader(kvRecords, targetColumns, MergeMode.DEFAULT, 0);
        KvTablet kvTablet = checkNotNull(replica.getKvTablet());
        // flush to make data visible
        flushAndWait(kvTablet, replica.getLocalLogEndOffset());
        return logAppendInfo;
    }

    private Replica makeReplicaWithMinInSyncReplicas(boolean primaryKey, int minInSyncReplicas)
            throws Exception {
        TableInfo tableInfo = primaryKey ? DATA1_TABLE_INFO_PK : DATA1_TABLE_INFO;
        Map<String, String> properties = new HashMap<>(tableInfo.getProperties().toMap());
        properties.put(
                ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS.key(), String.valueOf(minInSyncReplicas));
        TableInfo initialTableInfo =
                TableInfo.of(
                        tableInfo.getTablePath(),
                        tableInfo.getTableId(),
                        tableInfo.getSchemaId(),
                        tableInfo.toTableDescriptor().withProperties(properties),
                        tableInfo.getRemoteDataDir(),
                        tableInfo.getCreatedTime(),
                        tableInfo.getModifiedTime());
        Replica replica =
                makeReplica(
                        PhysicalTablePath.of(tableInfo.getTablePath()),
                        new TableBucket(tableInfo.getTableId(), 1),
                        primaryKey,
                        null,
                        initialTableInfo);
        if (primaryKey) {
            makeKvReplicaAsLeader(replica);
        } else {
            makeLogReplicaAsLeader(replica);
        }
        return replica;
    }

    private void appendWithAllAcks(Replica replica) throws Exception {
        if (replica.isKvTable()) {
            replica.putRecordsToLeader(
                    genKvRecordBatch(new Object[] {1, "a"}), null, MergeMode.DEFAULT, -1);
        } else {
            replica.appendRecordsToLeader(genMemoryLogRecordsByObject(DATA1), -1);
        }
    }

    private LogAppendInfo putRecordsToLeader(Replica replica, KvRecordBatch kvRecords)
            throws Exception {
        return putRecordsToLeader(replica, kvRecords, null);
    }

    private void verifyGetKeyValues(
            KvTablet kvTablet, List<Tuple2<byte[], byte[]>> expectedKeyValues) throws IOException {
        List<byte[]> keys = new ArrayList<>();
        List<byte[]> expectValues = new ArrayList<>();
        for (Tuple2<byte[], byte[]> expectedKeyValue : expectedKeyValues) {
            keys.add(expectedKeyValue.f0);
            expectValues.add(expectedKeyValue.f1);
        }
        assertThat(
                        kvTablet.multiGet(keys).stream()
                                .map(ByteArraySlice::toByteArray)
                                .collect(Collectors.toList()))
                .containsExactlyElementsOf(expectValues);
    }

    /** A scheduledExecutorService that will execute the scheduled task immediately. */
    private static class ImmediateTriggeredScheduledExecutorService
            extends ManuallyTriggeredScheduledExecutorService {
        private boolean isScheduled = false;

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            // we only schedule task for once, if has scheduled, return null to skip schedule
            // the task
            if (isScheduled) {
                return null;
            }
            isScheduled = true;
            ScheduledFuture<?> scheduledFuture = super.schedule(command, delay, unit);
            triggerNonPeriodicScheduledTask();
            return scheduledFuture;
        }

        public void reset() {
            isScheduled = false;
        }
    }
}
