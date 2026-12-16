/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.tablet;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.ConsumerGroupOwnerNotAvailableException;
import org.apache.fluss.exception.InvalidConsumerGroupIdException;
import org.apache.fluss.exception.InvalidPartitionException;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.exception.UnknownTableOrBucketException;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.GroupId;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.rpc.entity.LookupResultForBucket;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.CommitConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.DeleteConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FindConsumerGroupOwnerRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsRequest;
import org.apache.fluss.rpc.messages.GetConsumerOffsetsResponse;
import org.apache.fluss.rpc.messages.LimitScanRequest;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetRequest;
import org.apache.fluss.rpc.messages.NotifyLakeTableOffsetResponse;
import org.apache.fluss.rpc.messages.PbCommitConsumerOffsetsResponseBucket;
import org.apache.fluss.rpc.messages.PbFetchLogRespForBucket;
import org.apache.fluss.rpc.messages.PbProduceLogRespForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.netty.server.Session;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.security.acl.FlussPrincipal;
import org.apache.fluss.server.coordinator.LakeCatalogDynamicLoader;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.metadata.BucketMetadata;
import org.apache.fluss.server.metadata.SystemTables;
import org.apache.fluss.server.metadata.TableMetadata;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetSchema;
import org.apache.fluss.server.tablet.consumer.group.ConsumerOffsetTableConfig;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.server.zk.data.TableRegistration;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getNotifyLakeTableOffset;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TabletService}. */
class TabletServiceTest extends ReplicaTestBase {

    private static final long OFFSETS_TABLE_ID = 100L;
    private static final String GROUP_ID = "worker-commits";
    private static final TableBucket SOURCE_BUCKET = new TableBucket(1L, 0);
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(10);

    private LakeCatalogDynamicLoader lakeCatalogLoader;
    private MetadataManager metadataManager;
    private final ManuallyTriggeredScheduledExecutorService executor =
            new ManuallyTriggeredScheduledExecutorService();

    @BeforeEach
    void createMetadataManager() {
        lakeCatalogLoader = new LakeCatalogDynamicLoader(conf, null, true);
        metadataManager = new MetadataManager(zkClient, conf, lakeCatalogLoader);
    }

    @AfterEach
    void closeLakeCatalogLoader() throws Exception {
        if (lakeCatalogLoader != null) {
            lakeCatalogLoader.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInvalidGroupIdTakesPrecedence(boolean empty) throws Exception {
        TabletService service = createService();
        CommitConsumerOffsetsRequest request =
                empty
                        ? new CommitConsumerOffsetsRequest().setGroupId("")
                        : newCommitRequest("", 10L);
        if (!empty) {
            request.getTableAt(0).getBucketAt(0).setPartitionId(-1L);
        }
        assertThatThrownBy(() -> service.commitConsumerOffsets(request))
                .isInstanceOf(InvalidConsumerGroupIdException.class);
        assertThat(executor.numQueuedRunnables()).isZero();
    }

    @Test
    void testCommitWhileFindIsInitializing() throws Exception {
        registerOffsetsTable();
        TabletService service = createService();
        CompletableFuture<?> find =
                service.findConsumerGroupOwner(
                        new FindConsumerGroupOwnerRequest().setGroupId(GROUP_ID));
        CommitConsumerOffsetsRequest request = newCommitRequest(GROUP_ID, 10L);
        request.getTableAt(0).getBucketAt(0).setPartitionId(-1L);

        assertThat(find).isNotDone();
        assertThat(executor.numQueuedRunnables()).isOne();
        assertThatThrownBy(() -> service.commitConsumerOffsets(request))
                .isInstanceOf(ConsumerGroupOwnerNotAvailableException.class);
        assertThat(executor.numQueuedRunnables()).isOne();

        executor.triggerAll();
        assertThat(find).isCompleted();
        assertThatThrownBy(() -> service.commitConsumerOffsets(request))
                .isInstanceOf(InvalidPartitionException.class);
        assertCommitResult(
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 10L)), Errors.NONE);
        assertThat(executor.numQueuedRunnables()).isZero();
    }

    @Test
    void testConsumerOffsetAppendsDoNotWaitForReplicationAcknowledgement() throws Exception {
        conf.set(ConfigOptions.OFFSET_COMMIT_TIMEOUT, Duration.ofMinutes(1));
        registerOffsetsTable();
        TabletService service = createInitializedService();
        TableBucket bucket = new TableBucket(OFFSETS_TABLE_ID, 0);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        int leaderEpoch = replica.getLeaderEpoch();
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, TABLET_SERVER_ID + 1);
        makeKvTableAsLeader(
                bucket, SystemTables.CONSUMER_OFFSETS, replicas, replicas, leaderEpoch, false);
        assertThat(replica.getIsr()).containsExactlyElementsOf(replicas);
        long initialLogEnd = replica.getLogTablet().localLogEndOffset();
        // Report the follower as caught up, then withhold fetches to delay acknowledgements.
        // The test clock does not advance, so the follower remains in the ISR.
        FetchParams followerFetch =
                new FetchParamsBuilder(TABLET_SERVER_ID + 1, Integer.MAX_VALUE).build();
        followerFetch.setCurrentFetch(
                OFFSETS_TABLE_ID,
                initialLogEnd,
                Integer.MAX_VALUE,
                null,
                null,
                null,
                null,
                Collections.emptyMap());
        replica.fetchRecords(followerFetch);

        CompletableFuture<CommitConsumerOffsetsResponse> first =
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 20L));
        long firstLogEnd = replica.getLogTablet().localLogEndOffset();
        assertThat(firstLogEnd).isGreaterThan(initialLogEnd);
        assertThat(first).isNotDone();

        CompletableFuture<CommitConsumerOffsetsResponse> second =
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 10L));
        assertThat(executor.numQueuedRunnables()).isZero();
        assertThat(replica.getLogTablet().localLogEndOffset())
                .as("The second commit must append while the first is awaiting replication")
                .isGreaterThan(firstLogEnd);
        assertThat(first).isNotDone();
        assertThat(second).isNotDone();

        followerFetch.setCurrentFetch(
                OFFSETS_TABLE_ID,
                replica.getLogTablet().localLogEndOffset(),
                Integer.MAX_VALUE,
                null,
                null,
                null,
                null,
                Collections.emptyMap());
        replica.fetchRecords(followerFetch);
        assertCommitResult(first, Errors.NONE);
        assertCommitResult(second, Errors.NONE);
        assertStoredOffset(GROUP_ID, 10L);
    }

    @Test
    void testGetConsumerOffsetsAfterFindOwnerUsesInitializedMetadata() throws Exception {
        registerOffsetsTable();
        TabletService service = createService();

        CompletableFuture<?> find =
                service.findConsumerGroupOwner(
                        new FindConsumerGroupOwnerRequest().setGroupId(GROUP_ID));
        assertThat(find).isNotDone();
        executor.triggerAll();
        assertThat(find).isCompleted();

        GetConsumerOffsetsRequest request =
                new GetConsumerOffsetsRequest().setGroupId(GROUP_ID).setAllOffsets(true);
        CompletableFuture<GetConsumerOffsetsResponse> response =
                service.getConsumerOffsets(request);
        executor.triggerAll();

        assertThat(response).isCompleted();
        assertThat(zkClient.tableExist(SystemTables.CONSUMER_OFFSETS)).isTrue();
    }

    @Test
    void testGetConsumerOffsetsRejectsInvalidRequestCombination() throws Exception {
        registerOffsetsTable();
        TabletService service = createService();

        CompletableFuture<?> find =
                service.findConsumerGroupOwner(
                        new FindConsumerGroupOwnerRequest().setGroupId(GROUP_ID));
        assertThat(find).isNotDone();
        executor.triggerAll();
        assertThat(find).isCompleted();

        GetConsumerOffsetsRequest request =
                new GetConsumerOffsetsRequest().setGroupId(GROUP_ID).setAllOffsets(true);
        request.addTable().setTableId(1L).addBucket().setBucketId(0);
        assertThatThrownBy(() -> service.getConsumerOffsets(request))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("all_offsets");
    }

    @Test
    void testGetAndDeleteConsumerOffsetsRejectReservedPartitionIdWithoutDeletingOffset()
            throws Exception {
        registerOffsetsTable();
        TabletService service = createInitializedService();
        assertCommitResult(
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 10L)), Errors.NONE);

        GetConsumerOffsetsRequest getRequest = new GetConsumerOffsetsRequest().setGroupId(GROUP_ID);
        getRequest
                .addTable()
                .setTableId(SOURCE_BUCKET.getTableId())
                .addBucket()
                .setBucketId(SOURCE_BUCKET.getBucket());
        assertThat(service.getConsumerOffsets(getRequest))
                .succeedsWithin(WAIT_TIMEOUT)
                .satisfies(
                        response ->
                                assertThat(response.getTableAt(0).getBucketAt(0).getOffset())
                                        .isEqualTo(10L));

        getRequest.getTableAt(0).getBucketAt(0).setPartitionId(-1L);
        assertThatThrownBy(() -> service.getConsumerOffsets(getRequest))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1");

        DeleteConsumerOffsetsRequest deleteRequest =
                new DeleteConsumerOffsetsRequest().setGroupId(GROUP_ID);
        deleteRequest
                .addTable()
                .setTableId(SOURCE_BUCKET.getTableId())
                .addBucket()
                .setBucketId(SOURCE_BUCKET.getBucket())
                .setPartitionId(-1L);
        assertThatThrownBy(() -> service.deleteConsumerOffsets(deleteRequest))
                .isInstanceOf(InvalidPartitionException.class)
                .hasMessageContaining("partition_id=-1");
        assertStoredOffset(GROUP_ID, 10L);
    }

    @Test
    void testNegativeCommitDoesNotReplaceStoredOffset() throws Exception {
        registerOffsetsTable();
        TabletService service = createInitializedService();
        assertCommitResult(
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 42L)), Errors.NONE);

        assertThatThrownBy(() -> service.commitConsumerOffsets(newCommitRequest(GROUP_ID, -1L)))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("offset");
        assertStoredOffset(GROUP_ID, 42L);

        assertCommitResult(
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 0L)), Errors.NONE);
        assertStoredOffset(GROUP_ID, 0L);
    }

    @Test
    void testCommitBeforeFindDoesNotScheduleInitialization() throws Exception {
        TabletService service = createService();
        assertThatThrownBy(() -> service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 10L)))
                .isInstanceOf(ConsumerGroupOwnerNotAvailableException.class);
        assertThat(executor.numQueuedRunnables()).isZero();
        assertThat(zkClient.tableExist(SystemTables.CONSUMER_OFFSETS)).isFalse();
    }

    @Test
    void testDuplicateBucketValidatesOnlyLastOffset() throws Exception {
        conf.set(ConfigOptions.OFFSET_METADATA_MAX_BYTES, new MemorySize(9));
        registerOffsetsTable();
        TabletService service = createInitializedService();
        CommitConsumerOffsetsRequest request = newCommitRequest(GROUP_ID, 30L);
        request.getTableAt(0).getBucketAt(0).setMetadata("metadata too large");
        request.addTable()
                .setTableId(SOURCE_BUCKET.getTableId())
                .addBucket()
                .setBucketId(SOURCE_BUCKET.getBucket())
                .setOffset(20L)
                .setMetadata("offset-20");

        assertCommitResult(service.commitConsumerOffsets(request), Errors.NONE);
        assertStoredOffset(GROUP_ID, 20L);

        request.getTableAt(0).getBucketAt(0).setMetadata("offset-30");
        request.getTableAt(1).getBucketAt(0).setMetadata("metadata too large");
        assertCommitResult(
                service.commitConsumerOffsets(request), Errors.CONSUMER_OFFSET_METADATA_TOO_LARGE);
        assertStoredOffset(GROUP_ID, 20L);
    }

    @Test
    void testCommitConsumerOffsetsPreservesStorageBackpressure() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        conf.set(ConfigOptions.OFFSET_METADATA_MAX_BYTES, MemorySize.parse("64kb"));
        registerOffsetsTable();
        TabletService service = createInitializedService();

        // Valid offset metadata can still produce a batch exceeding the KV flush budget.
        char[] metadata = new char[64 * 1024];
        Arrays.fill(metadata, 'x');
        CommitConsumerOffsetsRequest request = newCommitRequest(GROUP_ID, 10L);
        request.getTableAt(0).getBucketAt(0).setMetadata(new String(metadata));
        CompletableFuture<CommitConsumerOffsetsResponse> rejected =
                service.commitConsumerOffsets(request);
        assertCommitResult(rejected, Errors.STORAGE_BACKPRESSURE_EXCEPTION);

        CompletableFuture<CommitConsumerOffsetsResponse> next =
                service.commitConsumerOffsets(newCommitRequest(GROUP_ID, 20L));
        assertCommitResult(next, Errors.NONE);
        assertStoredOffset(GROUP_ID, 20L);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testNotifyLakeTableOffsetUpdatesAvailableBucketAndReportsFailures(int livePosition)
            throws Exception {
        TabletService service = createService();
        NotifyLakeTableOffsetRequest request =
                new NotifyLakeTableOffsetRequest().setCoordinatorEpoch(INITIAL_COORDINATOR_EPOCH);
        for (int bucketId = 0; bucketId < 3; bucketId++) {
            request.addNotifyBucketsReq()
                    .setTableId(DATA1_TABLE_ID)
                    .setBucketId(bucketId)
                    .setSnapshotId(2L)
                    .setLogStartOffset(1L)
                    .setLogEndOffset(10L)
                    .setMaxTimestamp(100L);
        }
        // Use the decoded order to put the live replica before every failure or between failures.
        List<TableBucket> missingBuckets =
                new ArrayList<>(getNotifyLakeTableOffset(request).getLakeBucketOffsets().keySet());
        TableBucket liveBucket = missingBuckets.remove(livePosition);
        makeLogTableAsLeader(liveBucket, false);

        CompletableFuture<NotifyLakeTableOffsetResponse> response =
                service.notifyLakeTableOffset(request);
        executor.triggerAll();

        assertThat(response).isCompletedExceptionally();
        assertThatThrownBy(response::join)
                .cause()
                .isInstanceOfSatisfying(
                        UnknownTableOrBucketException.class,
                        error -> {
                            assertThat(error)
                                    .hasMessageContaining(missingBuckets.get(0).toString());
                            assertThat(error.getSuppressed()).hasSize(1);
                            assertThat(error.getSuppressed()[0])
                                    .isInstanceOf(UnknownTableOrBucketException.class)
                                    .hasMessageContaining(missingBuckets.get(1).toString());
                        });

        LogTablet logTablet = replicaManager.getReplicaOrException(liveBucket).getLogTablet();
        assertThat(logTablet.getLakeTableSnapshotId()).isEqualTo(2L);
        assertThat(logTablet.getLakeLogStartOffset()).isEqualTo(1L);
        assertThat(logTablet.getLakeLogEndOffset()).isEqualTo(10L);
        assertThat(logTablet.getLakeMaxTimestamp()).isEqualTo(100L);
    }

    private TabletService createInitializedService() throws Exception {
        TabletService service = createService();
        CompletableFuture<?> find =
                service.findConsumerGroupOwner(
                        new FindConsumerGroupOwnerRequest().setGroupId(GROUP_ID));
        executor.triggerAll();
        assertThat(find).isCompleted();
        return service;
    }

    @Test
    void testDedupLogTableReadVersionGates() throws Exception {
        TablePath path = TablePath.of("test_db", "dedup_read_versions");
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT().copy(false)).build();
        long tableId = 150008L;
        int followerId = TABLET_SERVER_ID + 1;
        makeDedupLeader(path, schema, tableId, Arrays.asList(TABLET_SERVER_ID, followerId));

        TabletService service = createService();
        assertThat(fetchError(service, tableId, -1, (short) 1))
                .isEqualTo(Errors.UNSUPPORTED_VERSION);
        assertThat(fetchError(service, tableId, -1, (short) 2))
                .isEqualTo(Errors.UNSUPPORTED_VERSION);
        assertThat(fetchError(service, tableId, -1, (short) 3)).isEqualTo(Errors.NONE);
        assertThat(fetchError(service, tableId, followerId, (short) 1)).isEqualTo(Errors.NONE);
        assertThatThrownBy(
                        () ->
                                service.limitScan(
                                                new LimitScanRequest()
                                                        .setTableId(tableId)
                                                        .setBucketId(0)
                                                        .setLimit(1))
                                        .get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(InvalidTableException.class)
                .hasRootCauseMessage(
                        "Limit scan is not supported for deduplicating log table " + path + ".");
    }

    private static Errors fetchError(
            TabletService service, long tableId, int follower, short version) throws Exception {
        service.setCurrentSession(
                new Session(
                        version,
                        "CLIENT",
                        false,
                        InetAddress.getLoopbackAddress(),
                        FlussPrincipal.ANONYMOUS));
        FetchLogRequest request =
                new FetchLogRequest()
                        .setFollowerServerId(follower)
                        .setMaxBytes(1024)
                        .setMinBytes(0)
                        .setMaxWaitMs(0);
        request.addTablesReq()
                .setTableId(tableId)
                .setProjectionPushdownEnabled(false)
                .addBucketsReq()
                .setBucketId(0)
                .setFetchOffset(0L)
                .setMaxFetchBytes(1024);
        PbFetchLogRespForBucket bucketResp =
                service.fetchLog(request)
                        .get(10, TimeUnit.SECONDS)
                        .getTablesRespAt(0)
                        .getBucketsRespAt(0);
        return bucketResp.hasErrorCode() ? Errors.forCode(bucketResp.getErrorCode()) : Errors.NONE;
    }

    @Test
    void testProduceLogBackpressureTranslation() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        conf.set(ConfigOptions.KV_MAX_WRITE_BUFFER_NUMBER, 16);
        long tableId = 150009L;
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().copy(false))
                        .column("payload", DataTypes.STRING())
                        .build();
        makeDedupLeader(
                TablePath.of("test_db", "dedup_produce_backpressure"),
                schema,
                tableId,
                Collections.singletonList(TABLET_SERVER_ID));
        TabletService service = createService();
        MemoryLogRecords batch =
                createRecordsWithoutBaseLogOffset(
                        schema.getRowType(),
                        DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        CURRENT_LOG_MAGIC_VALUE,
                        IntStream.range(0, 64 * 1024)
                                .mapToObj(id -> new Object[] {id, ""})
                                .collect(Collectors.toList()),
                        LogFormat.ARROW,
                        true);
        assertThat(batch.sizeInBytes()).isGreaterThan(1024);
        byte[] records = new byte[batch.sizeInBytes()];
        batch.getMemorySegment().get(batch.getPosition(), records);
        for (short version : new short[] {1, 2}) {
            service.setCurrentSession(
                    new Session(
                            version,
                            "CLIENT",
                            false,
                            InetAddress.getLoopbackAddress(),
                            FlussPrincipal.ANONYMOUS));
            ProduceLogRequest request =
                    new ProduceLogRequest().setTableId(tableId).setAcks(1).setTimeoutMs(1000);
            request.addBucketsReq().setBucketId(0).setRecords(records);
            PbProduceLogRespForBucket result =
                    service.produceLog(request).get(10, TimeUnit.SECONDS).getBucketsRespAt(0);
            assertThat(Errors.forCode(result.getErrorCode()))
                    .isEqualTo(
                            version == 1
                                    ? Errors.KV_STORAGE_EXCEPTION
                                    : Errors.STORAGE_BACKPRESSURE_EXCEPTION);
            assertThat(result.getErrorMessage()).contains("Retry after backoff");
        }

        // A rejected batch must not suppress a later write of the same key.
        byte[] payload = new byte[7680];
        new Random(42).nextBytes(payload);
        MemoryLogRecords wideBatch =
                createRecordsWithoutBaseLogOffset(
                        schema.getRowType(),
                        DEFAULT_SCHEMA_ID,
                        0L,
                        0L,
                        CURRENT_LOG_MAGIC_VALUE,
                        Collections.singletonList(
                                new Object[] {0, Base64.getEncoder().encodeToString(payload)}),
                        LogFormat.ARROW,
                        true);
        byte[] wideRecords = new byte[wideBatch.sizeInBytes()];
        assertThat(wideRecords.length).isGreaterThan(4 * 1024);
        wideBatch.getMemorySegment().get(wideBatch.getPosition(), wideRecords);
        ProduceLogRequest wideRequest =
                new ProduceLogRequest().setTableId(tableId).setAcks(1).setTimeoutMs(1000);
        wideRequest.addBucketsReq().setBucketId(0).setRecords(wideRecords);
        PbProduceLogRespForBucket wideResult =
                service.produceLog(wideRequest).get(10, TimeUnit.SECONDS).getBucketsRespAt(0);
        assertThat(
                        wideResult.hasErrorCode()
                                ? Errors.forCode(wideResult.getErrorCode())
                                : Errors.NONE)
                .isEqualTo(Errors.NONE);
        LogTablet log =
                replicaManager.getReplicaOrException(new TableBucket(tableId, 0)).getLogTablet();
        assertThat(
                        log.read(0L, wideRecords.length, FetchIsolation.LOG_END, true)
                                .getRecords()
                                .batches())
                .singleElement()
                .satisfies(batchOnDisk -> assertThat(batchOnDisk.getRecordCount()).isOne());
    }

    private void makeDedupLeader(
            TablePath path, Schema schema, long tableId, List<Integer> replicas) throws Exception {
        registerTableInZkClient(
                path,
                schema,
                tableId,
                Collections.emptyList(),
                Collections.singletonMap(ConfigOptions.TABLE_DEDUP_KEYS.key(), "id"));
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(path),
                                new TableBucket(tableId, 0),
                                replicas,
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        replicas,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH),
                                1,
                                0L)));
    }

    private TabletService createService() throws Exception {
        TabletService service =
                new TabletService(
                        TABLET_SERVER_ID,
                        new FsPath(conf.get(ConfigOptions.REMOTE_DATA_DIR)).getFileSystem(),
                        zkClient,
                        replicaManager,
                        serverMetadataCache,
                        metadataManager,
                        null,
                        null,
                        executor,
                        executor,
                        scannerManager,
                        testCoordinatorGateway,
                        "CLIENT",
                        ConsumerOffsetTableConfig.from(conf));
        service.setCurrentSession(
                new Session(
                        (short) 0,
                        "CLIENT",
                        false,
                        InetAddress.getLoopbackAddress(),
                        FlussPrincipal.ANONYMOUS));
        return service;
    }

    private void registerOffsetsTable() throws Exception {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(ConsumerOffsetSchema.getTableSchema())
                        .logFormat(LogFormat.COMPACTED)
                        .distributedBy(1, ConsumerOffsetSchema.getBucketKeyColumn())
                        .build();
        zkClient.registerTable(
                SystemTables.CONSUMER_OFFSETS,
                TableRegistration.newTable(
                        OFFSETS_TABLE_ID, conf.get(ConfigOptions.REMOTE_DATA_DIR), descriptor));
        zkClient.registerFirstSchema(
                SystemTables.CONSUMER_OFFSETS, ConsumerOffsetSchema.getTableSchema());
        makeKvTableAsLeader(OFFSETS_TABLE_ID, SystemTables.CONSUMER_OFFSETS, 0);
        serverMetadataCache.updateTableMetadata(
                new TableMetadata(
                        metadataManager.getTable(SystemTables.CONSUMER_OFFSETS),
                        Collections.singletonList(
                                new BucketMetadata(
                                        0,
                                        TABLET_SERVER_ID,
                                        0,
                                        Collections.singletonList(TABLET_SERVER_ID)))));
    }

    private static CommitConsumerOffsetsRequest newCommitRequest(String groupId, long offset) {
        CommitConsumerOffsetsRequest request =
                new CommitConsumerOffsetsRequest().setGroupId(groupId);
        request.addTable()
                .setTableId(SOURCE_BUCKET.getTableId())
                .addBucket()
                .setBucketId(SOURCE_BUCKET.getBucket())
                .setOffset(offset)
                .setMetadata("offset-" + offset);
        return request;
    }

    private static void assertCommitResult(
            CompletableFuture<CommitConsumerOffsetsResponse> response, Errors expectedError) {
        assertThat(response)
                .succeedsWithin(WAIT_TIMEOUT)
                .satisfies(
                        value -> {
                            assertThat(value.getTablesList()).hasSize(1);
                            assertThat(value.getTableAt(0).getBucketsList()).hasSize(1);
                            PbCommitConsumerOffsetsResponseBucket bucket =
                                    value.getTableAt(0).getBucketAt(0);
                            assertThat(
                                            bucket.hasErrorCode()
                                                    ? Errors.forCode(bucket.getErrorCode())
                                                    : Errors.NONE)
                                    .isEqualTo(expectedError);
                        });
    }

    private void assertStoredOffset(String groupId, long expectedOffset) throws Exception {
        TableBucket offsetsBucket = new TableBucket(OFFSETS_TABLE_ID, 0);
        byte[] key =
                new ConsumerOffsetSchema()
                        .encodeOffsetKey(
                                GroupId.of(groupId),
                                SOURCE_BUCKET.getTableId(),
                                SOURCE_BUCKET.getPartitionId(),
                                SOURCE_BUCKET.getBucket());
        ValueDecoder decoder =
                new ValueDecoder(
                        new TestingSchemaGetter(
                                zkClient.getCurrentSchemaId(SystemTables.CONSUMER_OFFSETS),
                                ConsumerOffsetSchema.getTableSchema()),
                        KvFormat.COMPACTED);
        retry(
                WAIT_TIMEOUT,
                () -> {
                    CompletableFuture<Map<TableBucket, LookupResultForBucket>> lookup =
                            new CompletableFuture<>();
                    replicaManager.lookups(
                            Collections.singletonMap(offsetsBucket, Collections.singletonList(key)),
                            ApiKeys.LOOKUP.highestSupportedVersion,
                            lookup::complete);
                    LookupResultForBucket result =
                            lookup.get(WAIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                                    .get(offsetsBucket);
                    assertThat(result.failed()).isFalse();
                    assertThat(result.lookupValues()).hasSize(1);
                    assertThat(result.lookupValues().get(0)).isNotNull();
                    InternalRow row =
                            decoder.decodeValue(result.lookupValues().get(0).toByteArray()).row;
                    assertThat(row.getLong(5)).isEqualTo(expectedOffset);
                    assertThat(row.getString(6).toString()).isEqualTo("offset-" + expectedOffset);
                });
    }
}
