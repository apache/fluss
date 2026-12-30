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

package org.apache.fluss.server.replica.delay;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.entity.PutKvResultForBucket;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.MergeMode;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.LogAppendInfo;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.replica.delay.DelayedWrite.DelayedBucketStatus;
import org.apache.fluss.server.replica.delay.DelayedWrite.DelayedWriteMetadata;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.utils.types.Tuple2;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA_1_WITH_KEY_AND_VALUE;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link DelayedWrite}. */
final class DelayedWriteTest extends ReplicaTestBase {

    @ParameterizedTest
    @CsvSource({"SYNC,1,false", "SYNC,0,true", "ASYNC,-1,false"})
    void testIndexAcknowledgement(IndexVisibility visibility, int acks, boolean demote)
            throws Exception {
        registerIndexedTable(visibility);
        makeKvTableAsLeader(INDEXED_ID, INDEXED_PATH, 0);
        TableBucket bucket = new TableBucket(INDEXED_ID, 0);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        CompletableFuture<List<PutKvResultForBucket>> result = new CompletableFuture<>();
        replicaManager.putRecordsToKv(
                10000,
                acks,
                Collections.singletonMap(bucket, genKvRecordBatch(DATA_1_WITH_KEY_AND_VALUE)),
                null,
                MergeMode.DEFAULT,
                ApiKeys.PUT_KV,
                (short) 1,
                result::complete);
        waitUntil(
                () -> replica.getLogHighWatermark() > 0,
                Duration.ofSeconds(10),
                "leader HW advances after KV flush");
        if (visibility == IndexVisibility.SYNC) {
            assertThat(result).isNotDone();
            if (demote) {
                List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, 2);
                makeLeaderAndFollower(
                        Collections.singletonList(
                                new NotifyLeaderAndIsrData(
                                        replica.getPhysicalTablePath(),
                                        bucket,
                                        replicas,
                                        new LeaderAndIsr(
                                                2, 1, replicas, Collections.emptyList(), 1, 1),
                                        3,
                                        0L)));
            } else {
                replica.updateAllIndexAckedOffset(replica.getLogHighWatermark());
            }
        }
        assertThat(result.get(5, TimeUnit.SECONDS).get(0).getErrorCode())
                .isEqualTo((demote ? Errors.NOT_LEADER_OR_FOLLOWER : Errors.NONE).code());
    }

    @Test
    void testDeletionVectorsAcknowledgement() throws Exception {
        TablePath path = TablePath.of("test_db", "deletion_vectors_acks");
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true");
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.TAGGED.version()));
        long tableId = 160_000L;
        registerTableInZkClient(
                path, DATA1_SCHEMA_PK, tableId, Collections.singletonList("a"), properties);
        makeKvTableAsLeader(tableId, path, 0);
        TableBucket bucket = new TableBucket(tableId, 0);
        Replica replica = replicaManager.getReplicaOrException(bucket);
        CompletableFuture<List<PutKvResultForBucket>> result = new CompletableFuture<>();
        // the lock holds back the task that applies the pending deletes
        synchronized (replica.getKvTablet().getDeletionVectorManager()) {
            replicaManager.putRecordsToKv(
                    10000,
                    -1,
                    Collections.singletonMap(bucket, genKvRecordBatch(DATA_1_WITH_KEY_AND_VALUE)),
                    null,
                    MergeMode.DEFAULT,
                    ApiKeys.PUT_KV,
                    (short) 1,
                    result::complete);
            waitUntil(
                    () -> replica.getLogHighWatermark() == replica.getLocalLogEndOffset(),
                    Duration.ofSeconds(10),
                    "leader HW advances after KV flush");
            replicaManager
                    .getDelayedWriteManager()
                    .checkAndComplete(new DelayedTableBucketKey(bucket));
            assertThat(result).isNotDone();
        }
        assertThat(result.get(5, TimeUnit.SECONDS).get(0).getErrorCode())
                .isEqualTo(Errors.NONE.code());

        long logEndOffset = replica.getLocalLogEndOffset();
        // everything is committed already, so a retry of the write only waits for the new leader
        makeKvTableAsLeader(bucket, path, INITIAL_LEADER_EPOCH + 1, false);
        waitUntil(
                () -> replica.checkWriteAcknowledged(logEndOffset, -1).f0,
                Duration.ofSeconds(10),
                "new leader acknowledges a retried write");

        // drops the KV, but the replica still counts as the leader
        replica.delete();
        assertThat(replica.isLeader()).isTrue();
        assertThat(replica.checkWriteAcknowledged(logEndOffset, -1))
                .isEqualTo(Tuple2.of(false, Errors.NOT_LEADER_OR_FOLLOWER));
    }

    @Test
    void testCompleteDelayWrite() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());
        Replica replica = replicaManager.getReplicaOrException(tb);

        // try to append records directly into logTablet instead of replica.appendRecordsToLeader
        // because we want to increase the highWatermark by ourselves.
        DelayedWrite<?> delayedWrite =
                createDelayedWrite(
                        replica,
                        tb,
                        10000,
                        resultList -> {
                            assertThat(resultList.size()).isEqualTo(1);
                            assertThat(resultList.get(0).getWriteLogEndOffset()).isEqualTo(10);
                        });

        DelayedOperationManager<DelayedWrite<?>> delayedWriteManager =
                replicaManager.getDelayedWriteManager();
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tb);
        boolean completed =
                delayedWriteManager.tryCompleteElseWatch(
                        delayedWrite, Collections.singletonList(delayedTableBucketKey));
        assertThat(completed).isFalse();
        assertThat(delayedWriteManager.numDelayed()).isEqualTo(1);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        int numComplete = delayedWriteManager.checkAndComplete(delayedTableBucketKey);
        assertThat(numComplete).isEqualTo(0);
        assertThat(delayedWriteManager.numDelayed()).isEqualTo(1);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        // update highWatermark to log end offset.
        replica.getLogTablet().updateHighWatermark(10L);
        numComplete = delayedWriteManager.checkAndComplete(delayedTableBucketKey);
        assertThat(numComplete).isEqualTo(1);
        assertThat(delayedWriteManager.numDelayed()).isEqualTo(0);
        assertThat(delayedWriteManager.watched()).isEqualTo(0);
    }

    @Test
    void testDelayedWriteKey() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());
        Replica replica = replicaManager.getReplicaOrException(tb);

        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tb);
        assertThat(delayedTableBucketKey.getTableBucket()).isEqualTo(tb);
        DelayedOperationManager<DelayedWrite<?>> delayedWriteManager =
                replicaManager.getDelayedWriteManager();

        DelayedWrite<?> delayedWrite =
                createDelayedWrite(
                        replica,
                        tb,
                        10000,
                        resultList -> {
                            assertThat(resultList.size()).isEqualTo(1);
                            assertThat(resultList.get(0).getWriteLogEndOffset()).isEqualTo(10);
                        });
        // Directly watch for the delayedWrite.
        delayedWriteManager.watchForOperation(delayedTableBucketKey, delayedWrite);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        // new a delayedWriteKey point to the same tableBucket. It's import to new a delayedWriteKey
        // because when we want to check and complete the operation in ReplicaManager/Replica,
        // we will always make a new delayedWriteKey.
        DelayedTableBucketKey newDelayedTableBucketKey = new DelayedTableBucketKey(tb);
        int numComplete = delayedWriteManager.checkAndComplete(newDelayedTableBucketKey);
        assertThat(numComplete).isEqualTo(0);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        // update highWatermark to log end offset.
        replica.getLogTablet().updateHighWatermark(10L);
        numComplete = delayedWriteManager.checkAndComplete(newDelayedTableBucketKey);
        assertThat(numComplete).isEqualTo(1);
        assertThat(delayedWriteManager.watched()).isEqualTo(0);
    }

    @Test
    void testDelayWriteTimeOut() throws Exception {
        int delayMs = 3000;
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());
        Replica replica = replicaManager.getReplicaOrException(tb);

        DelayedWrite<?> delayedWrite =
                createDelayedWrite(
                        replica,
                        tb,
                        delayMs,
                        resultList -> {
                            assertThat(resultList.size()).isEqualTo(1);
                            assertThat(resultList.get(0).getErrorCode())
                                    .isEqualTo(Errors.REQUEST_TIME_OUT.code());
                        });

        DelayedOperationManager<DelayedWrite<?>> delayedWriteManager =
                replicaManager.getDelayedWriteManager();
        DelayedTableBucketKey delayedTableBucketKey = new DelayedTableBucketKey(tb);
        boolean completed =
                delayedWriteManager.tryCompleteElseWatch(
                        delayedWrite, Collections.singletonList(delayedTableBucketKey));
        assertThat(completed).isFalse();
        assertThat(delayedWriteManager.numDelayed()).isEqualTo(1);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        int numComplete = delayedWriteManager.checkAndComplete(delayedTableBucketKey);
        assertThat(numComplete).isEqualTo(0);
        assertThat(delayedWriteManager.numDelayed()).isEqualTo(1);
        assertThat(delayedWriteManager.watched()).isEqualTo(1);

        // make sure the delayedWrite timeout.
        retry(
                Duration.ofMillis(delayMs + 3000),
                () -> assertThat(delayedWriteManager.numDelayed()).isEqualTo(0));

        assertThat(delayedWriteManager.watched()).isEqualTo(1);
    }

    private DelayedWrite<ProduceLogResultForBucket> createDelayedWrite(
            Replica replica,
            TableBucket tb,
            int delayMs,
            Consumer<List<ProduceLogResultForBucket>> callback)
            throws Exception {
        LogAppendInfo appendInfo =
                replica.getLogTablet().appendAsLeader(genMemoryLogRecordsByObject(DATA1));
        ProduceLogResultForBucket appendResult =
                new ProduceLogResultForBucket(
                        tb, appendInfo.firstOffset(), appendInfo.lastOffset() + 1);
        Map<TableBucket, DelayedBucketStatus<ProduceLogResultForBucket>> bucketStatusMap =
                Collections.singletonMap(tb, new DelayedBucketStatus<>(10, appendResult));

        return new DelayedWrite<>(
                delayMs,
                new DelayedWriteMetadata<>(-1, bucketStatusMap),
                replicaManager,
                callback,
                TestingMetricGroups.TABLET_SERVER_METRICS);
    }
}
