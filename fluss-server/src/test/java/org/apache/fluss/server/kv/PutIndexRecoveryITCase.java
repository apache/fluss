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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.rpc.messages.PutIndexResponse;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.testutils.TestTableNames;

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexBatch;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.indexKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.progressKey;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.putIndexRequest;
import static org.apache.fluss.server.kv.SecondaryIndexTestUtils.registerIndex;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies PutIndex durability and deduplication across RF=3 WAL and snapshot promotion. */
public class PutIndexRecoveryITCase {
    @RegisterExtension
    static final FlussClusterExtension FLUSS_CLUSTER_EXTENSION =
            FlussClusterExtension.builder()
                    .setNumOfTabletServers(3)
                    .setClusterConf(
                            new Configuration()
                                    .set(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 3)
                                    .set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1)))
                    .build();

    private final TablePath tablePath = new TestTableNames().tablePath("test_db", "index_recovery");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPromotionPreservesDeleteAndProgress(boolean snapshot) throws Exception {
        TableAssignment buckets =
                TableAssignment.builder().add(0, BucketAssignment.of(0, 1, 2)).build();
        IndexTableInfo indexTable =
                registerIndex(
                        FLUSS_CLUSTER_EXTENSION.getMetadataManager(),
                        FLUSS_CLUSTER_EXTENSION.getZooKeeperClient(),
                        tablePath,
                        FLUSS_CLUSTER_EXTENSION.getRemoteDataDir(),
                        buckets,
                        false);
        TableBucket targetBucket = new TableBucket(indexTable.getTableId(), 0);
        FLUSS_CLUSTER_EXTENSION.waitUntilAllReplicaReady(targetBucket);
        assertThat(FLUSS_CLUSTER_EXTENSION.waitLeaderAndIsrReady(targetBucket).isr()).hasSize(3);
        Replica leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(targetBucket);
        BinaryRow row = compactedRow(indexTable.getRowType(), new Object[] {7, 1});
        byte[] key = indexKey(indexTable, row);
        byte[] insert = indexBatch(key, row);
        put(indexTable, targetBucket, 5, insert);
        long firstEnd = leader.getLocalLogEndOffset();
        assertThat(leader.getLogHighWatermark()).isEqualTo(firstEnd);
        if (snapshot) {
            assertThat(FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(targetBucket).getLogOffset())
                    .isEqualTo(firstEnd);
        }
        byte[] delete = indexBatch(key, null);
        put(indexTable, targetBucket, 6, delete);
        put(indexTable, targetBucket, 7, delete);
        long logEndOffset = leader.getLocalLogEndOffset();
        assertThat(leader.getLogHighWatermark()).isEqualTo(logEndOffset);
        if (!snapshot) {
            assertThat(
                            FLUSS_CLUSTER_EXTENSION
                                    .getZooKeeperClient()
                                    .getTableBucketLatestSnapshot(targetBucket))
                    .isEmpty();
        }
        int stoppedServer = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket);
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(stoppedServer);
        try {
            waitUntil(
                    () -> FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket) != stoppedServer,
                    Duration.ofMinutes(1),
                    "index leader promotion");
            Replica promoted = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(targetBucket);
            KvTablet kvTablet = promoted.getKvTablet();
            SystemKvCodec codec = new SystemKvCodec(KvValueLayout.PLAIN);
            byte[] progressKey = progressKey(codec, SystemKvCodec.NO_PARTITION_ID);
            byte[] progress = kvTablet.getRocksDBKv().get(progressKey);
            byte[] physicalKey = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key);
            assertThat(
                            codec.decodeValue(KvNamespace.INDEX_PROGRESS, progressKey, progress)
                                    .getLong(SystemKvCodec.INDEX_PROGRESS_OFFSET_FIELD_INDEX))
                    .isEqualTo(7L);
            assertThat(kvTablet.getRocksDBKv().get(physicalKey)).isNull();
            put(indexTable, targetBucket, 5, insert);
            assertThat(promoted.getLocalLogEndOffset()).isEqualTo(logEndOffset);
            assertThat(kvTablet.lookupPhysicalKey(physicalKey).isPresent()).isFalse();
        } finally {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(stoppedServer);
            FLUSS_CLUSTER_EXTENSION.waitUntilReplicaExpandToIsr(targetBucket, stoppedServer);
        }
    }

    private static void put(
            IndexTableInfo indexTable, TableBucket targetBucket, long offset, byte[] payload)
            throws Exception {
        PutIndexRequest request =
                putIndexRequest(
                        indexTable.getMainTableId(), indexTable.getTableId(), offset, payload);
        PutIndexResponse response =
                FLUSS_CLUSTER_EXTENSION
                        .newTabletServerClientForNode(
                                FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(targetBucket))
                        .putIndex(request)
                        .get();
        assertThat(response.getBucketsRespsCount()).isOne();
        assertThat(response.getBucketsRespAt(0).hasErrorCode()).as(response.toString()).isFalse();
    }
}
