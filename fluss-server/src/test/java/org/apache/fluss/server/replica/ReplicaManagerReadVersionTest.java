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
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.LimitScanResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.log.FetchParamsBuilder;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.server.coordinator.CoordinatorContext.INITIAL_COORDINATOR_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_BUCKET_EPOCH;
import static org.apache.fluss.server.zk.data.LeaderAndIsr.INITIAL_LEADER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests read version gates through {@link ReplicaManager}. */
class ReplicaManagerReadVersionTest extends ReplicaTestBase {

    @Test
    void testDeduplicatingLogTableReadVersionGates() throws Exception {
        TablePath path = TablePath.of("test_db", "dedup_read_versions");
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        long tableId =
                registerTableInZkClient(
                        path,
                        schema,
                        150008L,
                        Collections.emptyList(),
                        Collections.singletonMap(ConfigOptions.TABLE_DEDUP_KEYS.key(), "id"));
        TableBucket bucket = new TableBucket(tableId, 0);
        int followerId = TABLET_SERVER_ID + 1;
        List<Integer> replicas = Arrays.asList(TABLET_SERVER_ID, followerId);
        makeLeaderAndFollower(
                Collections.singletonList(
                        new NotifyLeaderAndIsrData(
                                PhysicalTablePath.of(path),
                                bucket,
                                replicas,
                                new LeaderAndIsr(
                                        TABLET_SERVER_ID,
                                        INITIAL_LEADER_EPOCH,
                                        replicas,
                                        Collections.emptyList(),
                                        INITIAL_COORDINATOR_EPOCH,
                                        INITIAL_BUCKET_EPOCH),
                                TEST_ROUTING_BUCKET_COUNT,
                                0L)));

        assertThat(fetchError(bucket, -1, (short) 1)).isEqualTo(Errors.UNSUPPORTED_VERSION);
        assertThat(fetchError(bucket, -1, (short) 2)).isEqualTo(Errors.NONE);
        assertThat(fetchError(bucket, followerId, (short) 1)).isEqualTo(Errors.NONE);

        CompletableFuture<LimitScanResultForBucket> result = new CompletableFuture<>();
        replicaManager.limitScan(bucket, 1, result::complete);
        assertThat(result.get(10, TimeUnit.SECONDS).getError().exception())
                .isInstanceOf(InvalidTableException.class)
                .hasMessageContaining("Limit scan is not supported for deduplicating log table");
    }

    private Errors fetchError(TableBucket bucket, int replicaId, short version) throws Exception {
        int maxBytes = 1024 * 1024;
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> result =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                new FetchParamsBuilder(replicaId, maxBytes).withApiVersion(version).build(),
                Collections.singletonMap(
                        bucket, new FetchReqInfo(bucket.getTableId(), 0L, maxBytes)),
                null,
                result::complete);
        return result.get(10, TimeUnit.SECONDS).get(bucket).getError().error();
    }
}
