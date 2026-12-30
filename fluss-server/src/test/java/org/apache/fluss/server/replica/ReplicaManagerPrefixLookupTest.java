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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.PrefixLookupResultForBucket;
import org.apache.fluss.rpc.messages.PbPrefixLookupKey;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.metrics.group.TableMetricGroup;
import org.apache.fluss.shaded.guava32.com.google.common.collect.ImmutableMap;
import org.apache.fluss.utils.ByteArraySlice;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecordBatch;
import static org.apache.fluss.testutils.DataTestUtils.genKvRecords;
import static org.apache.fluss.testutils.DataTestUtils.getKeyValuePairs;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests bounded prefix lookups through {@link ReplicaManager}. */
class ReplicaManagerPrefixLookupTest extends ReplicaTestBase {

    @Test
    void testBoundedPrefixLookupIsolatesBucketOverflowAndCountsRequests() throws Exception {
        TableBucket overflowing = new TableBucket(DATA1_TABLE_ID_PK, 0);
        TableBucket healthy = new TableBucket(DATA1_TABLE_ID_PK, 1);
        Object[] healthyRow = {3, "healthy"};
        write(overflowing, new Object[] {1, "first"}, new Object[] {2, "second"});
        write(healthy, healthyRow);
        List<PbPrefixLookupKey> allKeys =
                Collections.singletonList(new PbPrefixLookupKey().setPrefixKey(new byte[0]));
        Map<TableBucket, List<PbPrefixLookupKey>> request =
                ImmutableMap.of(overflowing, allKeys, healthy, allKeys);
        Map<TableBucket, PrefixLookupResultForBucket> results = new HashMap<>();
        replicaManager.prefixLookups(request, 1, (short) 2, results::putAll);

        assertThat(results).containsOnlyKeys(overflowing, healthy);
        assertThat(results.get(overflowing).getError().error())
                .isEqualTo(Errors.LOOKUP_LIMIT_EXCEEDED);
        PrefixLookupResultForBucket healthyResult = results.get(healthy);
        assertThat(healthyResult.failed()).isFalse();
        assertThat(healthyResult.prefixLookupValues()).hasSize(1);
        byte[] expected = getKeyValuePairs(genKvRecords(healthyRow)).get(0).f1;
        assertThat(healthyResult.prefixLookupValues().get(0))
                .extracting(ByteArraySlice::toByteArray)
                .containsExactly(expected);
        TableMetricGroup metrics = replicaManager.getReplicaOrException(overflowing).tableMetrics();
        assertThat(metrics.totalPrefixLookupRequests().getCount()).isEqualTo(2);
        assertThat(metrics.failedPrefixLookupRequests().getCount()).isZero();
    }

    private void write(TableBucket bucket, Object[]... rows) throws Exception {
        makeKvTableAsLeader(DATA1_TABLE_ID_PK, DATA1_TABLE_PATH_PK, bucket.getBucket());
        KvTablet tablet = replicaManager.getReplicaOrException(bucket).getKvTablet();
        tablet.putAsLeader(genKvRecordBatch(rows), null);
        flushAndWait(tablet, Long.MAX_VALUE);
    }
}
