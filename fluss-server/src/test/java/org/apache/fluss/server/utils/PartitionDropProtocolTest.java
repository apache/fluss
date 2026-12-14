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

package org.apache.fluss.server.utils;

import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrResponse;
import org.apache.fluss.rpc.messages.PbNotifyLeaderAndIsrReqForBucket;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrResultForBucket;
import org.apache.fluss.server.zk.data.LeaderAndIsr;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getNotifyLeaderAndIsrRequestData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.getNotifyLeaderAndIsrResponseData;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyBucketLeaderAndIsr;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyLeaderAndIsrRequest;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeNotifyLeaderAndIsrResponse;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests optional freeze fields across RPC encoding and decoding. */
class PartitionDropProtocolTest {
    private final TableBucket bucket = new TableBucket(1, 2L, 0);

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFreezeFlagRoundTrip(boolean frozen) {
        NotifyLeaderAndIsrData data =
                new NotifyLeaderAndIsrData(
                        PhysicalTablePath.of(TablePath.of("db", "table"), "p"),
                        bucket,
                        Collections.singletonList(0),
                        new LeaderAndIsr(0, 1),
                        1,
                        0L,
                        frozen);
        PbNotifyLeaderAndIsrReqForBucket request = makeNotifyBucketLeaderAndIsr(data);
        assertThat(request.hasFrozen()).isEqualTo(frozen);

        NotifyLeaderAndIsrData decoded =
                getNotifyLeaderAndIsrRequestData(
                                makeNotifyLeaderAndIsrRequest(
                                        3, Collections.singletonList(request)))
                        .get(0);
        assertThat(decoded.isFrozen()).isEqualTo(frozen);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = 0L)
    void testFreezeResponseRoundTrip(Long offset) {
        NotifyLeaderAndIsrResponse response =
                makeNotifyLeaderAndIsrResponse(
                        Collections.singletonList(
                                new NotifyLeaderAndIsrResultForBucket(bucket, offset)));
        assertThat(getNotifyLeaderAndIsrResponseData(response).get(0).getFrozenLogEndOffset())
                .isEqualTo(offset);
    }
}
