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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.server.zk.data.ZkData.RebalanceZNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.fluss.utils.json.JsonSerdeTestBase;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RebalanceTaskZNodeJsonSerde}. */
class RebalanceTaskZNodeJsonSerdeTest extends JsonSerdeTestBase<RebalanceTaskZNodeData> {

    private static final String REMOTE_JSON =
            "{\"version\":4,\"rebalance_id\":\"rebalance-1\","
                    + "\"rebalance_task_path\":\"oss://test/rebalance/rebalance-1-id.task\","
                    + "\"rebalance_status\":1,\"cancel_requested\":true,\"started_at_ms\":1000,"
                    + "\"completed_at_ms\":-1,\"canceled_bucket_bitmap\":\"AQ==\"}";

    RebalanceTaskZNodeJsonSerdeTest() {
        super(RebalanceTaskZNodeJsonSerde.INSTANCE);
    }

    @Override
    protected RebalanceTaskZNodeData[] createObjects() {
        return new RebalanceTaskZNodeData[] {
            RebalanceTaskZNodeData.inline(
                    new RebalanceTask(
                            "inline-task", RebalanceStatus.NOT_STARTED, Collections.emptyMap())),
            RebalanceTaskZNodeData.remote(
                    new RebalanceTaskHandle(
                            "rebalance-1",
                            new FsPath("oss://test/rebalance/rebalance-1-id.task"),
                            RebalanceStatus.REBALANCING,
                            true,
                            "AQ==",
                            1_000L,
                            -1L))
        };
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":3,\"rebalance_id\":\"inline-task\",\"rebalance_status\":0,"
                    + "\"cancel_requested\":false,\"started_at_ms\":-1,\"completed_at_ms\":-1,"
                    + "\"rebalance_plan\":[]}",
            REMOTE_JSON
        };
    }

    @Test
    void testInlineDecoderRejectsRemoteHandle() {
        assertThatThrownBy(
                        () -> RebalanceZNode.decode(REMOTE_JSON.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stored remotely");
    }

    @Test
    void testInlineTaskHasNoRemoteHandle() {
        RebalanceTaskZNodeData data =
                RebalanceTaskZNodeData.inline(
                        new RebalanceTask(
                                "rebalance-1",
                                RebalanceStatus.NOT_STARTED,
                                Collections.emptyMap()));

        assertThatThrownBy(data::getRemoteTaskHandle)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stored inline");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void testDecodesSupportedInlineVersions(int version) {
        ObjectNode node =
                JsonNodeFactory.instance
                        .objectNode()
                        .put("version", version)
                        .put("rebalance_id", "inline-task")
                        .put("rebalance_status", RebalanceStatus.NOT_STARTED.getCode());
        node.putArray("rebalance_plan");

        RebalanceTaskZNodeData decoded = RebalanceTaskZNodeJsonSerde.INSTANCE.deserialize(node);
        assertThat(decoded.isInline()).isTrue();
        RebalanceTaskZNodeData expected =
                RebalanceTaskZNodeData.inline(
                        new RebalanceTask(
                                "inline-task",
                                RebalanceStatus.NOT_STARTED,
                                Collections.emptyMap()));
        assertThat(decoded).isEqualTo(expected).hasSameHashCodeAs(expected);
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            nullValues = "missing",
            value = {
                "version | missing",
                "version | \"4\"",
                "version | 4294967300",
                "version | 5",
                "rebalance_id | null",
                "rebalance_status | 99"
            })
    void testRejectsInvalidRequiredField(String field, String invalidValue) {
        ObjectNode node =
                JsonSerdeUtils.readValue(
                        REMOTE_JSON.getBytes(StandardCharsets.UTF_8), value -> (ObjectNode) value);
        if (invalidValue == null) {
            node.remove(field);
        } else {
            node.set(
                    field,
                    JsonSerdeUtils.readValue(
                            invalidValue.getBytes(StandardCharsets.UTF_8), value -> value));
        }

        assertThatThrownBy(() -> RebalanceTaskZNodeJsonSerde.INSTANCE.deserialize(node))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(field);
    }
}
