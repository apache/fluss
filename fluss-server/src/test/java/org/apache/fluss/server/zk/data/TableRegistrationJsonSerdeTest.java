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

import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableDescriptor.TableDistribution;
import org.apache.fluss.record.TestData;
import org.apache.fluss.shaded.guava32.com.google.common.collect.Maps;
import org.apache.fluss.utils.json.JsonSerdeTestBase;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.fluss.server.zk.data.TableRegistrationJsonSerde}. */
class TableRegistrationJsonSerdeTest extends JsonSerdeTestBase<TableRegistration> {
    TableRegistrationJsonSerdeTest() {
        super(TableRegistrationJsonSerde.INSTANCE);
    }

    @Test
    void testInvalidTableRegistration() {
        // null bucket count
        assertThatThrownBy(
                        () ->
                                new TableRegistration(
                                        1234L,
                                        "first-table",
                                        Arrays.asList("a", "b"),
                                        new TableDistribution(null, Arrays.asList("b", "c")),
                                        Maps.newHashMap(),
                                        Collections.singletonMap("custom-3", "\"300\""),
                                        "file://local/remote",
                                        1735538268L,
                                        1735538270L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Bucket count is required for table registration.");

        // null distribution
        assertThatThrownBy(
                        () ->
                                TableRegistration.newTable(
                                        11,
                                        "file://local/remote",
                                        TableDescriptor.builder()
                                                .schema(TestData.DATA1_SCHEMA)
                                                .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Table distribution is required for table registration.");
    }

    @Test
    void testKafkaRoutingRemainsInitializedAfterDisableAndRoundtrip() throws Exception {
        TableRegistration registration = createObjects()[0];
        assertThat(registration.kafkaRoutingInitialized).isFalse();
        registration =
                registration.newProperties(
                        Collections.singletonMap("table.kafka.enabled", "true"),
                        Collections.emptyMap());
        assertThat(registration.kafkaRoutingInitialized).isTrue();
        registration = registration.newProperties(Collections.emptyMap(), Collections.emptyMap());
        TableRegistration restored =
                JsonSerdeUtils.readValue(
                        JsonSerdeUtils.writeValueAsBytes(
                                registration, TableRegistrationJsonSerde.INSTANCE),
                        TableRegistrationJsonSerde.INSTANCE);
        assertThat(restored).isEqualTo(registration);
        assertThat(restored.kafkaRoutingInitialized).isTrue();
        TableRegistration rescaled = restored.newBucketCount(32);
        assertThat(rescaled.kafkaRoutingInitialized).isTrue();
        assertThat(rescaled.properties).containsEntry("table.kafka.ingress.partitions", "16");
        assertThat(restored.properties).doesNotContainKey("table.kafka.ingress.partitions");
        assertThat(rescaled.newBucketCount(64).properties).isEqualTo(rescaled.properties);
        assertThat(
                        JsonSerdeUtils.readValue(
                                JsonSerdeUtils.writeValueAsBytes(
                                        rescaled, TableRegistrationJsonSerde.INSTANCE),
                                TableRegistrationJsonSerde.INSTANCE))
                .isEqualTo(rescaled);
        assertThat(restored.newRemoteDataDir("file://another").kafkaRoutingInitialized).isTrue();
    }

    @Test
    void testLegacyEnabledTableInitializesKafkaRouting() throws Exception {
        String legacy =
                expectedJsons()[0].replace(
                        "\"properties\":{}",
                        "\"properties\":{\"table.kafka.enabled\":\"true\",\"table.kafka.write.mode\":\"partitioned-ingest\",\"table.kafka.ingress.partitions\":\"5\"}");
        TableRegistration restored =
                JsonSerdeUtils.readValue(
                        legacy.getBytes(StandardCharsets.UTF_8),
                        TableRegistrationJsonSerde.INSTANCE);
        assertThat(restored.kafkaRoutingInitialized).isTrue();
        assertThat(restored.isPartitioned()).isTrue();
        assertThat(restored.properties)
                .hasSize(2)
                .containsEntry("table.kafka.enabled", "true")
                .containsEntry("table.kafka.ingress.partitions", "5");
    }

    @Override
    protected TableRegistration[] createObjects() {
        TableRegistration[] tableRegistrations = new TableRegistration[2];

        tableRegistrations[0] =
                new TableRegistration(
                        1234L,
                        "first-table",
                        Arrays.asList("a", "b"),
                        new TableDistribution(16, Arrays.asList("b", "c")),
                        Maps.newHashMap(),
                        Collections.singletonMap("custom-3", "\"300\""),
                        "file://local/remote",
                        1735538268L,
                        1735538270L);

        tableRegistrations[1] =
                new TableRegistration(
                        1234L,
                        "second-table",
                        Collections.emptyList(),
                        new TableDistribution(32, Collections.emptyList()),
                        Collections.singletonMap("option-3", "300"),
                        Maps.newHashMap(),
                        null,
                        -1,
                        -1);

        return tableRegistrations;
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":2,\"table_id\":1234,\"comment\":\"first-table\",\"partition_key\":[\"a\",\"b\"],"
                    + "\"bucket_key\":[\"b\",\"c\"],\"bucket_count\":16,\"properties\":{},\"custom_properties\":{\"custom-3\":\"\\\"300\\\"\"},\"remote_data_dir\":\"file://local/remote\",\"created_time\":1735538268,\"modified_time\":1735538270,\"bucket_count_epoch\":0}",
            "{\"version\":2,\"table_id\":1234,\"comment\":\"second-table\",\"bucket_count\":32,\"properties\":{\"option-3\":\"300\"},\"custom_properties\":{},\"created_time\":-1,\"modified_time\":-1,\"bucket_count_epoch\":0}",
        };
    }
}
