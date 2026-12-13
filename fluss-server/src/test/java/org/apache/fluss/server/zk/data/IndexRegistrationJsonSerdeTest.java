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

import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.zk.data.ZkData.IndexZNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests persisted index registrations and their ZooKeeper paths. */
class IndexRegistrationJsonSerdeTest {
    @Test
    void testRoundTrip() {
        IndexRegistration registration =
                new IndexRegistration(
                        12,
                        13,
                        4,
                        Collections.singletonMap("table.replication.factor", "3"),
                        "/data");
        byte[] encoded = IndexZNode.encode(registration);
        assertThat(new String(encoded, UTF_8))
                .isEqualTo(
                        "{\"main_table_id\":12,\"index_table_id\":13,\"bucket_count\":4,"
                                + "\"properties\":{\"table.replication.factor\":\"3\"},\"remote_data_dir\":\"/data\"}");
        assertThat(IndexZNode.decode(encoded)).isEqualTo(registration);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{",
                "{}",
                "{\"main_table_id\":12,\"index_table_id\":13,\"bucket_count\":4,\"properties\":{}}",
                "{\"main_table_id\":12,\"index_table_id\":13,\"bucket_count\":4,\"properties\":{},\"remote_data_dir\":null}",
                "{\"main_table_id\":\"12\",\"index_table_id\":13,\"bucket_count\":4,\"properties\":{}}",
                "{\"main_table_id\":12,\"index_table_id\":13,\"bucket_count\":4,\"properties\":{},\"remote_data_dir\":1}"
            })
    void testRejectMalformedRegistration(String json) {
        assertThatThrownBy(() -> IndexZNode.decode(json.getBytes(UTF_8)))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void testParseExactIndexPath() {
        TablePath table = TablePath.of("db", "users");
        String path = "/metadata/databases/db/tables/users/indexes/email";
        assertThat(IndexZNode.path(table, "email")).isEqualTo(path);
        assertThat(IndexZNode.parsePath(path)).isNotNull();
        assertThat(IndexZNode.parsePath(path + "/child")).isNull();
        assertThat(IndexZNode.parsePath(path + "/")).isNull();
        TablePath indexes = TablePath.of("indexes", "indexes");
        assertThat(IndexZNode.parsePath(IndexZNode.path(indexes, "email")).f0).isEqualTo(indexes);
    }
}
