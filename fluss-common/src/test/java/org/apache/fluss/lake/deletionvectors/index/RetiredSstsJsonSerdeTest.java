/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.json.JsonSerdeTestBase;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RetiredSstsJsonSerde}. */
class RetiredSstsJsonSerdeTest extends JsonSerdeTestBase<RetiredSsts> {

    RetiredSstsJsonSerdeTest() {
        super(RetiredSstsJsonSerde.INSTANCE);
    }

    @Override
    protected RetiredSsts[] createObjects() {
        return new RetiredSsts[] {
            new RetiredSsts(new TableBucket(1, 0), Collections.singletonList("a")),
            new RetiredSsts(new TableBucket(1, 7L, 2), Arrays.asList("a", "b"))
        };
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":1,\"table_id\":1,\"bucket_id\":0,\"sst_files\":[\"a\"]}",
            "{\"version\":1,\"table_id\":1,\"partition_id\":7,\"bucket_id\":2,"
                    + "\"sst_files\":[\"a\",\"b\"]}"
        };
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"version\":2,\"table_id\":1,\"bucket_id\":0,\"sst_files\":[\"a\"]}",
                "{\"version\":1,\"table_id\":1,\"bucket_id\":0}",
                "{\"version\":1,\"table_id\":1,\"bucket_id\":0,\"sst_files\":null}",
                "{\"version\":1,\"table_id\":1,\"bucket_id\":0,\"sst_files\":[\"../0/a\"]}"
            })
    void testInvalidRecordIsRefused(String json) {
        assertThatThrownBy(() -> RetiredSsts.fromJsonBytes(json.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
