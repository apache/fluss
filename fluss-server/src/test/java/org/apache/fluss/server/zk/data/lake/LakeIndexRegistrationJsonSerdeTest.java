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

package org.apache.fluss.server.zk.data.lake;

import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.utils.json.JsonSerdeTestBase;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LakeIndexRegistrationJsonSerde}. */
class LakeIndexRegistrationJsonSerdeTest extends JsonSerdeTestBase<LakeIndexRegistration> {

    LakeIndexRegistrationJsonSerdeTest() {
        super(LakeIndexRegistrationJsonSerde.INSTANCE);
    }

    @Override
    protected LakeIndexRegistration[] createObjects() {
        return new LakeIndexRegistration[] {
            new LakeIndexRegistration(
                    "/lake/rowPos/deltas/7/rowpos-delta.manifest",
                    LakeIndexRegistration.EMPTY_LAKE,
                    LakeIndexRegistration.NO_FILE_ID),
            new LakeIndexRegistration("/lake/rowPos/deltas/8/rowpos-delta.manifest", 20L, 5L)
        };
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":1,\"manifest\":\"/lake/rowPos/deltas/7/rowpos-delta.manifest\","
                    + "\"base_snapshot_id\":-1,\"max_file_id\":-1}",
            "{\"version\":1,\"manifest\":\"/lake/rowPos/deltas/8/rowpos-delta.manifest\","
                    + "\"base_snapshot_id\":20,\"max_file_id\":5}"
        };
    }

    /**
     * Fields added by a later release are ignored, so an optional field needs no new version; a
     * newer version is refused.
     */
    @Test
    void testUnknownFieldIsIgnoredAndNewerVersionIsRefused() {
        String withExtraField =
                "{\"version\":1,\"manifest\":\"/m\",\"base_snapshot_id\":20,\"max_file_id\":5,"
                        + "\"commit_identity\":\"abc\"}";
        assertThat(read(withExtraField)).isEqualTo(new LakeIndexRegistration("/m", 20L, 5L));

        String newer = withExtraField.replace("\"version\":1", "\"version\":2");
        assertThatThrownBy(() -> read(newer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("format version 2 is unknown");
    }

    private static LakeIndexRegistration read(String json) {
        return JsonSerdeUtils.readValue(
                json.getBytes(StandardCharsets.UTF_8), LakeIndexRegistrationJsonSerde.INSTANCE);
    }
}
