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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.utils.json.JsonSerdeTestBase;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Tests for {@link RecoveryManifestJsonSerde}. */
class RecoveryManifestJsonSerdeTest extends JsonSerdeTestBase<RecoveryManifest> {

    RecoveryManifestJsonSerdeTest() {
        super(RecoveryManifestJsonSerde.INSTANCE);
    }

    @Override
    protected RecoveryManifest[] createObjects() {
        Map<Long, Set<Integer>> buckets = new TreeMap<>();
        buckets.put(-1L, new HashSet<>(Arrays.asList(2, 0)));
        buckets.put(5L, Collections.singleton(1));
        return new RecoveryManifest[] {
            new RecoveryManifest(
                    LakeIndexRegistration.EMPTY_LAKE,
                    LakeIndexRegistration.NO_FILE_ID,
                    Collections.emptyMap()),
            new RecoveryManifest(100, 7, buckets)
        };
    }

    @Override
    protected String[] expectedJsons() {
        return new String[] {
            "{\"version\":1,\"base_snapshot_id\":-1,\"max_file_id\":-1,\"partitions\":[]}",
            "{\"version\":1,\"base_snapshot_id\":100,\"max_file_id\":7,"
                    + "\"partitions\":[{\"partition_id\":-1,\"buckets\":[0,2]},"
                    + "{\"partition_id\":5,\"buckets\":[1]}]}"
        };
    }
}
