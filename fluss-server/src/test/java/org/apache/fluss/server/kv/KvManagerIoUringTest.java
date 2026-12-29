/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for io_uring startup configuration without changing process-wide RocksDB state. */
class KvManagerIoUringTest {

    @ParameterizedTest
    @CsvSource({
        ", , true, true",
        ", , false, false",
        ", false, true, false",
        ", TRUE, false, false",
        ", TRUE, true, true",
        "false, true, true, false",
        "true, false, true, true"
    })
    void testConfigureIoUring(Boolean configured, String env, boolean supported, boolean expected) {
        Configuration conf = new Configuration();
        if (configured != null) {
            conf.set(ConfigOptions.KV_ROCKSDB_IO_URING_ENABLED, configured);
        }
        List<Boolean> settings = new ArrayList<>();
        KvManager.configureRocksDbIoUring(
                conf,
                name -> {
                    assertThat(configured).isNull();
                    assertThat(name).isEqualTo("ROCKSDB_IO_URING_ENABLED");
                    return env;
                },
                () -> {
                    assertThat(configured).isNotEqualTo(Boolean.FALSE);
                    if (configured == null) {
                        assertThat(env).isNotEqualTo("false");
                    }
                    return supported;
                },
                settings::add);
        assertThat(settings).containsExactly(expected);
    }
}
