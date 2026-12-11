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

package org.apache.fluss.config;

import org.apache.fluss.metadata.DeleteBehavior;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TableConfig}. */
class TableConfigTest {

    @Test
    void testDedupKeys() {
        Configuration config = new Configuration();
        TableConfig tableConfig = new TableConfig(config);
        assertThat(tableConfig.getDedupKeys()).isEmpty();
        assertThat(tableConfig.hasDedupKeys()).isFalse();

        config.set(ConfigOptions.TABLE_DEDUP_KEYS, " tenant , id ");
        assertThat(tableConfig.hasDedupKeys()).isTrue();
        assertThat(tableConfig.getDedupKeys()).containsExactly("tenant", "id");
        assertThatThrownBy(() -> tableConfig.getDedupKeys().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testRejectsMalformedDedupKeys() {
        Configuration config = new Configuration();
        TableConfig tableConfig = new TableConfig(config);
        for (String keys : new String[] {"", " ", ",id", "id,,tenant", "id,"}) {
            config.set(ConfigOptions.TABLE_DEDUP_KEYS, keys);
            assertThatThrownBy(tableConfig::getDedupKeys)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("blank");
        }
        config.set(ConfigOptions.TABLE_DEDUP_KEYS, "id, id ");
        assertThatThrownBy(tableConfig::getDedupKeys)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate deduplication key column 'id'");
    }

    @Test
    void testDataLakeBranch() {
        Configuration conf = new Configuration();
        TableConfig tableConfig = new TableConfig(conf);

        assertThat(tableConfig.getDataLakeBranch()).isEmpty();
        conf.set(ConfigOptions.TABLE_DATALAKE_BRANCH, "rt");
        assertThat(tableConfig.getDataLakeBranch()).hasValue("rt");
        conf.removeConfig(ConfigOptions.TABLE_DATALAKE_BRANCH);
        assertThat(tableConfig.getDataLakeBranch()).isEmpty();
    }

    @Test
    void testMinInSyncReplicas() {
        Configuration conf = new Configuration();
        TableConfig tableConfig = new TableConfig(conf);

        assertThat(tableConfig.getMinInSyncReplicas()).isEmpty();
        conf.setString("table.min-in-sync-replicas", "2");
        assertThat(tableConfig.getMinInSyncReplicas()).hasValue(2);
        conf.removeConfig(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS);
        assertThat(tableConfig.getMinInSyncReplicas()).isEmpty();
    }

    @Test
    void testDeleteBehavior() {
        Configuration conf = new Configuration();
        TableConfig tableConfig = new TableConfig(conf);

        // Test default value (empty optional since not set)
        assertThat(tableConfig.getDeleteBehavior()).isEmpty();

        // Test configured value
        conf.set(ConfigOptions.TABLE_DELETE_BEHAVIOR, DeleteBehavior.ALLOW);
        TableConfig tableConfig2 = new TableConfig(conf);
        assertThat(tableConfig2.getDeleteBehavior()).hasValue(DeleteBehavior.ALLOW);

        // Test IGNORE
        conf.set(ConfigOptions.TABLE_DELETE_BEHAVIOR, DeleteBehavior.IGNORE);
        TableConfig tableConfig3 = new TableConfig(conf);
        assertThat(tableConfig3.getDeleteBehavior()).hasValue(DeleteBehavior.IGNORE);
    }

    @Test
    void testTieredLogLocalTtl() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLE_LOG_TTL, Duration.ofDays(3));
        TableConfig tableConfig = new TableConfig(conf);

        assertThat(tableConfig.getLocalLogTTLMs()).isEqualTo(Duration.ofDays(3).toMillis());

        conf.set(ConfigOptions.TABLE_LOG_LOCAL_TTL, Duration.ofHours(6));
        assertThat(tableConfig.getLocalLogTTLMs()).isEqualTo(Duration.ofHours(6).toMillis());

        conf.removeConfig(ConfigOptions.TABLE_LOG_LOCAL_TTL);
        assertThat(tableConfig.getLocalLogTTLMs()).isEqualTo(Duration.ofDays(3).toMillis());
    }

    @Test
    void testDeduplicationTtlUsesKvStateRetention() {
        Configuration conf = new Configuration();
        TableConfig tableConfig = new TableConfig(conf);
        assertThat(tableConfig.getDedupTTL()).isEmpty();
        assertThat(tableConfig.getKvTTL()).isEmpty();

        conf.set(ConfigOptions.TABLE_DEDUP_TTL, Duration.ofDays(1));
        assertThat(tableConfig.getDedupTTL()).hasValue(Duration.ofDays(1));
        assertThat(tableConfig.getKvTTL()).hasValue(Duration.ofDays(1));

        conf.removeConfig(ConfigOptions.TABLE_DEDUP_TTL);
        conf.set(ConfigOptions.TABLE_KV_TTL, Duration.ofHours(1));
        assertThat(tableConfig.getDedupTTL()).isEmpty();
        assertThat(tableConfig.getKvTTL()).hasValue(Duration.ofHours(1));
    }

    @Test
    void testKvValueLayoutVersion() {
        Configuration conf = new Configuration();
        TableConfig tableConfig = new TableConfig(conf);

        assertThat(tableConfig.getKvValueLayoutVersion()).isEmpty();
        conf.set(ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION, 2);
        assertThat(tableConfig.getKvValueLayoutVersion()).hasValue(2);
    }
}
