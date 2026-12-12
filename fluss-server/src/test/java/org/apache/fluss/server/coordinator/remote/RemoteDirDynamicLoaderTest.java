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

package org.apache.fluss.server.coordinator.remote;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.ConfigException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RemoteDirDynamicLoader}. */
class RemoteDirDynamicLoaderTest {

    @Test
    void testReconfigureWithStrategyChange() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));
        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf)) {
            RemoteDirSelector selector = loader.getRemoteDirSelector();
            assertThat(selector).isInstanceOf(RoundRobinRemoteDirSelector.class);

            // 1. Reconfigure with WEIGHTED_ROUND_ROBIN strategy
            Configuration newConfig = new Configuration(conf);
            newConfig.set(
                    ConfigOptions.REMOTE_DATA_DIRS_STRATEGY,
                    ConfigOptions.RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN);
            newConfig.set(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS, Arrays.asList(1, 2));
            loader.reconfigure(newConfig);

            // Selector should be replaced
            assertThat(loader.getRemoteDirSelector()).isNotSameAs(selector);
            assertThat(loader.getRemoteDirSelector())
                    .isInstanceOf(WeightedRoundRobinRemoteDirSelector.class);

            selector = loader.getRemoteDirSelector();

            // 2. Reset the dynamic strategy and weights to their defaults
            loader.reconfigure(conf);

            // Selector should be replaced
            assertThat(loader.getRemoteDirSelector()).isNotSameAs(selector);
            assertThat(loader.getRemoteDirSelector())
                    .isInstanceOf(RoundRobinRemoteDirSelector.class);
        }
    }

    @Test
    void testReconfigureWithWeightsChange() throws Exception {
        Configuration conf = new Configuration();
        conf.set(
                ConfigOptions.REMOTE_DATA_DIRS_STRATEGY,
                ConfigOptions.RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN);
        conf.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));
        conf.set(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS, Arrays.asList(1, 2));

        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf)) {
            RemoteDirSelector originalSelector = loader.getRemoteDirSelector();
            assertThat(originalSelector).isInstanceOf(WeightedRoundRobinRemoteDirSelector.class);

            // Reconfigure with weights change
            Configuration newConfig = new Configuration(conf);
            newConfig.set(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS, Arrays.asList(3, 4));
            loader.reconfigure(newConfig);

            // Container should be replaced
            assertThat(loader.getRemoteDirSelector()).isNotSameAs(originalSelector);
            assertThat(loader.getRemoteDirSelector())
                    .isInstanceOf(WeightedRoundRobinRemoteDirSelector.class);
        }
    }

    @Test
    void testInvalidWeightsKeepCurrentSelector() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));
        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf)) {
            RemoteDirSelector originalSelector = loader.getRemoteDirSelector();
            Configuration invalid = new Configuration(conf);
            invalid.set(
                    ConfigOptions.REMOTE_DATA_DIRS_STRATEGY,
                    ConfigOptions.RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN);
            invalid.set(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS, Arrays.asList(0, 0));

            assertThatThrownBy(() -> loader.validate(invalid)).isInstanceOf(ConfigException.class);
            assertThatThrownBy(() -> loader.reconfigure(invalid))
                    .isInstanceOf(ConfigException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            assertThat(loader.getRemoteDirSelector()).isSameAs(originalSelector);
        }
    }

    @Test
    void testValidateRemoteDataDirsChange() throws Exception {
        // 1. New dirs must contain all old remote.data.dirs
        Configuration conf1 = new Configuration();
        conf1.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));
        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf1)) {
            Configuration newConfig = new Configuration(conf1);
            newConfig.set(
                    ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir2", "hdfs://dir3"));

            assertThatThrownBy(() -> loader.validate(newConfig))
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("must contain all existing remote data directories");
        }

        // 2. New dirs must also contain old remote.data.dir (singular)
        Configuration conf2 = new Configuration();
        conf2.setString(ConfigOptions.REMOTE_DATA_DIR, "hdfs://original-dir");
        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf2)) {
            Configuration newConfig = new Configuration(conf2);
            newConfig.set(
                    ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));

            assertThatThrownBy(() -> loader.validate(newConfig))
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("must contain all existing remote data directories")
                    .hasMessageContaining("hdfs://original-dir");

            // 3. The original directory must stay first when migrating to multiple directories.
            newConfig.set(
                    ConfigOptions.REMOTE_DATA_DIRS,
                    Arrays.asList("hdfs://dir2", "hdfs://original-dir"));
            assertThatThrownBy(() -> loader.validate(newConfig))
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("first entry")
                    .hasMessageContaining("hdfs://original-dir");

            Configuration validConfig = new Configuration(conf2);
            validConfig.set(
                    ConfigOptions.REMOTE_DATA_DIRS,
                    Arrays.asList("hdfs://original-dir", "hdfs://dir2"));
            loader.validate(validConfig);
        }
    }

    @Test
    void testOnlyNonDefaultRemoteDataDirsCanBeReordered() throws Exception {
        Configuration conf = new Configuration();
        conf.set(
                ConfigOptions.REMOTE_DATA_DIRS,
                Arrays.asList("hdfs://dir1", "hdfs://dir2", "hdfs://dir3"));
        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf)) {
            Configuration update = new Configuration();
            update.set(
                    ConfigOptions.REMOTE_DATA_DIRS,
                    Arrays.asList("hdfs://dir2", "hdfs://dir1", "hdfs://dir3"));
            assertThatThrownBy(() -> loader.validate(update))
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("first entry")
                    .hasMessageContaining("hdfs://dir1");

            update.set(
                    ConfigOptions.REMOTE_DATA_DIRS,
                    Arrays.asList("hdfs://dir1", "hdfs://dir3", "hdfs://dir2"));
            loader.validate(update);
        }
    }

    @Test
    void testValidateDeletingRemoteDataDirsFallsBackToStaticConfiguration() throws Exception {
        Configuration singularConfig = new Configuration();
        singularConfig.setString(ConfigOptions.REMOTE_DATA_DIR, "hdfs://dir1");
        assertDeletingRemoteDataDirsIsRejected(singularConfig);

        Configuration pluralConfig = new Configuration();
        pluralConfig.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1"));
        assertDeletingRemoteDataDirsIsRejected(pluralConfig);
    }

    @Test
    void testReconfigureAfterDeletingStrategyAndWeights() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));

        Configuration weightedConfig = new Configuration(conf);
        weightedConfig.set(
                ConfigOptions.REMOTE_DATA_DIRS_STRATEGY,
                ConfigOptions.RemoteDataDirStrategy.WEIGHTED_ROUND_ROBIN);
        weightedConfig.set(ConfigOptions.REMOTE_DATA_DIRS_WEIGHTS, Arrays.asList(0, 1));

        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(conf)) {
            loader.validate(weightedConfig);
            loader.reconfigure(weightedConfig);
            assertThat(loader.getRemoteDirSelector().nextDataDir()).isEqualTo("hdfs://dir2");

            RemoteDirSelector weightedSelector = loader.getRemoteDirSelector();
            loader.validate(conf);
            loader.reconfigure(conf);

            assertThat(loader.getRemoteDirSelector())
                    .isNotSameAs(weightedSelector)
                    .isInstanceOf(RoundRobinRemoteDirSelector.class);
            assertThat(loader.getRemoteDirSelector().nextDataDir()).isEqualTo("hdfs://dir1");
            assertThat(loader.getRemoteDirSelector().nextDataDir()).isEqualTo("hdfs://dir2");
        }
    }

    private void assertDeletingRemoteDataDirsIsRejected(Configuration staticConfig)
            throws Exception {
        Configuration dynamicConfig = new Configuration(staticConfig);
        dynamicConfig.set(
                ConfigOptions.REMOTE_DATA_DIRS, Arrays.asList("hdfs://dir1", "hdfs://dir2"));

        try (RemoteDirDynamicLoader loader = new RemoteDirDynamicLoader(staticConfig)) {
            loader.validate(dynamicConfig);
            loader.reconfigure(dynamicConfig);
            RemoteDirSelector selector = loader.getRemoteDirSelector();

            assertThatThrownBy(() -> loader.validate(staticConfig))
                    .isInstanceOf(ConfigException.class)
                    .hasMessageContaining("must contain all existing remote data directories");
            assertThat(loader.getRemoteDirSelector()).isSameAs(selector);
            assertThat(selector.nextDataDir()).isEqualTo("hdfs://dir1");
            assertThat(selector.nextDataDir()).isEqualTo("hdfs://dir2");
        }
    }
}
