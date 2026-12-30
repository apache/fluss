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

package org.apache.fluss.client;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for filesystem configuration handling in {@link FlussConnection}. */
class FlussConnectionFileSystemConfigTest {

    @Test
    void testBuildFileSystemConfigDefaultsToSecurityTokensEnabled() {
        Configuration clientConf = new Configuration();
        clientConf.setString("client.fs.s3.region", "eu-west-1");
        clientConf.setString("client.id", "test-client");

        Configuration fsConf = FlussConnection.buildFileSystemConfig(clientConf);

        assertThat(fsConf.toMap().get("s3.region")).isEqualTo("eu-west-1");
        assertThat(fsConf.toMap().get("client.id")).isNull();
        assertThat(fsConf.getBoolean(ConfigOptions.FILESYSTEM_SECURITY_TOKEN_ENABLED)).isTrue();
    }

    @Test
    void testBuildFileSystemConfigPropagatesDisabledSecurityToken() {
        Configuration clientConf = new Configuration();
        clientConf.set(ConfigOptions.FILESYSTEM_SECURITY_TOKEN_ENABLED, false);
        clientConf.setString("client.fs.s3.region", "eu-west-1");

        Configuration fsConf = FlussConnection.buildFileSystemConfig(clientConf);

        assertThat(fsConf.toMap().get("s3.region")).isEqualTo("eu-west-1");
        assertThat(fsConf.getBoolean(ConfigOptions.FILESYSTEM_SECURITY_TOKEN_ENABLED)).isFalse();
    }
}
