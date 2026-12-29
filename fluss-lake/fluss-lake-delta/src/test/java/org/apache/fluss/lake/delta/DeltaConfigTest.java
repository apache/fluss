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

package org.apache.fluss.lake.delta;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.testutils.common.CommonTestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DeltaConfigTest {
    @TempDir private Path tempDir;

    @Test
    void testHadoopConfFromEnvironment() throws Exception {
        Path hadoopHome = tempDir.resolve("home");
        Path hadoopConfDir = tempDir.resolve("conf");
        writeSite(
                hadoopHome.resolve("etc/hadoop/core-site.xml"), "k.home", "home", "k.dir", "home");
        writeSite(hadoopConfDir.resolve("hdfs-site.xml"), "k.dir", "dir", "k.option", "dir");
        Configuration options = new Configuration();
        options.setString("k.option", "option");

        Map<String, String> originalEnv = new HashMap<>(System.getenv());
        HashMap<String, String> newEnv = new HashMap<>(originalEnv);
        newEnv.put("HADOOP_HOME", hadoopHome.toString());
        newEnv.put("HADOOP_CONF_DIR", hadoopConfDir.toString());
        org.apache.hadoop.conf.Configuration hadoopConf;
        try {
            CommonTestUtils.setEnv(newEnv);
            hadoopConf = DeltaConfig.hadoopConf(options);
        } finally {
            CommonTestUtils.setEnv(originalEnv);
        }

        assertThat(hadoopConf.get("k.home")).isEqualTo("home");
        assertThat(hadoopConf.get("k.dir")).isEqualTo("dir");
        assertThat(hadoopConf.get("k.option")).isEqualTo("option");
    }

    private static void writeSite(Path file, String... keyValues) throws Exception {
        org.apache.hadoop.conf.Configuration site = new org.apache.hadoop.conf.Configuration(false);
        for (int i = 0; i < keyValues.length; i += 2) {
            site.set(keyValues[i], keyValues[i + 1]);
        }
        Files.createDirectories(file.getParent());
        try (OutputStream out = Files.newOutputStream(file)) {
            site.writeXml(out);
        }
    }
}
