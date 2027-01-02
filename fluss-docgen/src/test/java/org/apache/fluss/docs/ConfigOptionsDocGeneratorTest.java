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

package org.apache.fluss.docs;

import org.apache.fluss.config.ConfigOptions;

import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

class ConfigOptionsDocGeneratorTest {

    @Test
    void testGeneratorRunsSuccessfully() throws Exception {
        // This triggers your generator logic
        ConfigOptionsDocGenerator.main(new String[] {});

        // Verify the file was actually created
        File generatedFile = new File("website/docs/_configs/_partial_config.mdx");
        assertThat(generatedFile).exists();
    }

    @Test
    void testFormatSubSecondDurationDefaultValue() {
        assertThat(ConfigDocUtils.formatDefaultValue(ConfigOptions.LOG_REPLICA_FETCH_LINGER_TIME))
                .isEqualTo("5 ms");
        assertThat(ConfigDocUtils.formatDefaultValue(ConfigOptions.LOG_REPLICA_FETCH_WAIT_MAX_TIME))
                .isEqualTo("500 ms");
        assertThat(ConfigDocUtils.formatDefaultValue(ConfigOptions.LOG_REPLICA_FETCH_MIN_BYTES))
                .isEqualTo("16 kb");
    }
}
