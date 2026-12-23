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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.lake.delta.tiering.DeltaLakeTieringFactory;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeltaLakeStorage} and {@link DeltaLakeStoragePlugin}. */
class DeltaLakeStorageTest {

    @Test
    void testPluginCreatesLakeStorage() {
        DeltaLakeStoragePlugin plugin = new DeltaLakeStoragePlugin();

        assertThat(plugin.identifier()).isEqualTo("delta");
        assertThat(plugin.createLakeStorage(new Configuration()))
                .isInstanceOf(DeltaLakeStorage.class);
    }

    @Test
    void testCreateLakeCatalog() {
        LakeStorage lakeStorage = new DeltaLakeStorage(new Configuration());

        assertThat(lakeStorage.createLakeCatalog()).isInstanceOf(DeltaLakeCatalog.class);
    }

    @Test
    void testCreateLakeTieringFactory() {
        LakeStorage lakeStorage = new DeltaLakeStorage(new Configuration());

        LakeTieringFactory<?, ?> lakeTieringFactory = lakeStorage.createLakeTieringFactory();

        assertThat(lakeTieringFactory).isInstanceOf(DeltaLakeTieringFactory.class);
        assertThat(lakeTieringFactory.getWriteResultSerializer()).isNotNull();
        assertThat(lakeTieringFactory.getCommittableSerializer()).isNotNull();
    }

    @Test
    void testCreateLakeSource() {
        LakeStorage lakeStorage = new DeltaLakeStorage(new Configuration());

        assertThatThrownBy(
                        () ->
                                lakeStorage.createLakeSource(
                                        TablePath.of("fluss", "log"),
                                        new TableConfig(new Configuration())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("not supported yet");
    }
}
