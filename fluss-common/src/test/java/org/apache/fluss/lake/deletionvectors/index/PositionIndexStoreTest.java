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

import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the values of {@link PositionIndexStore}. */
class PositionIndexStoreTest {

    private static final String MANIFEST = "rowPos/deltas/10/rowpos-delta.manifest";

    @TempDir Path tempDir;

    @Test
    void testRegisteredIndexDeltaEquality() {
        RegisteredIndexDelta registeredDelta = new RegisteredIndexDelta(-1, 100, MANIFEST);

        assertThat(registeredDelta)
                .isEqualTo(new RegisteredIndexDelta(-1, 100, MANIFEST))
                .hasSameHashCodeAs(new RegisteredIndexDelta(-1, 100, MANIFEST))
                .isNotEqualTo(new RegisteredIndexDelta(5, 100, MANIFEST))
                .isNotEqualTo(new RegisteredIndexDelta(-1, 101, MANIFEST))
                .isNotEqualTo(
                        new RegisteredIndexDelta(-1, 100, "rowPos/deltas/11/rowpos-delta.manifest"))
                .isNotEqualTo(MANIFEST)
                .hasToString("-1->100 (rowPos/deltas/10/rowpos-delta.manifest)");
        assertThat(registeredDelta.getParentSnapshotId()).isEqualTo(-1);
        assertThat(registeredDelta.getSnapshotId()).isEqualTo(100);
        assertThat(registeredDelta.getManifest()).isEqualTo(MANIFEST);
    }

    @Test
    void testClosingALocalBucketDeltaDeletesItsDirectory() throws Exception {
        File dir = Files.createDirectories(tempDir.resolve("delta")).toFile();
        Files.write(dir.toPath().resolve("sst_0.sst"), new byte[] {1});
        LocalBucketDelta delta =
                new LocalBucketDelta(
                        dir,
                        Collections.singletonList(dir.toPath().resolve("sst_0.sst").toString()),
                        Collections.emptyMap(),
                        Collections.emptyList());

        delta.close();
        assertThat(dir).doesNotExist();
        // the empty delta has no directory
        LocalBucketDelta.EMPTY.close();
    }
}
