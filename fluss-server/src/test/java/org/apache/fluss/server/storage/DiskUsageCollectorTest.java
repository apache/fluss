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

package org.apache.fluss.server.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DiskUsageCollector}. */
class DiskUsageCollectorTest {

    @TempDir private File tempDir;

    @Test
    void testCollectReturnsRatioInRange() throws Exception {
        File dataDir = new File(tempDir, "data-0");
        assertThat(dataDir.mkdirs()).isTrue();

        DiskUsageCollector collector = new DiskUsageCollector(Collections.singletonList(dataDir));

        double ratio = collector.collect();
        assertThat(ratio).isBetween(0.0, 1.0);
    }

    @Test
    void testCollectWithMultipleDirsOnSameFileStore() throws Exception {
        File dataDir1 = new File(tempDir, "data-1");
        File dataDir2 = new File(tempDir, "data-2");
        assertThat(dataDir1.mkdirs()).isTrue();
        assertThat(dataDir2.mkdirs()).isTrue();
        assertThat(Files.getFileStore(dataDir1.toPath()))
                .isEqualTo(Files.getFileStore(dataDir2.toPath()));

        DiskUsageCollector collector = new DiskUsageCollector(Arrays.asList(dataDir1, dataDir2));

        assertThat(collector.collect()).isBetween(0.0, 1.0);
    }

    @Test
    void testSharedStoreSamplingFailurePreservesWriteLock() throws Exception {
        File first = Files.createDirectory(tempDir.toPath().resolve("first")).toFile();
        File second = Files.createDirectory(tempDir.toPath().resolve("second")).toFile();
        DiskUsageCollector collector =
                new DiskUsageCollector(
                        Arrays.asList(first, second),
                        store -> {
                            throw new IOException("Failed to query disk space");
                        });
        DiskUsageMonitor monitor =
                new DiskUsageMonitor(1, collector, 0.85, 0.80, (usage, locked) -> {});
        monitor.update(0.90);

        monitor.runOnce();

        assertThat(monitor.isLocked()).isTrue();
        assertThat(monitor.getLastUsageRatio()).isEqualTo(0.90);
        assertThatThrownBy(collector::collect).isInstanceOf(IOException.class);
    }

    @Test
    void testSharedStoreRetriesUntilFirstSuccessfulSample() throws Exception {
        File first = Files.createDirectory(tempDir.toPath().resolve("first")).toFile();
        File second = Files.createDirectory(tempDir.toPath().resolve("second")).toFile();
        File third = Files.createDirectory(tempDir.toPath().resolve("third")).toFile();
        AtomicInteger attempts = new AtomicInteger();
        DiskUsageCollector collector =
                new DiskUsageCollector(
                        Arrays.asList(first, second, third),
                        store -> {
                            if (attempts.incrementAndGet() == 1) {
                                throw new IOException("Transient disk space query failure");
                            }
                            return 0.95;
                        });

        assertThat(collector.collect()).isEqualTo(0.95);
        assertThat(attempts.get()).isEqualTo(2);
    }

    @Test
    void testEmptyDataDirsReturnsZero() throws Exception {
        DiskUsageCollector collector = new DiskUsageCollector(Collections.emptyList());
        assertThat(collector.collect()).isEqualTo(0.0);
    }

    @Test
    void testPartialFailureSkipsBadDirAndReportsRemaining() throws Exception {
        File goodDir = new File(tempDir, "good");
        assertThat(goodDir.mkdirs()).isTrue();
        File badDir = new File(tempDir, "does-not-exist/nested");

        DiskUsageCollector collector = new DiskUsageCollector(Arrays.asList(badDir, goodDir));
        double ratio = collector.collect();
        assertThat(ratio).isBetween(0.0, 1.0);
    }

    @Test
    void testAllDirsFailThrowsIOException() {
        File bad1 = new File("/__fluss_non_existent_1__/x");
        File bad2 = new File("/__fluss_non_existent_2__/y");

        DiskUsageCollector collector = new DiskUsageCollector(Arrays.asList(bad1, bad2));
        assertThatThrownBy(collector::collect)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("All 2 data directories failed");
    }
}
