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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link RollingSstWriter}. */
class RollingSstWriterTest {

    @TempDir Path tempDir;

    @Test
    void testFullSstIsStoredAndAnotherStarted() throws Exception {
        File localDir = Files.createDirectories(tempDir.resolve("local")).toFile();
        Path remote = tempDir.resolve("remote");

        List<SstFileEntry> ssts = write(localDir, remote, 5, 2);

        assertThat(ssts)
                .extracting(SstFileEntry::getFileName)
                .containsExactly("sst_0.sst", "sst_1.sst", "sst_2.sst");
        List<List<String>> keys = new ArrayList<>();
        for (SstFileEntry f : ssts) {
            Path sst = remote.resolve(f.getFileName());
            assertThat(f.getFileSize()).isEqualTo(Files.size(sst));
            keys.add(readKeys(sst));
        }
        assertThat(keys)
                .containsExactly(
                        Arrays.asList("k1", "k2"),
                        Arrays.asList("k3", "k4"),
                        Collections.singletonList("k5"));
        // nothing local is left behind
        assertThat(localDir).doesNotExist();
    }

    @Test
    void testFullLastSstIsNotFollowedByAnEmptyOne() throws Exception {
        File localDir = Files.createDirectories(tempDir.resolve("local")).toFile();
        Path remote = tempDir.resolve("remote");

        List<SstFileEntry> ssts = write(localDir, remote, 4, 2);

        assertThat(ssts)
                .extracting(SstFileEntry::getFileName)
                .containsExactly("sst_0.sst", "sst_1.sst");
        try (Stream<Path> stored = Files.list(remote)) {
            assertThat(stored).hasSize(2);
        }
        assertThat(localDir).doesNotExist();
    }

    @Test
    void testKeysMustAscendWithinAndAcrossSsts() throws Exception {
        File localDir = Files.createDirectories(tempDir.resolve("local")).toFile();
        try (RollingSstWriter writer =
                new RollingSstWriter(localDir, new FsPath(tempDir.resolve("remote").toUri()), 2)) {
            writer.put(bytes("k1"), value());
            // RocksDB checks the order within an SST
            assertThatThrownBy(() -> writer.put(bytes("k1"), value()))
                    .isInstanceOf(IOException.class);
            writer.delete(bytes("k2"));
            // the writer checks it where the next SST starts
            assertThatThrownBy(() -> writer.put(bytes("k2"), value()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("strictly ascending");
            assertThatThrownBy(() -> writer.delete(bytes("k0")))
                    .isInstanceOf(IllegalArgumentException.class);
            writer.put(bytes("k3"), value());
            assertThat(writer.finish()).hasSize(2);
        }
    }

    /** Writes keys {@code k1} to {@code k<keys>} with SSTs of at most {@code maxEntriesPerSst}. */
    private static List<SstFileEntry> write(
            File localDir, Path remote, int keys, int maxEntriesPerSst) throws Exception {
        try (RollingSstWriter writer =
                new RollingSstWriter(localDir, new FsPath(remote.toUri()), maxEntriesPerSst)) {
            for (int i = 1; i <= keys; i++) {
                writer.put(bytes("k" + i), new FilePos(0, i).encode());
            }
            return writer.finish();
        }
    }

    private static byte[] value() throws IOException {
        return new FilePos(0, 0).encode();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static List<String> readKeys(Path sst) throws Exception {
        RocksDB.loadLibrary();
        List<String> keys = new ArrayList<>();
        try (Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions()) {
            reader.open(sst.toString());
            try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    keys.add(new String(it.key(), StandardCharsets.UTF_8));
                }
            }
        }
        return keys;
    }
}
