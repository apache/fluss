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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests of the format versions of the files of {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreFormatTest {

    private static final long TABLE_ID = 1L;
    private static final TableBucket B0 = new TableBucket(TABLE_ID, 0);
    // names both the version of the file and the newest version this release reads
    private static final String NEWER =
            "its format version 2 is unknown; this Fluss version reads format versions up to 1.";

    @TempDir Path tempDir;

    private Path root;
    private FlussPositionIndexStore store;

    @BeforeEach
    void setUp() throws IOException {
        root = Files.createDirectories(tempDir.resolve("lake"));
        store = new FlussPositionIndexStore(new FsPath(root.toUri()));
    }

    @Test
    void testChangeRoundTrip() throws Exception {
        PositionIndexStore.BucketPart part = store.writeBucket(1, B0, entries("k", 7, 3));
        assertThat(read(changeDir(1).resolve(IndexLayout.CHANGE_STARTED)))
                .startsWith("{\"version\":1,\"start_time\":");
        LakeIndexRegistration registration =
                store.commitChange(
                        1,
                        -1,
                        7,
                        Collections.singletonMap(
                                B0,
                                new PositionIndexStore.BucketChange(
                                        part,
                                        Collections.singletonMap(7L, "f7.parquet"),
                                        Collections.emptyList())));

        assertThat(read(changeDir(1).resolve(RecoveryManifest.FILE_NAME)))
                .isEqualTo(
                        "{\"version\":1,\"base_snapshot_id\":-1,\"max_file_id\":7,"
                                + "\"partitions\":[{\"partition_id\":-1,\"buckets\":[0]}]}");
        assertThat(registration)
                .isEqualTo(
                        new LakeIndexRegistration(
                                new FsPath(changeDir(1).resolve(RecoveryManifest.FILE_NAME).toUri())
                                        .toString(),
                                -1,
                                7));
        PositionIndexStore.BucketData data =
                store.readChange(
                        new PositionIndexStore.ChainEntry(-1, 100, registration.manifest()),
                        B0,
                        dl());
        assertThat(data.addedFiles).containsOnly(entry(7L, "f7.parquet"));
        assertThat(data.localSsts).hasSize(1);
    }

    @Test
    void testNewerRecoveryManifestIsRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve(RecoveryManifest.FILE_NAME),
                "{\"version\":2,\"base_snapshot_id\":-1,\"max_file_id\":7,\"partitions\":[]}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("rowPos/1/recovery.manifest")
                .cause()
                .hasMessageContaining(NEWER);
        assertThatThrownBy(() -> store.readRecoveryManifest(entry.manifest))
                .hasMessageContaining("rowPos/1/recovery.manifest")
                .cause()
                .hasMessageContaining(NEWER);
    }

    @Test
    void testNewerManifestIsRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve("rowpos.manifest"),
                "{\"version\":2,\"sst_value_version\":1,\"buckets\":{}}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("rowPos/1/rowpos.manifest")
                .cause()
                .hasMessageContaining(NEWER);
    }

    @Test
    void testNewerSstValuesOfAManifestAreRejected() throws Exception {
        PositionIndexStore.ChainEntry entry = commitWithFile(1, 7);
        write(
                changeDir(1).resolve("rowpos.manifest"),
                "{\"version\":1,\"sst_value_version\":2,\"buckets\":{}}");

        assertThatThrownBy(() -> store.readChange(entry, B0, dl()))
                .hasMessageContaining("rowPos/1/rowpos.manifest")
                .cause()
                .hasMessageContaining("the SST values of")
                .hasMessageContaining(NEWER);
    }

    @Test
    void testStagedPartOfANewerChangeIsRejected() throws Exception {
        long stagingId = 5_000_000_000L;
        PositionIndexStore.BucketPart staged;
        try (PositionIndexStore.StagedPartWriter writer =
                store.stageBucket(stagingId, B0, "", null)) {
            writer.put(bytes("k1"), new FilePos(0, 0));
            staged = writer.finish();
        }
        Path started = changeDir(stagingId).resolve(IndexLayout.CHANGE_STARTED);
        assertThat(read(started)).startsWith("{\"version\":1,");
        write(started, "{\"version\":2,\"start_time\":0}");

        assertThatThrownBy(
                        () ->
                                store.publishStaged(
                                        stagingId, 9, B0, staged, Collections.singletonMap(0L, 5L)))
                .hasMessageContaining("rowPos/" + stagingId + "/_STARTED")
                .cause()
                .hasMessageContaining(NEWER);
    }

    // ------------------------------------------------------------------------------------------

    /**
     * Completes a change of B0 on an empty lake that adds file id {@code fileId}, registered as
     * snapshot 100.
     */
    private PositionIndexStore.ChainEntry commitWithFile(long changeId, long fileId)
            throws IOException {
        LakeIndexRegistration registration =
                store.commitChange(
                        changeId,
                        LakeIndexRegistration.EMPTY_LAKE,
                        fileId,
                        Collections.singletonMap(
                                B0,
                                new PositionIndexStore.BucketChange(
                                        PositionIndexStore.BucketPart.NONE,
                                        Collections.singletonMap(fileId, "f" + fileId + ".parquet"),
                                        Collections.emptyList())));
        return new PositionIndexStore.ChainEntry(
                LakeIndexRegistration.EMPTY_LAKE, 100, registration.manifest());
    }

    private static Iterator<Map.Entry<byte[], FilePos>> entries(String key, int fileId, long pos) {
        TreeMap<byte[], FilePos> m =
                new TreeMap<>(TestingPositionIndexChangeBuilder::compareUnsigned);
        m.put(bytes(key), new FilePos(fileId, pos));
        return m.entrySet().iterator();
    }

    private Path changeDir(long changeId) {
        return root.resolve("rowPos").resolve(String.valueOf(changeId));
    }

    private File dl() throws IOException {
        return Files.createTempDirectory(tempDir, "dl").toFile();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String read(Path path) throws IOException {
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    }

    private static void write(Path path, String content) throws IOException {
        Files.write(path, bytes(content));
    }
}
