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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/** Tests of the format versions of the files of {@link FlussPositionIndexStore}. */
class FlussPositionIndexStoreFormatTest {

    private static final TableBucket B0 = new TableBucket(1L, 0);

    @TempDir Path tempDir;

    private FlussPositionIndexStore store;

    @BeforeEach
    void setUp() throws IOException {
        store =
                new FlussPositionIndexStore(
                        new FsPath(Files.createDirectories(tempDir.resolve("lake")).toUri()));
    }

    @Test
    void testDeltaRoundTrip() throws Exception {
        LakeIndexRegistration registration = writeDelta(stage(LakeIndexRegistration.EMPTY_LAKE));
        Path deltaDir = localPath(registration.getManifest()).getParent();

        assertThat(read(deltaDir.resolve(RowPosDeltaManifest.FILE_NAME)))
                .isEqualTo(
                        "{\"version\":1,\"base_snapshot_id\":-1,\"max_file_id\":0,"
                                + "\"partitions\":[{\"partition_id\":-1,\"buckets\":[0]}]}");
        assertThat(read(deltaDir.resolve(RowPosPartitionManifest.FILE_NAME)))
                .isEqualTo(
                        "{\"version\":1,\"sst_value_version\":1,\"buckets\":{\"0\":{"
                                + "\"sst_files\":[{\"name\":\"sst_0.sst\",\"size\":"
                                + Files.size(deltaDir.resolve("0/sst_0.sst"))
                                + "}],\"added_files\":[{\"file_id\":0,\"name\":\"f.parquet\"}],"
                                + "\"removed_files\":[]}}}");
        assertThat(registration)
                .isEqualTo(
                        new LakeIndexRegistration(
                                new FsPath(deltaDir.resolve(RowPosDeltaManifest.FILE_NAME).toUri())
                                        .toString(),
                                LakeIndexRegistration.EMPTY_LAKE,
                                0));
        try (LocalBucketDelta data =
                store.downloadBucket(registeredDelta(registration), B0, dl())) {
            assertThat(data.getAddedFiles()).containsOnly(entry(0L, "f.parquet"));
            assertThat(data.getLocalSsts()).hasSize(1);
        }
    }

    @Test
    void testNewerDeltaManifestIsRejected() throws Exception {
        LakeIndexRegistration registration = writeDelta(stage(LakeIndexRegistration.EMPTY_LAKE));
        write(
                localPath(registration.getManifest()),
                "{\"version\":2,\"base_snapshot_id\":-1,\"max_file_id\":0,\"partitions\":[]}");

        assertThatThrownBy(() -> store.downloadBucket(registeredDelta(registration), B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(RowPosDeltaManifest.FILE_NAME)
                .cause()
                .hasMessage("Unsupported position index delta manifest version: 2");
        assertThatThrownBy(() -> store.readDeltaManifest(registration.getManifest()))
                .hasMessageContaining(RowPosDeltaManifest.FILE_NAME)
                .cause()
                .hasMessage("Unsupported position index delta manifest version: 2");
    }

    @Test
    void testNewerPartitionManifestIsRejected() throws Exception {
        LakeIndexRegistration registration = writeDelta(stage(LakeIndexRegistration.EMPTY_LAKE));
        write(
                localPath(registration.getManifest())
                        .resolveSibling(RowPosPartitionManifest.FILE_NAME),
                "{\"version\":2,\"sst_value_version\":1,\"buckets\":{}}");

        assertThatThrownBy(() -> store.downloadBucket(registeredDelta(registration), B0, dl()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(RowPosPartitionManifest.FILE_NAME)
                .cause()
                .hasMessage("Unsupported position index partition manifest version: 2");
    }

    @Test
    void testNewerSstValuesOfAPartitionManifestAreRejected() throws Exception {
        LakeIndexRegistration registration = writeDelta(stage(LakeIndexRegistration.EMPTY_LAKE));
        write(
                localPath(registration.getManifest())
                        .resolveSibling(RowPosPartitionManifest.FILE_NAME),
                "{\"version\":1,\"sst_value_version\":2,\"buckets\":{}}");

        assertThatThrownBy(() -> store.downloadBucket(registeredDelta(registration), B0, dl()))
                .hasMessageContaining(RowPosPartitionManifest.FILE_NAME)
                .cause()
                .hasMessage("Unsupported position index SST value version: 2");
    }

    @Test
    void testStagedPartOfANewerFormatIsRejected() throws Exception {
        StagedBucketDelta staged = stage(LakeIndexRegistration.EMPTY_LAKE);
        assertThat(staged.getFormatVersion()).isEqualTo(IndexLayout.STAGED_FORMAT_VERSION);
        StagedBucketDelta newer =
                new StagedBucketDelta(
                        staged.getBucket(),
                        staged.getBaseSnapshotId(),
                        staged.getStageId(),
                        2,
                        staged.getSsts(),
                        staged.getFiles(),
                        staged.getRemovedFiles());

        try (IndexDeltaWriter delta = store.newDelta(PositionIndexDeltaBase.EMPTY_LAKE)) {
            assertThatThrownBy(() -> delta.addStagedBucket(newer))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Unsupported staged position index part version: 2");
        }
    }

    // ------------------------------------------------------------------------------------------

    /** Stages a part of B0 with one key in data file {@code f.parquet}. */
    private StagedBucketDelta stage(long baseSnapshotId) throws IOException {
        try (StagedBucketWriter writer = store.stageBucket(B0, baseSnapshotId)) {
            writer.put(bytes("k"), new FilePos(0, 3));
            writer.addFile(0, "f.parquet");
            return writer.finish();
        }
    }

    /** Writes a delta on an empty lake of the staged part. */
    private LakeIndexRegistration writeDelta(StagedBucketDelta staged) throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(PositionIndexDeltaBase.EMPTY_LAKE)) {
            delta.addStagedBucket(staged);
            return delta.finish();
        }
    }

    /** Returns the registered delta of a delta registered as snapshot 100. */
    private static RegisteredIndexDelta registeredDelta(LakeIndexRegistration registration) {
        return new RegisteredIndexDelta(
                registration.getBaseSnapshotId(), 100, registration.getManifest());
    }

    private static Path localPath(String path) {
        return Paths.get(new FsPath(path).toUri().getPath());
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
