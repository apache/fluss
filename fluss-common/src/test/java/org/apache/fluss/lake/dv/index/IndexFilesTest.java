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

import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;
import org.apache.fluss.utils.FileUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link IndexFiles}. */
class IndexFilesTest {

    @TempDir Path tempDir;

    @Test
    void testMissingFile() throws Exception {
        FsPath gone = path("gone");

        assertThat(IndexFiles.exists(gone)).isFalse();
        assertThat(IndexFiles.readText(gone)).isNull();
        assertThat(IndexFiles.readBytesIfExists(gone)).isNull();
        assertThatThrownBy(() -> IndexFiles.readBytes(gone))
                .isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(() -> IndexFiles.download(gone, tempDir.resolve("local").toFile()))
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testWriteOnceRefusesASecondCreate() throws Exception {
        FsPath started = path("rowPos/10/_STARTED");
        IndexFiles.writeBytes(started, bytes("1"), FileSystem.WriteMode.NO_OVERWRITE);

        assertThatThrownBy(
                        () ->
                                IndexFiles.writeBytes(
                                        started, bytes("2"), FileSystem.WriteMode.NO_OVERWRITE))
                .isInstanceOf(IOException.class);
        assertThat(IndexFiles.readText(started)).isEqualTo("1");
    }

    @Test
    void testUploadAndDownloadRoundTrip() throws Exception {
        // larger than the copy buffer
        byte[] content = new byte[(1 << 16) + 3];
        new Random(42).nextBytes(content);
        File local = tempDir.resolve("local.sst").toFile();
        Files.write(local.toPath(), content);
        FsPath remote = path("rowPos/10/0/sst_0.sst");

        IndexFiles.upload(local, remote);
        File back = tempDir.resolve("back.sst").toFile();
        IndexFiles.download(remote, back);

        assertThat(Files.readAllBytes(back.toPath())).isEqualTo(content);
        assertThat(IndexFiles.readBytes(remote)).isEqualTo(content);
    }

    @Test
    void testFailedUploadLeavesNoFile() throws Exception {
        File local = tempDir.resolve("local.sst").toFile();
        Files.write(local.toPath(), bytes("sst"));
        FsPath remote =
                new FsPath(
                        TestFileSystem.SCHEME
                                + "://"
                                + tempDir.toAbsolutePath()
                                + "/rowPos/10/0/sst_0.sst");

        TestFileSystem.failNextCreates(1);
        assertThatThrownBy(() -> IndexFiles.upload(local, remote))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Injected create failure");
        assertThat(IndexFiles.exists(remote)).isFalse();
    }

    @Test
    void testCreateTempDirectory() throws Exception {
        File parent = tempDir.resolve("tmp/nested").toFile();
        File dir = IndexFiles.createTempDirectory(parent, "fluss-pkidx-");
        assertThat(dir).isDirectory().hasParent(parent);
        assertThat(dir.getName()).startsWith("fluss-pkidx-");

        File inJvmTmp = IndexFiles.createTempDirectory(null, "fluss-pkidx-");
        try {
            assertThat(inJvmTmp).isDirectory();
        } finally {
            FileUtils.deleteDirectoryQuietly(inJvmTmp);
        }
    }

    @Test
    void testDeleteOrThrow() throws Exception {
        FsPath sst = path("rowPos/10/0/sst_0.sst");
        IndexFiles.writeBytes(sst, bytes("sst"));
        FsPath dir = path("rowPos/10");

        IndexFiles.deleteOrThrow(sst, false);
        assertThat(IndexFiles.exists(sst)).isFalse();
        IndexFiles.deleteOrThrow(dir, true);
        assertThat(IndexFiles.exists(dir)).isFalse();
        // a path that does not exist is not an error
        IndexFiles.deleteOrThrow(dir, true);
        IndexFiles.deleteOrThrow(sst, false);
    }

    private FsPath path(String relative) {
        return new FsPath(tempDir.resolve(relative).toUri());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
