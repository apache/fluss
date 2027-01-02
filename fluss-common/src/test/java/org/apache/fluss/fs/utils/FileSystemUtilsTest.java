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

package org.apache.fluss.fs.utils;

import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.TestFileSystem;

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
import static org.assertj.core.api.Assumptions.assumeThat;

/** Tests for {@link FileSystemUtils}. */
class FileSystemUtilsTest {

    @TempDir Path tempDir;

    @Test
    void testMissingFile() throws Exception {
        FsPath gone = path("gone");

        assertThat(FileSystemUtils.readBytesIfExists(gone)).isNull();
        assertThatThrownBy(() -> FileSystemUtils.readBytes(gone))
                .isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(
                        () -> FileSystemUtils.copyToLocal(gone, tempDir.resolve("local").toFile()))
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testNoOverwriteRefusesASecondWrite() throws Exception {
        FsPath file = path("dir/file");
        FileSystemUtils.writeBytes(file, bytes("1"), FileSystem.WriteMode.NO_OVERWRITE);

        assertThatThrownBy(
                        () ->
                                FileSystemUtils.writeBytes(
                                        file, bytes("2"), FileSystem.WriteMode.NO_OVERWRITE))
                .isInstanceOf(IOException.class);
        FileSystemUtils.writeBytes(file, bytes("3"), FileSystem.WriteMode.OVERWRITE);
        assertThat(FileSystemUtils.readBytes(file)).isEqualTo(bytes("3"));
        assertThat(FileSystemUtils.readBytesIfExists(file)).isEqualTo(bytes("3"));
    }

    @Test
    void testListStatusIfExists() throws Exception {
        assertThat(FileSystemUtils.listStatusIfExists(path("gone"))).isEmpty();

        File dir = Files.createDirectory(tempDir.resolve("dir")).toFile();
        try {
            assertThat(dir.setReadable(false)).isTrue();
            assumeThat(dir.canRead()).isFalse();

            assertThatThrownBy(() -> FileSystemUtils.listStatusIfExists(path("dir")))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Could not list");
        } finally {
            assertThat(dir.setReadable(true)).isTrue();
        }
    }

    @Test
    void testCopyFromAndToLocal() throws Exception {
        // larger than the copy buffer
        byte[] content = new byte[(1 << 16) + 3];
        new Random(42).nextBytes(content);
        File local = tempDir.resolve("local").toFile();
        Files.write(local.toPath(), content);
        FsPath remote = path("dir/remote");

        FileSystemUtils.copyFromLocal(local, remote);
        File back = tempDir.resolve("back").toFile();
        FileSystemUtils.copyToLocal(remote, back);

        assertThat(Files.readAllBytes(back.toPath())).isEqualTo(content);
        assertThat(FileSystemUtils.readBytes(remote)).isEqualTo(content);
    }

    @Test
    void testFailedCopyFromLocalLeavesNoFile() throws Exception {
        File local = tempDir.resolve("local").toFile();
        Files.write(local.toPath(), bytes("content"));
        FsPath remote =
                new FsPath(TestFileSystem.SCHEME + "://" + tempDir.toAbsolutePath() + "/remote");

        TestFileSystem.failNextCreates(1);
        assertThatThrownBy(() -> FileSystemUtils.copyFromLocal(local, remote))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Injected create failure");
        assertThat(remote.getFileSystem().exists(remote)).isFalse();
    }

    @Test
    void testDeleteOrThrow() throws Exception {
        FsPath file = path("dir/sub/file");
        FileSystemUtils.writeBytes(file, bytes("content"), FileSystem.WriteMode.NO_OVERWRITE);
        FsPath dir = path("dir");

        FileSystemUtils.deleteOrThrow(file, false);
        assertThat(file.getFileSystem().exists(file)).isFalse();
        FileSystemUtils.deleteOrThrow(dir, true);
        assertThat(dir.getFileSystem().exists(dir)).isFalse();
        // a path that does not exist is not an error
        FileSystemUtils.deleteOrThrow(dir, true);
        FileSystemUtils.deleteOrThrow(file, false);
    }

    @Test
    void testDeleteOrThrowOfADirectoryWithFilesNeedsRecursion() throws Exception {
        FsPath file = path("dir/file");
        FileSystemUtils.writeBytes(file, bytes("content"), FileSystem.WriteMode.NO_OVERWRITE);
        FsPath dir = path("dir");

        assertThatThrownBy(() -> FileSystemUtils.deleteOrThrow(dir, false))
                .isInstanceOf(IOException.class);
        assertThat(dir.getFileSystem().exists(dir)).isTrue();
    }

    private FsPath path(String relative) {
        return new FsPath(tempDir.resolve(relative).toUri());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
