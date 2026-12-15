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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

/** File helpers of the position index store. */
final class IndexFiles {

    private IndexFiles() {}

    /** Creates a local directory for temporary files, under {@code parent} if it is not null. */
    static File createTempDirectory(@Nullable File parent, String prefix) throws IOException {
        if (parent == null) {
            return Files.createTempDirectory(prefix).toFile();
        }
        Files.createDirectories(parent.toPath());
        return Files.createTempDirectory(parent.toPath(), prefix).toFile();
    }

    static boolean exists(FsPath p) throws IOException {
        return p.getFileSystem().exists(p);
    }

    /**
     * Deletes a path, and fails if it still exists afterwards. A path that does not exist is not an
     * error.
     */
    static void deleteOrThrow(FsPath p, boolean recursive) throws IOException {
        if (!p.getFileSystem().delete(p, recursive) && exists(p)) {
            throw new IOException("Could not delete " + p + ".");
        }
    }

    /**
     * Reads a text file, or returns null if it does not exist. The file is opened directly instead
     * of checking that it exists first, because on an object store checking a missing path lists
     * its prefix.
     */
    @Nullable
    static String readText(FsPath p) throws IOException {
        byte[] bytes = readBytesIfExists(p);
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    /** Reads a file, or returns null if it does not exist; see {@link #readText}. */
    @Nullable
    static byte[] readBytesIfExists(FsPath p) throws IOException {
        try {
            return readBytes(p);
        } catch (FileNotFoundException e) {
            return null;
        }
    }

    static byte[] readBytes(FsPath p) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (FSDataInputStream in = p.getFileSystem().open(p)) {
            IOUtils.copyBytes(in, bos, false);
        }
        return bos.toByteArray();
    }

    static void writeBytes(FsPath path, byte[] content) throws IOException {
        writeBytes(path, content, FileSystem.WriteMode.OVERWRITE);
    }

    static void writeBytes(FsPath path, byte[] content, FileSystem.WriteMode mode)
            throws IOException {
        try (FSDataOutputStream out = path.getFileSystem().create(path, mode)) {
            out.write(content);
        }
    }

    static void upload(File local, FsPath target) throws IOException {
        try (InputStream in = Files.newInputStream(local.toPath());
                FSDataOutputStream out =
                        target.getFileSystem().create(target, FileSystem.WriteMode.OVERWRITE)) {
            IOUtils.copyBytes(in, out, false);
        }
    }

    static void download(FsPath src, File target) throws IOException {
        try (FSDataInputStream in = src.getFileSystem().open(src);
                OutputStream out = Files.newOutputStream(target.toPath())) {
            IOUtils.copyBytes(in, out, false);
        }
    }
}
