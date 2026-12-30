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

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileStatus;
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
import java.nio.file.Files;

/** Utils for reading, writing and deleting the files of a {@link FileSystem}. */
public final class FileSystemUtils {

    private FileSystemUtils() {}

    /**
     * Reads a whole file.
     *
     * @throws FileNotFoundException if the file does not exist
     */
    public static byte[] readBytes(FsPath path) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (FSDataInputStream in = path.getFileSystem().open(path)) {
            IOUtils.copyBytes(in, bytes, false);
        }
        return bytes.toByteArray();
    }

    /**
     * Reads a whole file, or returns null if it does not exist. The file is opened directly instead
     * of checking that it exists first, because on an object store checking a missing path lists
     * its prefix.
     */
    @Nullable
    public static byte[] readBytesIfExists(FsPath path) throws IOException {
        try {
            return readBytes(path);
        } catch (FileNotFoundException e) {
            return null;
        }
    }

    /** Lists a directory, or returns an empty array if it does not exist. */
    public static FileStatus[] listStatusIfExists(FsPath dir) throws IOException {
        FileSystem fs = dir.getFileSystem();
        try {
            FileStatus[] statuses = fs.listStatus(dir);
            if (statuses == null && fs.exists(dir)) {
                throw new IOException("Could not list " + dir + ".");
            }
            return statuses == null ? new FileStatus[0] : statuses;
        } catch (FileNotFoundException e) {
            return new FileStatus[0];
        }
    }

    /** Writes {@code content} to a file. */
    public static void writeBytes(FsPath path, byte[] content, FileSystem.WriteMode mode)
            throws IOException {
        try (FSDataOutputStream out = path.getFileSystem().create(path, mode)) {
            out.write(content);
        }
    }

    /** Copies a local file to {@code target}, overwriting it. */
    public static void copyFromLocal(File source, FsPath target) throws IOException {
        try (InputStream in = Files.newInputStream(source.toPath());
                FSDataOutputStream out =
                        target.getFileSystem().create(target, FileSystem.WriteMode.OVERWRITE)) {
            IOUtils.copyBytes(in, out, false);
        }
    }

    /**
     * Copies a file to the local file {@code target}.
     *
     * @throws FileNotFoundException if the file does not exist
     */
    public static void copyToLocal(FsPath source, File target) throws IOException {
        try (FSDataInputStream in = source.getFileSystem().open(source);
                OutputStream out = Files.newOutputStream(target.toPath())) {
            IOUtils.copyBytes(in, out, false);
        }
    }

    /**
     * Deletes a path, and fails if it still exists afterwards. A path that does not exist is not an
     * error.
     */
    public static void deleteOrThrow(FsPath path, boolean recursive) throws IOException {
        FileSystem fs = path.getFileSystem();
        if (!fs.delete(path, recursive) && fs.exists(path)) {
            throw new IOException("Could not delete " + path + ".");
        }
    }
}
