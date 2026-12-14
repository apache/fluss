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

package org.apache.fluss.client.table.scanner;

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.FsPathAndFileName;
import org.apache.fluss.fs.utils.FileDownloadSpec;
import org.apache.fluss.fs.utils.FileDownloadUtils;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The downloader that has a IO thread pool to download the remote files (like kv snapshots files,
 * log segment files).
 */
public class RemoteFileDownloader implements Closeable {

    protected final ExecutorService downloadThreadPool;

    public RemoteFileDownloader(int threadNum) {
        downloadThreadPool =
                Executors.newFixedThreadPool(
                        threadNum,
                        new ExecutorThreadFactory(
                                "fluss-client-remote-file-downloader",
                                // use the current classloader of the current thread as the given
                                // classloader of the thread created by the ExecutorThreadFactory
                                // to avoid use weird classloader provided by
                                // CompletableFuture.runAsync of method #initReaderAsynchronously
                                Thread.currentThread().getContextClassLoader()));
    }

    /**
     * Downloads from the given byte position to the end of the remote file asynchronously and
     * returns the number of bytes downloaded.
     */
    public CompletableFuture<Long> downloadFileAsync(
            FsPathAndFileName fsPathAndFileName, Path targetDirectory, long startPosition) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        downloadThreadPool.submit(
                () -> {
                    try {
                        Path targetFilePath =
                                targetDirectory.resolve(fsPathAndFileName.getFileName());
                        FsPath remoteFilePath = fsPathAndFileName.getPath();
                        long downloadBytes =
                                downloadFile(targetFilePath, remoteFilePath, startPosition);
                        future.complete(downloadBytes);
                    } catch (Throwable t) {
                        future.completeExceptionally(t);
                    }
                });
        return future;
    }

    /** Copies the remote file starting at the given byte position and returns the bytes copied. */
    protected long downloadFile(Path targetFilePath, FsPath remoteFilePath, long startPosition)
            throws IOException {
        Path temporaryFile = null;
        try {
            Files.createDirectories(targetFilePath.getParent());
            temporaryFile =
                    Files.createTempFile(targetFilePath.getParent(), ".fluss-download-", ".tmp");

            FileSystem fileSystem = remoteFilePath.getFileSystem();
            long downloadBytes;
            try (FSDataInputStream inputStream = fileSystem.open(remoteFilePath);
                    OutputStream outputStream = Files.newOutputStream(temporaryFile)) {
                if (startPosition > 0) {
                    inputStream.seek(startPosition);
                }
                downloadBytes = IOUtils.copyBytes(inputStream, outputStream, false);
                // Some file systems allow seeking past EOF. An indexed batch must contain data.
                if (startPosition > 0 && downloadBytes == 0) {
                    throw new EOFException(
                            "No data at position " + startPosition + " in " + remoteFilePath);
                }
            }

            FileUtils.atomicMoveWithFallback(temporaryFile, targetFilePath, false);
            return downloadBytes;
        } catch (Exception ex) {
            throw new IOException(ex);
        } finally {
            if (temporaryFile != null) {
                Path fileToDelete = temporaryFile;
                IOUtils.closeQuietly(
                        () -> Files.deleteIfExists(fileToDelete),
                        "temporary download file " + fileToDelete);
            }
        }
    }

    @Override
    public void close() throws IOException {
        downloadThreadPool.shutdownNow();
    }

    public void transferAllToDirectory(
            List<FsPathAndFileName> fsPathAndFileNames,
            Path targetDirectory,
            CloseableRegistry closeableRegistry)
            throws IOException {
        FileDownloadSpec fileDownloadSpec =
                new FileDownloadSpec(fsPathAndFileNames, targetDirectory);
        FileDownloadUtils.transferAllDataToDirectory(
                Collections.singleton(fileDownloadSpec), closeableRegistry, downloadThreadPool);
    }
}
