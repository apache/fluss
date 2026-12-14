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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.metrics.ScannerMetricGroup;
import org.apache.fluss.client.table.scanner.RemoteFileDownloader;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.fs.FsPathAndFileName;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.concurrent.ShutdownableThread;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.concurrent.ThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.utils.FileUtils.deleteDirectoryQuietly;
import static org.apache.fluss.utils.FlussPaths.LOG_FILE_SUFFIX;
import static org.apache.fluss.utils.FlussPaths.remoteLogSegmentDir;
import static org.apache.fluss.utils.FlussPaths.remoteLogSegmentFile;

/** Downloader to read remote log files to local disk. */
@ThreadSafe
@Internal
public class RemoteLogDownloader implements Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(RemoteLogDownloader.class);

    private static final long POLL_TIMEOUT = 5000L;
    private static final long RETRY_BACKOFF_INITIAL_MS = 100L;
    private static final int RETRY_BACKOFF_MULTIPLIER = 2;
    private static final long RETRY_BACKOFF_MAX_MS = 5000L;
    private static final double RETRY_BACKOFF_JITTER = 0.25D;
    private static final ExponentialBackoff RETRY_BACKOFF =
            new ExponentialBackoff(
                    RETRY_BACKOFF_INITIAL_MS,
                    RETRY_BACKOFF_MULTIPLIER,
                    RETRY_BACKOFF_MAX_MS,
                    RETRY_BACKOFF_JITTER);
    private final int maxRetryCount;

    private final Path localLogDir;

    /**
     * A queue to hold the remote log segment files to be fetched. The queue is ordered by the
     * max_timestamp of the remote log segment. So we download the remote log segments from the
     * older to the newer.
     */
    private final PriorityBlockingQueue<RemoteLogDownloadRequest> segmentsToFetch;

    private final BlockingQueue<RemoteLogDownloadRequest> segmentsToRecycle;

    private final Semaphore prefetchSemaphore;

    private final DownloadRemoteLogThread downloadThread;

    private final RemoteFileDownloader remoteFileDownloader;

    private final ScannerMetricGroup scannerMetricGroup;

    private final long pollTimeout;

    private volatile boolean closed = false;

    public RemoteLogDownloader(
            String scannerName,
            Configuration conf,
            RemoteFileDownloader remoteFileDownloader,
            ScannerMetricGroup scannerMetricGroup) {
        // default we give a 5s long interval to avoid frequent loop
        this(scannerName, conf, remoteFileDownloader, scannerMetricGroup, POLL_TIMEOUT);
    }

    @VisibleForTesting
    RemoteLogDownloader(
            String scannerName,
            Configuration conf,
            RemoteFileDownloader remoteFileDownloader,
            ScannerMetricGroup scannerMetricGroup,
            long pollTimeout) {
        this.segmentsToFetch = new PriorityBlockingQueue<>();
        this.segmentsToRecycle = new LinkedBlockingQueue<>();
        this.remoteFileDownloader = remoteFileDownloader;
        this.scannerMetricGroup = scannerMetricGroup;
        this.pollTimeout = pollTimeout;
        this.maxRetryCount = conf.getInt(ConfigOptions.CLIENT_SCANNER_REMOTE_LOG_FETCH_MAX_RETRIES);
        this.prefetchSemaphore =
                new Semaphore(conf.getInt(ConfigOptions.CLIENT_SCANNER_REMOTE_LOG_PREFETCH_NUM));
        // The local tmp dir to store the fetched log segment files,
        // add UUID to avoid conflict between tasks.
        this.localLogDir =
                Paths.get(
                        conf.get(ConfigOptions.CLIENT_IO_TMP_DIR),
                        "remote-logs-" + UUID.randomUUID());
        this.downloadThread = new DownloadRemoteLogThread(scannerName);
    }

    public void start() {
        downloadThread.start();
    }

    /** Requests a remote segment starting at the given batch boundary in bytes. */
    public RemoteLogDownloadFuture requestRemoteLog(
            FsPath logTabletDir, RemoteLogSegment segment, int startPosition) {
        RemoteLogDownloadRequest request =
                new RemoteLogDownloadRequest(segment, logTabletDir, startPosition);
        segmentsToFetch.add(request);
        return new RemoteLogDownloadFuture(
                request.future, () -> recycleRemoteLog(request), () -> discardRemoteLog(request));
    }

    /**
     * Recycle the consumed remote log. The removal of the log file is async in the {@link
     * #downloadThread}.
     */
    private void recycleRemoteLog(RemoteLogDownloadRequest request) {
        segmentsToRecycle.add(request);
        prefetchSemaphore.release();
    }

    private void discardRemoteLog(RemoteLogDownloadRequest request) {
        if (request.future.cancel(false)) {
            segmentsToFetch.remove(request);
        } else if (!request.future.isCompletedExceptionally()) {
            recycleRemoteLog(request);
        }
    }

    /**
     * Fetch a remote log segment file to local. This method will block until there is a log segment
     * to fetch.
     */
    void fetchOnce() throws Exception {
        // blocks until there is capacity (the fetched file is consumed)
        prefetchSemaphore.acquire();

        if (closed) {
            prefetchSemaphore.release();
            return;
        }

        // wait until there is a remote fetch request
        RemoteLogDownloadRequest request = segmentsToFetch.poll(pollTimeout, TimeUnit.MILLISECONDS);
        if (request == null) {
            prefetchSemaphore.release();
            return;
        }
        if (request.future.isCancelled()) {
            prefetchSemaphore.release();
            return;
        }

        downloadRemoteLog(request, maxRetryCount, System.currentTimeMillis());
    }

    private void downloadRemoteLog(
            RemoteLogDownloadRequest request, int retryCount, long startTime) {
        if (closed || request.future.isCancelled()) {
            if (!request.future.isDone()) {
                request.future.cancel(false);
            }
            prefetchSemaphore.release();
            if (closed) {
                deleteDirectoryQuietly(localLogDir.toFile());
            }
            return;
        }
        try {
            // 1. cleanup the finished logs first to free up disk space
            cleanupRemoteLogs();

            // 2. do the actual download work
            FsPathAndFileName fsPathAndFileName = request.getFsPathAndFileName();
            scannerMetricGroup.remoteFetchRequestCount().inc();

            // download the remote file to local
            CompletableFuture<Long> completableFuture =
                    remoteFileDownloader.downloadFileAsync(
                            fsPathAndFileName, localLogDir, request.startPosition);
            completableFuture.whenComplete(
                    (bytes, throwable) -> {
                        if (closed) {
                            LOG.warn(
                                    "RemoteLogDownloader closed when remote log segment file {} for table bucket {}.",
                                    fsPathAndFileName.getFileName(),
                                    request.getTableBucket());
                            // In-flight download completed after close. Cancel the
                            // external future so consumers blocked on .get() are
                            // unblocked, release the semaphore (no consumer will
                            // recycle) and clean up any orphan files/dirs the
                            // download may have recreated via Files.createDirectories
                            // — even on failure, since the directory may already have
                            // been re-created before the error occurred.
                            request.future.cancel(false);
                            prefetchSemaphore.release();
                            deleteDirectoryQuietly(localLogDir.toFile());
                            return;
                        }
                        if (request.future.isCancelled()) {
                            prefetchSemaphore.release();
                            if (throwable == null) {
                                cleanupFinishedRemoteLog(request);
                            }
                            return;
                        }
                        if (throwable != null) {
                            handleFetchException(request, throwable, retryCount, startTime);
                        } else {
                            LOG.info(
                                    "Successfully downloaded remote log segment file {} to local for "
                                            + "table bucket {} cost {} ms.",
                                    fsPathAndFileName.getFileName(),
                                    request.getTableBucket(),
                                    System.currentTimeMillis() - startTime);
                            File localFile =
                                    new File(localLogDir.toFile(), fsPathAndFileName.getFileName());
                            scannerMetricGroup.remoteFetchBytes().inc(bytes);
                            if (!request.future.complete(localFile)) {
                                prefetchSemaphore.release();
                                cleanupFinishedRemoteLog(request);
                            }
                        }
                    });
        } catch (Throwable t) {
            if (closed || request.future.isCancelled()) {
                if (!request.future.isDone()) {
                    request.future.cancel(false);
                }
                prefetchSemaphore.release();
                if (closed) {
                    deleteDirectoryQuietly(localLogDir.toFile());
                }
            } else {
                handleFetchException(request, t, retryCount, startTime);
            }
        }
    }

    private void handleFetchException(
            RemoteLogDownloadRequest request, Throwable throwable, int retryCount, long startTime) {
        if (closed || request.future.isCancelled()) {
            if (!request.future.isDone()) {
                request.future.cancel(false);
            }
            prefetchSemaphore.release();
            if (closed) {
                deleteDirectoryQuietly(localLogDir.toFile());
            }
            return;
        }

        LOG.error(
                "Failed to download remote log segment file {} for table bucket {}.",
                request.getFsPathAndFileName().getFileName(),
                request.getTableBucket(),
                ExceptionUtils.stripExecutionException(throwable));
        scannerMetricGroup.remoteFetchErrorCount().inc();
        if (retryCount >= 1) {
            long backoffMs = RETRY_BACKOFF.backoff(maxRetryCount - retryCount);
            LOG.warn(
                    "Retrying download of remote log segment file {} for table bucket {} "
                            + "in {} ms (retry {}/{}).",
                    request.getFsPathAndFileName().getFileName(),
                    request.getTableBucket(),
                    backoffMs,
                    maxRetryCount - retryCount + 1,
                    maxRetryCount);
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                prefetchSemaphore.release();
                request.future.completeExceptionally(
                        new IOException(
                                "Interrupted while retrying download of remote log segment file "
                                        + request.getFsPathAndFileName().getFileName(),
                                e));
                return;
            }
            downloadRemoteLog(request, retryCount - 1, startTime);
        } else {
            prefetchSemaphore.release();
            request.future.completeExceptionally(
                    new IOException(
                            String.format(
                                    "Failed to download remote log segment file %s, retry count %d",
                                    request.getFsPathAndFileName().getFileName(), maxRetryCount),
                            throwable));
        }
    }

    private void cleanupRemoteLogs() {
        RemoteLogDownloadRequest request;
        while ((request = segmentsToRecycle.poll()) != null) {
            cleanupFinishedRemoteLog(request);
        }
    }

    private void cleanupFinishedRemoteLog(RemoteLogDownloadRequest request) {
        try {
            Path logFile =
                    localLogDir.resolve(
                            getLocalFileNameOfRemoteSegment(
                                    request.segment, request.startPosition));
            Files.deleteIfExists(logFile);
            LOG.info(
                    "Consumed and deleted the fetched log segment file {} for bucket {}.",
                    logFile.getFileName(),
                    request.getTableBucket());
        } catch (IOException e) {
            LOG.warn("Failed to delete the local fetch segment file {}.", localLogDir, e);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        // Drain pending requests and cancel their futures to unblock waiting consumers.
        drainAndCancelRequests();
        try {
            downloadThread.shutdown();
        } catch (InterruptedException e) {
            // ignore
        }
        // In-flight downloads on the shared pool may still finish and recreate
        // localLogDir; the whenComplete callback will re-delete when it sees closed.
        deleteDirectoryQuietly(localLogDir.toFile());
    }

    /** Drains all pending requests and cancels their futures. */
    private void drainAndCancelRequests() {
        RemoteLogDownloadRequest request;
        while ((request = segmentsToFetch.poll()) != null) {
            request.future.cancel(false);
        }
    }

    @VisibleForTesting
    Semaphore getPrefetchSemaphore() {
        return prefetchSemaphore;
    }

    @VisibleForTesting
    Path getLocalLogDir() {
        return localLogDir;
    }

    @VisibleForTesting
    int getSizeOfSegmentsToFetch() {
        return segmentsToFetch.size();
    }

    protected static FsPathAndFileName getFsPathAndFileName(
            FsPath remoteLogTabletDir, RemoteLogSegment segment, int startPosition) {
        FsPath remotePath =
                remoteLogSegmentFile(
                        remoteLogSegmentDir(remoteLogTabletDir, segment.remoteLogSegmentId()),
                        segment.remoteLogStartOffset());
        return new FsPathAndFileName(
                remotePath, getLocalFileNameOfRemoteSegment(segment, startPosition));
    }

    /** A resubscription can fetch a different suffix of the same segment before cleanup. */
    private static String getLocalFileNameOfRemoteSegment(
            RemoteLogSegment segment, int startPosition) {
        return segment.remoteLogSegmentId()
                + "_"
                + FlussPaths.filenamePrefixFromOffset(segment.remoteLogStartOffset())
                + (startPosition == 0 ? "" : "_" + startPosition)
                + LOG_FILE_SUFFIX;
    }

    /**
     * Thread to download remote log files to local. The thread will keep fetching remote log files
     * until it is interrupted.
     */
    private class DownloadRemoteLogThread extends ShutdownableThread {
        public DownloadRemoteLogThread(String scannerName) {
            super(String.format("DownloadRemoteLog-[%s]", scannerName), true);
        }

        @Override
        public void doWork() throws Exception {
            fetchOnce();
            cleanupRemoteLogs();
        }
    }

    /** Represents a request to download a remote log segment file to local. */
    static class RemoteLogDownloadRequest implements Comparable<RemoteLogDownloadRequest> {
        final RemoteLogSegment segment;
        final FsPath remoteLogTabletDir;
        final int startPosition;
        final CompletableFuture<File> future = new CompletableFuture<>();

        public RemoteLogDownloadRequest(
                RemoteLogSegment segment, FsPath remoteLogTabletDir, int startPosition) {
            this.segment = segment;
            this.remoteLogTabletDir = remoteLogTabletDir;
            this.startPosition = startPosition;
        }

        public FsPathAndFileName getFsPathAndFileName() {
            return RemoteLogDownloader.getFsPathAndFileName(
                    remoteLogTabletDir, segment, startPosition);
        }

        public TableBucket getTableBucket() {
            return segment.tableBucket();
        }

        @Override
        public int compareTo(RemoteLogDownloadRequest o) {
            if (segment.tableBucket().equals(o.segment.tableBucket())) {
                // strictly download in the offset order if they belong to the same bucket
                return Long.compare(
                        segment.remoteLogStartOffset(), o.segment.remoteLogStartOffset());
            } else {
                // download segment from old to new across buckets
                return Long.compare(segment.maxTimestamp(), o.segment.maxTimestamp());
            }
        }
    }
}
