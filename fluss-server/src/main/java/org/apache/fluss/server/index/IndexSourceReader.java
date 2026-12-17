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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.server.kv.RemoteLogFetcher;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Reads complete committed batches. The owner serializes reads; close may race a remote read. */
@Internal
@NotThreadSafe
final class IndexSourceReader implements AutoCloseable {
    private final TableBucket bucket;
    private final LongSupplier highWatermark;
    private final LongSupplier localLogStart;
    private final LocalLogSource sourceLog;
    private final Supplier<RemoteLogFetcher> remoteFactory;
    private final Executor remoteExecutor;
    private final RemoteSessions sessions;
    private volatile boolean closed;

    IndexSourceReader(
            LogTablet tablet,
            @Nullable RemoteLogManager manager,
            Executor remoteExecutor,
            RemoteSessions sessions) {
        this(
                tablet.getTableBucket(),
                tablet::getHighWatermark,
                tablet::localLogStartOffset,
                (offset, bytes) ->
                        tablet.read(offset, bytes, FetchIsolation.HIGH_WATERMARK, true)
                                .getRecords()
                                .batches(),
                () -> openRemote(manager, tablet.getTableBucket(), tablet.getLogDir()),
                remoteExecutor,
                sessions);
    }

    IndexSourceReader(
            TableBucket bucket,
            LongSupplier highWatermark,
            LongSupplier localLogStart,
            LocalLogSource sourceLog,
            Supplier<RemoteLogFetcher> remoteFactory,
            Executor remoteExecutor,
            RemoteSessions sessions) {
        this.bucket = bucket;
        this.highWatermark = highWatermark;
        this.localLogStart = localLogStart;
        this.sourceLog = sourceLog;
        this.remoteFactory = remoteFactory;
        this.remoteExecutor = remoteExecutor;
        this.sessions = sessions;
    }

    private static RemoteLogFetcher openRemote(
            @Nullable RemoteLogManager manager, TableBucket bucket, File logDir) {
        checkState(manager != null, "Remote log manager is unavailable for %s", bucket);
        return new RemoteLogFetcher(manager, bucket, logDir, 1, 1);
    }

    /** An active fetch owns its session until iteration finishes. */
    @Override
    public void close() {
        closed = true;
        closeIdleSession();
    }

    long highWatermark() {
        return highWatermark.getAsLong();
    }

    TableBucket tableBucket() {
        return bucket;
    }

    CompletableFuture<ReadResult> read(long nextOffset, long endOffsetLimit, int readTargetBytes) {
        checkArgument(
                nextOffset >= 0 && nextOffset <= endOffsetLimit && readTargetBytes > 0,
                "Invalid WAL bounds");
        checkState(!closed, "Index source reader is closed");
        try {
            long end = Math.min(highWatermark(), endOffsetLimit);
            long handoff = localLogStart.getAsLong();
            ReadResult result = new ReadResult(bucket, nextOffset, end, readTargetBytes);
            if (nextOffset < handoff && nextOffset < end) {
                CompletableFuture<ReadResult> future = new CompletableFuture<>();
                remoteExecutor.execute(() -> readAsync(result, handoff, future));
                return future;
            }
            closeIdleSession();
            if (nextOffset < end) {
                readLocal(result);
            }
            return CompletableFuture.completedFuture(result);
        } catch (IOException | RuntimeException failure) {
            return FutureUtils.completedExceptionally(failure);
        }
    }

    private void readAsync(ReadResult result, long handoff, CompletableFuture<ReadResult> future) {
        try {
            readRemote(result, handoff);
            if (closed) {
                future.cancel(false);
                return;
            }
            if (!result.isByteLimited()
                    && result.hasMoreInRange()
                    && result.nextOffset >= localLogStart.getAsLong()) {
                readLocal(result);
            }
            future.complete(result);
        } catch (Throwable failure) {
            future.completeExceptionally(failure);
            // A demoted source no longer polls its future. Notify the IO thread's handler too.
            ExceptionUtils.rethrowIfFatalErrorOrOOM(ExceptionUtils.stripFutureException(failure));
        }
    }

    private void readLocal(ReadResult result) throws IOException {
        long start = result.nextOffset;
        int bytes = (int) (result.readTargetBytes - result.bytesRead);
        result.collect(sourceLog.read(start, bytes).iterator(), null, result.readEndOffset);
        if (start == result.nextOffset && !result.isByteLimited()) {
            throw result.corruption("Missing local batch at " + start);
        }
    }

    private void readRemote(ReadResult result, long handoff) throws Exception {
        // Acquire on the executor so a queued task never owns a fetcher during shutdown.
        RemoteLogSession session = sessions.take(this);
        if (closed) {
            if (session != null) {
                session.close();
            }
            return;
        }
        if (session != null && !session.canResume(result.nextOffset, handoff)) {
            session.close();
            session = null;
        }
        if (session == null) {
            session = RemoteLogSession.open(remoteFactory.get(), result.nextOffset, handoff);
        }
        boolean keepSession = false;
        try {
            keepSession = session.readInto(result);
        } finally {
            if (keepSession) {
                sessions.release(this, session);
            } else {
                session.close();
            }
        }
    }

    private void closeIdleSession() {
        RemoteLogSession session = sessions.take(this);
        if (session != null) {
            session.close();
        }
    }

    /** Node-wide bound on idle downloads. An active reader owns its fetcher exclusively. */
    static final class RemoteSessions {
        private final int limit;
        private final LinkedHashMap<IndexSourceReader, RemoteLogSession> idle =
                new LinkedHashMap<>();

        RemoteSessions(int limit) {
            this.limit = limit;
        }

        @Nullable
        private synchronized RemoteLogSession take(IndexSourceReader reader) {
            return idle.remove(reader);
        }

        private void release(IndexSourceReader reader, RemoteLogSession session) {
            RemoteLogSession discarded;
            synchronized (this) {
                if (reader.closed) {
                    discarded = session;
                } else {
                    idle.put(reader, session);
                    if (idle.size() <= limit) {
                        return;
                    }
                    discarded = idle.remove(idle.keySet().iterator().next());
                }
            }
            discarded.close();
        }
    }

    @FunctionalInterface
    interface LocalLogSource {
        Iterable<LogRecordBatch> read(long offset, int readTargetBytes) throws IOException;
    }

    private static final class RemoteLogSession implements AutoCloseable {
        private final RemoteLogFetcher fetcher;
        private final Iterator<LogRecordBatch> iterator;
        @Nullable private LogRecordBatch bufferedBatch;
        private long nextOffset;
        private final long handoff;

        private RemoteLogSession(
                RemoteLogFetcher fetcher,
                Iterator<LogRecordBatch> iterator,
                long startOffset,
                long handoff) {
            this.fetcher = fetcher;
            this.iterator = iterator;
            this.nextOffset = startOffset;
            this.handoff = handoff;
        }

        static RemoteLogSession open(RemoteLogFetcher fetcher, long startOffset, long handoff)
                throws Exception {
            try {
                Iterator<LogRecordBatch> iterator = fetcher.fetch(startOffset, handoff).iterator();
                return new RemoteLogSession(fetcher, iterator, startOffset, handoff);
            } catch (Throwable failure) {
                fetcher.close();
                throw failure;
            }
        }

        boolean canResume(long offset, long handoff) {
            return nextOffset == offset && this.handoff == handoff;
        }

        /** Returns whether the next read can continue this download. */
        boolean readInto(ReadResult result) {
            long end = Math.min(handoff, result.readEndOffset);
            bufferedBatch = result.collect(iterator, bufferedBatch, end);
            nextOffset = result.nextOffset;
            if (nextOffset < end) {
                if (!result.isByteLimited()) {
                    throw result.corruption("Missing remote batch at " + nextOffset);
                }
                return true;
            }
            return false;
        }

        @Override
        public void close() {
            fetcher.close();
        }
    }

    static final class ReadResult {
        private final TableBucket bucket;
        private final long readEndOffset;
        private final int readTargetBytes;
        private final List<LogRecordBatch> batches = new ArrayList<>();
        private long nextOffset;
        private long bytesRead;
        private boolean byteLimitReached;

        private ReadResult(
                TableBucket bucket, long nextOffset, long readEndOffset, int readTargetBytes) {
            this.bucket = bucket;
            this.nextOffset = nextOffset;
            this.readEndOffset = readEndOffset;
            this.readTargetBytes = readTargetBytes;
        }

        List<LogRecordBatch> batches() {
            return Collections.unmodifiableList(batches);
        }

        long nextOffset() {
            return nextOffset;
        }

        long bytes() {
            return bytesRead;
        }

        boolean isByteLimited() {
            return byteLimitReached;
        }

        /** A local file slice can end before the collector sees the next complete batch. */
        boolean hasMoreInRange() {
            return nextOffset < readEndOffset;
        }

        private CorruptMessageException corruption(String message) {
            return new CorruptMessageException("Corrupt source WAL for " + bucket + ": " + message);
        }

        @Nullable
        private LogRecordBatch collect(
                Iterator<LogRecordBatch> source,
                @Nullable LogRecordBatch buffered,
                long upperBound) {
            while (buffered != null || source.hasNext()) {
                LogRecordBatch batch = buffered == null ? source.next() : buffered;
                buffered = null;
                if (!batches.isEmpty() && bytesRead + batch.sizeInBytes() > readTargetBytes) {
                    byteLimitReached = true;
                    return batch;
                }
                // For remote FileChannelLogRecordBatch this also materializes bytes on heap
                // before segment rollover or fetcher close deletes the temporary file.
                batch.ensureValid();
                long base = batch.baseLogOffset();
                long end = batch.nextLogOffset();
                int count = batch.getRecordCount();
                if (base != nextOffset
                        || end <= base
                        || end > upperBound
                        || count < 0
                        || end - base != Math.max(1, count)) {
                    throw corruption(
                            String.format(
                                    "Expected complete batch at %d up to %d, got [%d, %d)",
                                    nextOffset, upperBound, base, end));
                }
                batches.add(batch);
                bytesRead += batch.sizeInBytes();
                nextOffset = end;
                byteLimitReached = bytesRead >= readTargetBytes;
                if (byteLimitReached || nextOffset == upperBound) {
                    break;
                }
            }
            return null;
        }
    }
}
