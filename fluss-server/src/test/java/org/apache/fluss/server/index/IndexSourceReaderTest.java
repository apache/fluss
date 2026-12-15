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

import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.server.kv.RemoteLogFetcher;
import org.apache.fluss.utils.IOUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.batch;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.localLogReader;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.wal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Complete-batch and local/remote boundary checks. */
class IndexSourceReaderTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);

    private final IndexSourceReader.RemoteSessions sessions =
            new IndexSourceReader.RemoteSessions(1);
    private int fetches;

    @Test
    void testClippedLocalSliceStillHasMore() throws Exception {
        LogRecordBatch first = batch(0);
        List<LogRecordBatch> both = Arrays.asList(first, batch(2));
        int bytes = first.sizeInBytes();
        try (IndexSourceReader reader =
                localLogReader((offset, limit) -> limit > 2 * bytes ? both : both.subList(0, 1))) {
            IndexSourceReader.ReadResult clipped = reader.read(0, 4, bytes + 1).get();
            assertThat(clipped.isByteLimited()).isFalse();
            assertThat(clipped.hasMoreInRange()).isTrue();
            assertThat(clipped.nextOffset()).isEqualTo(2);
            IndexSourceReader.ReadResult overshoot = reader.read(0, 4, 1).get();
            assertThat(overshoot.bytes()).isEqualTo(bytes);
            assertThat(overshoot.isByteLimited()).isTrue();
            assertThat(overshoot.hasMoreInRange()).isTrue();
            IndexSourceReader.ReadResult exhaustedOvershoot = reader.read(0, 2, 1).get();
            assertThat(exhaustedOvershoot.isByteLimited()).isTrue();
            assertThat(exhaustedOvershoot.hasMoreInRange()).isFalse();
            IndexSourceReader.ReadResult full = reader.read(0, 10, 4096).get();
            assertThat(full.nextOffset()).isEqualTo(4);
            assertThat(full.hasMoreInRange()).isFalse();
        }
    }

    @Test
    void testOverflowHandoff() throws Exception {
        LogRecordBatch first = batch(0), second = batch(2), local = batch(4);
        try (IndexSourceReader reader =
                remote(Arrays.asList(first, second), () -> 4, () -> {}, Runnable::run, local)) {
            assertThat(reader.read(0, 6, first.sizeInBytes() + 1).get().batches())
                    .containsExactly(first);
            assertThat(reader.read(2, 6, 4096).get().batches()).containsExactly(second, local);
            assertThat(fetches).isOne();
        }
    }

    @Test
    void testExactLimitDoesNotPrefetch() throws Exception {
        LogRecordBatch first = batch(0), second = batch(2);
        AtomicInteger loaded = new AtomicInteger();
        Iterable<LogRecordBatch> batches =
                () -> Stream.of(first, second).peek(batch -> loaded.incrementAndGet()).iterator();
        try (IndexSourceReader reader = remote(batches, () -> 4, () -> {}, Runnable::run, null)) {
            reader.read(0, 4, first.sizeInBytes()).get();
            assertThat(loaded).hasValue(1);
            assertThat(reader.read(2, 4, 4096).get().batches()).containsExactly(second);
            assertThat(fetches).isOne();
        }
    }

    @Test
    void testOnlyIdleSessionsCanBeEvicted() throws Exception {
        AtomicInteger firstCloses = new AtomicInteger();
        AtomicInteger secondCloses = new AtomicInteger();
        List<LogRecordBatch> log = Arrays.asList(batch(0), batch(2), batch(4));
        try (IndexSourceReader second =
                        remote(log, () -> 6, secondCloses::incrementAndGet, Runnable::run, null);
                IndexSourceReader first =
                        remote(
                                () ->
                                        log.stream()
                                                .peek(
                                                        batch -> {
                                                            if (batch.baseLogOffset() == 2) {
                                                                second.read(0, 6, 1).join();
                                                                assertThat(firstCloses).hasValue(0);
                                                            }
                                                        })
                                                .iterator(),
                                () -> 6,
                                firstCloses::incrementAndGet,
                                Runnable::run,
                                null)) {
            first.read(0, 6, 1).get();
            first.read(2, 6, 1).get();
            assertThat(secondCloses).hasValue(1);
            assertThat(first.read(4, 6, 1).get().nextOffset()).isEqualTo(6);
            assertThat(fetches).isEqualTo(2);
        }
        assertThat(firstCloses).hasValue(1);
        assertThat(secondCloses).hasValue(1);
    }

    @Test
    void testLocalReadClosesIdleSession() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        try (IndexSourceReader reader =
                remote(
                        singletonList(batch(0)),
                        () -> 4,
                        closes::incrementAndGet,
                        Runnable::run,
                        batch(4))) {
            reader.read(0, 6, 1).get();
            assertThat(closes).hasValue(0);
            reader.read(4, 6, 4096).get();
            assertThat(closes).hasValue(1);
        }
    }

    @Test
    void testHandoffAdvancesDuringFetch() throws Exception {
        AtomicInteger start = new AtomicInteger(2);
        try (IndexSourceReader reader =
                remote(
                        singletonList(batch(0)),
                        start::get,
                        () -> start.set(4),
                        Runnable::run,
                        null)) {
            IndexSourceReader.ReadResult result = reader.read(0, 6, 4096).get();
            assertThat(result.nextOffset()).isEqualTo(2);
            assertThat(result.hasMoreInRange()).isTrue();
        }
    }

    @Test
    void testCloseDuringFetch() throws Exception {
        CompletableFuture<Void> entered = new CompletableFuture<>();
        AtomicInteger closes = new AtomicInteger();
        LogRecordBatch first = batch(0);
        Iterable<LogRecordBatch> batches =
                () -> {
                    entered.complete(null);
                    return singletonList(first).iterator();
                };
        try (IndexSourceReader reader =
                remote(
                        batches,
                        () -> 4,
                        closes::incrementAndGet,
                        CompletableFuture::runAsync,
                        null)) {
            entered.thenRun(reader::close);
            CompletableFuture<?> read = reader.read(0, 4, 1);
            assertThatThrownBy(() -> read.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(CancellationException.class);
            assertThat(closes).hasValue(1);
            assertThatThrownBy(() -> reader.read(0, 4, 1))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testMissingRemoteBatch() {
        try (IndexSourceReader reader = remote(Collections.emptyList(), () -> {})) {
            assertThatThrownBy(() -> reader.read(0, 2, 4096).join())
                    .hasCauseInstanceOf(CorruptMessageException.class);
        }
    }

    @Test
    void testLateRemoteFatalErrorReachesIoExecutor() throws Exception {
        CompletableFuture<Runnable> submitted = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        InternalError fatal = new InternalError("test");
        try (IndexSourceReader reader =
                remote(
                        () -> {
                            entered.complete(null);
                            throw new java.util.concurrent.CompletionException(fatal);
                        },
                        () -> 2,
                        () -> {},
                        submitted::complete,
                        null)) {
            entered.thenRun(reader::close);
            CompletableFuture<?> read = reader.read(0, 2, 1);
            assertThatThrownBy(submitted.get(5, TimeUnit.SECONDS)::run).isSameAs(fatal);
            assertThat(read).isCompletedExceptionally();
        }
    }

    @Test
    void testRejectedFetch() {
        Executor rejecting =
                task -> {
                    throw new RejectedExecutionException();
                };
        try (IndexSourceReader reader =
                remote(Collections.emptyList(), () -> 2, () -> {}, rejecting, null)) {
            assertThatThrownBy(() -> reader.read(0, 2, 4096).join())
                    .hasCauseInstanceOf(RejectedExecutionException.class);
        }
    }

    @Test
    void testEmptyBatchConsumesOneOffset() throws Exception {
        MemoryLogRecords empty = wal(0);
        try (IndexSourceReader reader = localLogReader((offset, limit) -> empty.batches())) {
            IndexSourceReader.ReadResult result = reader.read(0, 1, 4096).get();
            assertThat(result.batches())
                    .extracting(LogRecordBatch::getRecordCount)
                    .containsExactly(0);
            assertThat(result.nextOffset()).isOne();
        }
    }

    @Test
    void testMissingRemoteManager() {
        assertThatThrownBy(() -> IndexSourceReader.openRemote(null, SOURCE, new File(".")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Remote log manager is unavailable for " + SOURCE);
    }

    @Test
    void testGapsAndSplitBatches() throws Exception {
        List<LogRecordBatch> gap = Arrays.asList(batch(0), batch(3));
        try (IndexSourceReader reader =
                localLogReader((offset, limit) -> offset == 2 ? Collections.emptyList() : gap)) {
            for (long[] bounds : new long[][] {{0, 1}, {1, 2}, {2, 4}, {0, 4}}) {
                assertThatThrownBy(() -> reader.read(bounds[0], bounds[1], 4096).join())
                        .hasCauseInstanceOf(CorruptMessageException.class);
            }
        }
    }

    @Test
    void testBitFlippedWal() throws Exception {
        MemoryLogRecords records = wal(0, 1, 2);
        int last = records.getPosition() + records.sizeInBytes() - 1;
        records.getMemorySegment().put(last, (byte) (records.getMemorySegment().get(last) ^ 1));
        try (IndexSourceReader reader = localLogReader((offset, limit) -> records.batches())) {
            assertThatThrownBy(() -> reader.read(0, 2, 4096).join())
                    .hasCauseInstanceOf(CorruptMessageException.class);
        }
        try (IndexSourceReader reader = remote(records.batches(), () -> {})) {
            assertThatThrownBy(() -> reader.read(0, 2, 4096).join())
                    .hasCauseInstanceOf(CorruptMessageException.class);
        }
    }

    @Test
    void testLocalIoFailuresRetainCause() {
        IOException io = new IOException("WAL read");
        FlussRuntimeException wrapped = new FlussRuntimeException(io);
        try (IndexSourceReader reader =
                localLogReader(
                        (offset, limit) -> {
                            if (offset == 0) {
                                throw io;
                            }
                            throw wrapped;
                        })) {
            assertThatThrownBy(() -> reader.read(0, 2, 4096).join()).hasCause(io);
            assertThatThrownBy(() -> reader.read(1, 2, 4096).join()).hasCause(wrapped);
        }
    }

    @Test
    void testRemoteBatchSurvivesFileClose(@TempDir File dir) throws Exception {
        FileLogRecords file = FileLogRecords.open(new File(dir, "segment.log"));
        file.append(wal(0, 7));
        try (IndexSourceReader reader = remote(file.batches(), () -> IOUtils.closeQuietly(file))) {
            LogRecordBatch batch = reader.read(0, 1, 4096).get().batches().get(0);
            assertThat(file.channel().isOpen()).isFalse();
            batch.ensureValid();
        }
    }

    private IndexSourceReader remote(Iterable<LogRecordBatch> batches, Runnable close) {
        return remote(batches, () -> 2, close, Runnable::run, null);
    }

    private IndexSourceReader remote(
            Iterable<LogRecordBatch> batches,
            LongSupplier start,
            Runnable close,
            Executor executor,
            LogRecordBatch local) {
        return new IndexSourceReader(
                SOURCE,
                () -> 6,
                start,
                (offset, limit) -> singletonList(requireNonNull(local)),
                () ->
                        new RemoteLogFetcher(null, SOURCE, new File("."), 1, 1) {
                            @Override
                            public Iterable<LogRecordBatch> fetch(long offset, long end) {
                                fetches++;
                                return batches;
                            }

                            @Override
                            public void close() {
                                super.close();
                                close.run();
                            }
                        },
                executor,
                sessions);
    }
}
