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

import org.apache.fluss.exception.FetchException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.exception.WakeupException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link LogFetchBuffer}. */
public class LogFetchBufferTest {

    private final TableBucket tableBucket1 = new TableBucket(1, 0);
    private final TableBucket tableBucket2 = new TableBucket(1, 1);
    private final TableBucket tableBucket3 = new TableBucket(1, 2);
    private LogScannerStatus logScannerStatus;
    private LogRecordReadContext readContext;

    @BeforeEach
    void setup() {
        Map<TableBucket, Long> scanBuckets = new HashMap<>();
        scanBuckets.put(tableBucket1, 0L);
        scanBuckets.put(tableBucket2, 0L);
        scanBuckets.put(tableBucket3, 0L);
        logScannerStatus = new LogScannerStatus();
        logScannerStatus.assignScanBuckets(scanBuckets);
        readContext =
                LogRecordReadContext.createArrowReadContext(
                        DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
    }

    @AfterEach
    void afterEach() {
        if (readContext != null) {
            readContext.close();
            readContext = null;
        }
    }

    @Test
    void testBasicPeekAndPoll() throws Exception {
        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            CompletedFetch completedFetch = makeCompletedFetch(tableBucket1);
            assertThat(logFetchBuffer.isEmpty()).isTrue();
            logFetchBuffer.add(completedFetch);
            assertThat(logFetchBuffer.isEmpty()).isFalse();
            assertThat(logFetchBuffer.peek()).isNotNull();
            assertThat(logFetchBuffer.peek()).isEqualTo(completedFetch);
            assertThat(logFetchBuffer.poll()).isEqualTo(completedFetch);
            assertThat(logFetchBuffer.peek()).isNull();
        }
    }

    @Test
    void testCloseClearsData() throws Exception {
        LogFetchBuffer logFetchBuffer = null;
        try {
            logFetchBuffer = new LogFetchBuffer();
            assertThat(logFetchBuffer.nextInLineFetch()).isNull();
            assertThat(logFetchBuffer.isEmpty()).isTrue();

            logFetchBuffer.add(makeCompletedFetch(tableBucket1));
            assertThat(logFetchBuffer.isEmpty()).isFalse();

            logFetchBuffer.setNextInLineFetch(makeCompletedFetch(tableBucket1));
            assertThat(logFetchBuffer.nextInLineFetch()).isNotNull();
        } finally {
            if (logFetchBuffer != null) {
                logFetchBuffer.close();
            }
        }

        assertThat(logFetchBuffer.nextInLineFetch()).isNull();
        assertThat(logFetchBuffer.isEmpty()).isTrue();
    }

    @Test
    void testBufferedBuckets() throws Exception {
        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            logFetchBuffer.setNextInLineFetch(makeCompletedFetch(tableBucket1));
            logFetchBuffer.add(makeCompletedFetch(tableBucket2));
            logFetchBuffer.add(makeCompletedFetch(tableBucket3));
            assertThat(logFetchBuffer.bufferedBuckets())
                    .containsExactlyInAnyOrder(tableBucket1, tableBucket2, tableBucket3);

            logFetchBuffer.setNextInLineFetch(null);
            assertThat(logFetchBuffer.bufferedBuckets())
                    .containsExactlyInAnyOrder(tableBucket2, tableBucket3);

            logFetchBuffer.poll();
            assertThat(logFetchBuffer.bufferedBuckets()).containsExactlyInAnyOrder(tableBucket3);

            logFetchBuffer.poll();
            assertThat(logFetchBuffer.bufferedBuckets()).isEmpty();
        }
    }

    @Test
    void testAddAllAndRetainAll() throws Exception {
        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            logFetchBuffer.setNextInLineFetch(makeCompletedFetch(tableBucket1));
            logFetchBuffer.addAll(
                    Arrays.asList(
                            makeCompletedFetch(tableBucket2), makeCompletedFetch(tableBucket3)));
            logFetchBuffer.pend(makePendingFetch(tableBucket1));
            logFetchBuffer.pend(makePendingFetch(tableBucket2));
            logFetchBuffer.pend(makePendingFetch(tableBucket3));

            assertThat(logFetchBuffer.bufferedBuckets())
                    .containsExactlyInAnyOrder(tableBucket1, tableBucket2, tableBucket3);
            assertThat(logFetchBuffer.pendedBuckets())
                    .containsExactlyInAnyOrder(tableBucket1, tableBucket2, tableBucket3);

            logFetchBuffer.retainAll(new HashSet<>(Arrays.asList(tableBucket2, tableBucket3)));
            assertThat(logFetchBuffer.bufferedBuckets())
                    .containsExactlyInAnyOrder(tableBucket2, tableBucket3);
            assertThat(logFetchBuffer.pendedBuckets())
                    .containsExactlyInAnyOrder(tableBucket2, tableBucket3);

            logFetchBuffer.retainAll(Collections.singleton(tableBucket3));
            assertThat(logFetchBuffer.bufferedBuckets()).containsExactlyInAnyOrder(tableBucket3);
            assertThat(logFetchBuffer.pendedBuckets()).containsExactlyInAnyOrder(tableBucket3);

            logFetchBuffer.retainAll(Collections.emptySet());
            assertThat(logFetchBuffer.bufferedBuckets()).isEmpty();
            assertThat(logFetchBuffer.pendedBuckets()).isEmpty();
        }
    }

    @Test
    void testRetainAllDiscardsRemovedPendingFetches() throws Exception {
        AtomicBoolean discarded = new AtomicBoolean(false);
        PendingFetch pendingFetch =
                new PendingFetch() {
                    @Override
                    public TableBucket tableBucket() {
                        return tableBucket1;
                    }

                    @Override
                    public boolean isCompleted() {
                        return false;
                    }

                    @Override
                    public CompletedFetch toCompletedFetch() {
                        throw new AssertionError("Pending fetch should be discarded.");
                    }

                    @Override
                    public void discard() {
                        discarded.set(true);
                    }
                };

        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            logFetchBuffer.pend(pendingFetch);
            logFetchBuffer.retainAll(Collections.emptySet());

            assertThat(discarded).isTrue();
            assertThat(logFetchBuffer.pendedBuckets()).isEmpty();
        }
    }

    @Test
    void testResetCompletingBeforeWaitWakesPollOnce() throws Exception {
        try (LogFetchBuffer buffer = new LogFetchBuffer()) {
            buffer.signalOffsetReset();
            assertThat(buffer.isEmpty()).isTrue();
            assertThat(buffer.awaitNotEmpty(System.nanoTime())).isTrue();
            assertThat(buffer.awaitNotEmpty(System.nanoTime())).isFalse();
        }
    }

    @Test
    void testRebalanceSignalResumesBlockedPollAndPreservesUserWakeup() throws Exception {
        try (LogFetchBuffer buffer = new LogFetchBuffer()) {
            FutureTask<Boolean> result =
                    new FutureTask<>(() -> await(buffer, Duration.ofMinutes(1)));
            Thread poller = new Thread(result, "blocked-scanner-poll");
            poller.start();
            try {
                waitUntil(
                        () -> poller.getState() == Thread.State.TIMED_WAITING,
                        Duration.ofSeconds(10),
                        "Poll did not block on the empty fetch buffer");
                buffer.signalRebalance();
                assertThat(result.get(10, TimeUnit.SECONDS)).isTrue();
                assertThat(buffer.isEmpty()).isTrue();
                assertThat(buffer.awaitNotEmpty(System.nanoTime())).isFalse();

                // A rebalance arriving between draining events and waiting must also wake poll.
                buffer.signalRebalance();
                assertThat(buffer.awaitNotEmpty(System.nanoTime())).isTrue();
                buffer.wakeup();
                assertThatThrownBy(() -> buffer.awaitNotEmpty(System.nanoTime()))
                        .isInstanceOf(WakeupException.class);
            } finally {
                result.cancel(true);
            }
        }
    }

    @Test
    void testWakeup() throws Exception {
        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            AtomicReference<Exception> exception = new AtomicReference<>();
            final Thread waitingThread =
                    new Thread(
                            () -> {
                                try {
                                    logFetchBuffer.awaitNotEmpty(
                                            System.nanoTime() + Duration.ofMinutes(1).toNanos());
                                } catch (Exception e) {
                                    exception.set(e);
                                }
                            });
            waitingThread.start();
            logFetchBuffer.wakeup();
            waitingThread.join(Duration.ofSeconds(30).toMillis());
            assertThat(waitingThread.isAlive()).isFalse();
            assertThat(exception.get()).isInstanceOf(WakeupException.class);
        }
    }

    @Test
    void testPendFetches() throws Exception {
        ExecutorService service = Executors.newSingleThreadExecutor();

        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            Callable<Boolean> await =
                    () ->
                            logFetchBuffer.awaitNotEmpty(
                                    System.nanoTime() + Duration.ofMinutes(1).toNanos());

            assertThat(logFetchBuffer.isEmpty()).isTrue();
            AtomicBoolean completed1 = new AtomicBoolean(false);
            PendingFetch pending1 = makePendingFetch(tableBucket1, completed1);
            logFetchBuffer.pend(pending1);
            // pending fetches are not counted as completed fetches.
            assertThat(logFetchBuffer.isEmpty()).isTrue();

            // tableBucket3 competed fetch will not be pended
            logFetchBuffer.add(makeCompletedFetch(tableBucket3));
            assertThat(logFetchBuffer.isEmpty()).isFalse();
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket3);
            // tableBucket1 competed fetches will be pended
            logFetchBuffer.add(makeCompletedFetch(tableBucket1));
            assertThat(logFetchBuffer.isEmpty()).isTrue();

            AtomicBoolean completed2 = new AtomicBoolean(false);
            PendingFetch pending2 = makePendingFetch(tableBucket2, completed2);
            PendingFetch pending3 = makePendingFetch(tableBucket3);
            PendingFetch pending4 = makePendingFetch(tableBucket3);
            logFetchBuffer.pend(pending2);
            logFetchBuffer.pend(pending3);
            logFetchBuffer.pend(pending4);

            Future<Boolean> signal =
                    service.submit(() -> await(logFetchBuffer, Duration.ofSeconds(1)));
            logFetchBuffer.tryComplete(pending1, null);
            // nothing happen, as pending1 is not completed
            assertThat(logFetchBuffer.isEmpty()).isTrue();
            // no condition signal
            assertThat(signal.get()).isFalse();

            signal = service.submit(() -> await(logFetchBuffer, Duration.ofMinutes(1)));
            completed1.set(true);
            logFetchBuffer.tryComplete(pending1, null);
            assertThat(signal.get()).isTrue();
            assertThat(logFetchBuffer.isEmpty()).isFalse();
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket1);
            // the buffered complected fetch will be available now
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket1);
            assertThat(logFetchBuffer.isEmpty()).isTrue();

            signal = service.submit(() -> await(logFetchBuffer, Duration.ofMinutes(1)));
            completed2.set(true);
            logFetchBuffer.tryComplete(pending2, null);
            assertThat(signal.get()).isTrue();
            assertThat(logFetchBuffer.isEmpty()).isFalse();
            logFetchBuffer.tryComplete(pending3, null);
            logFetchBuffer.tryComplete(pending4, null);
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket2);
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket3);
            assertThat(logFetchBuffer.poll().tableBucket).isEqualTo(tableBucket3);
            assertThat(logFetchBuffer.isEmpty()).isTrue();
        }
    }

    @Test
    void testRevocationDiscardsRemoteFailuresForRemovedBuckets() throws Exception {
        try (LogFetchBuffer buffer = new LogFetchBuffer()) {
            PendingFetch previous = makePendingFetch(tableBucket1, new AtomicBoolean());
            buffer.pend(previous);
            buffer.tryComplete(previous, new IOException("failed before revocation"));
            buffer.retainAll(Collections.singleton(tableBucket2));
            buffer.pend(makePendingFetch(tableBucket1, new AtomicBoolean()));
            buffer.tryComplete(previous, new IOException("failed after reassignment"));
            assertThat(buffer.peek()).isNull();
        }
    }

    @Test
    void testRevocationPreservesScannerFailure() throws Exception {
        try (LogFetchBuffer buffer = new LogFetchBuffer()) {
            UnsupportedVersionException failure =
                    new UnsupportedVersionException("Unsupported read mode");
            buffer.recordException(failure);
            buffer.retainAll(Collections.emptySet());

            assertThat(buffer.isEmpty()).isFalse();
            assertThatThrownBy(buffer::poll).isInstanceOf(FetchException.class).hasCause(failure);
        }
    }

    @Test
    void testFetchException() throws Exception {
        ExecutorService service = Executors.newSingleThreadExecutor();
        try (LogFetchBuffer logFetchBuffer = new LogFetchBuffer()) {
            AtomicBoolean completed = new AtomicBoolean(false);
            PendingFetch pendingFetch = makePendingFetch(tableBucket1, completed);

            logFetchBuffer.tryComplete(pendingFetch, null);
            assertThat(logFetchBuffer.isEmpty()).isTrue();
            logFetchBuffer.pend(pendingFetch);
            assertThat(logFetchBuffer.isEmpty()).isTrue();

            Future<Boolean> signal =
                    service.submit(() -> await(logFetchBuffer, Duration.ofMinutes(1)));
            completed.set(true);
            logFetchBuffer.tryComplete(pendingFetch, new IOException("Test fetch exception"));
            assertThat(signal.get()).isTrue();
            assertThat(logFetchBuffer.isEmpty()).isFalse();
            assertThatThrownBy(logFetchBuffer::poll)
                    .isExactlyInstanceOf(FetchException.class)
                    .hasMessageContaining("Test fetch exception");
            assertThatThrownBy(logFetchBuffer::peek)
                    .isExactlyInstanceOf(FetchException.class)
                    .hasMessageContaining("Test fetch exception");
        } finally {
            service.shutdownNow();
        }
    }

    private boolean await(LogFetchBuffer buffer, Duration waitTime) throws InterruptedException {
        return buffer.awaitNotEmpty(System.nanoTime() + waitTime.toNanos());
    }

    private DefaultCompletedFetch makeCompletedFetch(TableBucket tableBucket) throws Exception {
        return new DefaultCompletedFetch(
                tableBucket,
                DATA1_TABLE_PATH,
                FetchLogResultForBucket.records(
                        tableBucket, genMemoryLogRecordsByObject(DATA1), 10L, -1L, -1L),
                readContext,
                logScannerStatus,
                true,
                0L,
                null);
    }

    private PendingFetch makePendingFetch(TableBucket tableBucket) throws Exception {
        return new CompletedPendingFetch(makeCompletedFetch(tableBucket));
    }

    private PendingFetch makePendingFetch(TableBucket tableBucket, AtomicBoolean completed)
            throws Exception {
        DefaultCompletedFetch completedFetch = makeCompletedFetch(tableBucket);
        return new PendingFetch() {
            @Override
            public TableBucket tableBucket() {
                return tableBucket;
            }

            @Override
            public boolean isCompleted() {
                return completed.get();
            }

            @Override
            public CompletedFetch toCompletedFetch() {
                return completedFetch;
            }
        };
    }
}
