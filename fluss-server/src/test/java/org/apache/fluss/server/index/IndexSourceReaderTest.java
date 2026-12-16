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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.server.kv.RemoteLogFetcher;
import org.apache.fluss.utils.IOUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;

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
    void testOverflowHandoff() throws Exception {
        LogRecordBatch first = batch(0), second = batch(2), local = batch(4);
        try (IndexSourceReader reader =
                remote(Arrays.asList(first, second), () -> 4, () -> {}, local)) {
            assertThat(reader.read(0, 6, first.sizeInBytes() + 1).get().batches())
                    .containsExactly(first);
            assertThat(reader.read(2, 6, 4096).get().batches()).containsExactly(second, local);
            assertThat(fetches).isOne();
        }
    }

    @Test
    void testHandoffAdvancesDuringFetch() throws Exception {
        AtomicInteger start = new AtomicInteger(2);
        try (IndexSourceReader reader =
                remote(singletonList(batch(0)), start::get, () -> start.set(4), null)) {

            IndexSourceReader.ReadResult result = reader.read(0, 6, 4096).get();
            assertThat(result.nextOffset()).isEqualTo(2);
            assertThat(result.hasMoreInRange()).isTrue();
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
        return remote(batches, () -> 2, close, null);
    }

    private IndexSourceReader remote(
            Iterable<LogRecordBatch> batches,
            LongSupplier start,
            Runnable close,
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
                Runnable::run,
                sessions);
    }
}
