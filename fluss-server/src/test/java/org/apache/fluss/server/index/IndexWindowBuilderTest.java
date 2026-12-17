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
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.server.index.IndexBufferBudget.BufferFullException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.Collections;

import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createLogRecords;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.localLogReader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks memory ownership when building multiple indexes from the same WAL batch. */
class IndexWindowBuilderTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private final TableInfo main = IndexReplicationTestUtils.table(1);
    private final IndexBufferBudget budget = new IndexBufferBudget(256);

    @Test
    void testRollbackAfterPartialFanout() throws Exception {
        IndexReplicationEncoder sync = encoder(0, 16);
        int moved = 2;
        while (sync.encodeDataEntry(GenericRow.of(1, moved)).targetBucket
                == sync.encodeDataEntry(GenericRow.of(1, 1)).targetBucket) {
            moved++;
        }
        // The second index holds one page when the first requests its second page.
        try (IndexWindowBuilder split = target(sync);
                IndexWindowBuilder single = target(encoder(1, 1))) {
            build(split, single, INSERT, moved);
            assertThat(split.failure).isInstanceOf(BufferFullException.class);
            assertThat(((BufferFullException) split.failure).requiredFreeBytes).isEqualTo(256L);
            assertThat(single.failure).isNull();
            assertThat(single.batches).hasSize(1);
            assertThat(budget.reservedBytes()).isEqualTo(single.batches.get(0).retainedBytes);
        }
        assertThat(budget.reservedBytes()).isZero();
    }

    @ParameterizedTest
    @EnumSource(
            value = ChangeType.class,
            names = {"UPDATE_BEFORE", "UPDATE_AFTER", "APPEND_ONLY"})
    void testMalformedBatchAbortsAllTargets(ChangeType invalid) {
        try (IndexWindowBuilder sync = target(encoder(0, 1));
                IndexWindowBuilder async = target(encoder(1, 1))) {
            assertThatThrownBy(() -> build(sync, async, invalid, 2))
                    .isInstanceOf(CorruptMessageException.class);
            assertThat(budget.reservedBytes()).isZero();
        }
    }

    private IndexReplicationEncoder encoder(int position, int buckets) {
        Schema.Index index = main.getSchema().getIndexes().get(position);
        return new IndexReplicationEncoder(
                index,
                main,
                SOURCE,
                IndexTableInfo.derive(
                        main, index, 2L + position, buckets, Collections.emptyMap(), null));
    }

    private IndexWindowBuilder target(IndexReplicationEncoder encoder) {
        return new IndexWindowBuilder(
                encoder, createWindow(SOURCE, 2, (owner, bytes) -> {}), budget, 128, 4096);
    }

    private void build(
            IndexWindowBuilder first, IndexWindowBuilder second, ChangeType change, int value)
            throws Exception {
        MemoryLogRecords records =
                createLogRecords(
                        0,
                        main.getRowType(),
                        Arrays.asList(INSERT, change),
                        Arrays.asList(new Object[] {1, 1}, new Object[] {1, value}));
        try (LogRecordReadContext context =
                        LogRecordReadContext.createIndexedReadContext(main.getRowType(), 1, null);
                IndexSourceReader reader =
                        localLogReader(2, (offset, bytes) -> records.batches())) {
            IndexWindowBuilder.build(
                    SOURCE,
                    context,
                    reader.read(0, 2, 4096).get(),
                    Arrays.asList(first, second),
                    30000);
        }
    }
}
