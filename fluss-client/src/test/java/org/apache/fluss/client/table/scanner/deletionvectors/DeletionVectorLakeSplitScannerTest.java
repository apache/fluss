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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.lake.source.TestingLakeSource;
import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.stream.LongStream;

import static org.apache.fluss.client.table.scanner.batch.BatchScanUtils.collectRows;
import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.bitmap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorLakeSplitScanner}. */
class DeletionVectorLakeSplitScannerTest {

    @Test
    void testSkipDeletedPositions() throws Exception {
        // the lake deleted the row at position 2 itself
        PositionsLakeSource lakeSource = new PositionsLakeSource(0, 1, 3, 4);
        assertThat(read(lakeSource, bitmap(0, 3))).containsExactly(1L, 4L);
        assertThat(read(lakeSource, bitmap(4))).containsExactly(0L, 1L, 3L);
        assertThat(read(lakeSource, bitmap(0, 1, 3, 4))).isEmpty();
        assertThat(read(lakeSource, null)).containsExactly(0L, 1L, 3L, 4L);
        assertThat(lakeSource.openReaders).isEmpty();
    }

    @Test
    void testRejectReaderWithoutPositions() {
        assertThatThrownBy(() -> scanner(new TestingLakeSource(), null).pollBatch(null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support row positions");
    }

    private static List<Long> read(LakeSource<LakeSplit> lakeSource, @Nullable byte[] vector) {
        List<Long> rows = new ArrayList<>();
        collectRows(scanner(lakeSource, vector)).forEach(row -> rows.add(row.getLong(0)));
        return rows;
    }

    private static DeletionVectorLakeSplitScanner scanner(
            LakeSource<LakeSplit> lakeSource, @Nullable byte[] deletionVector) {
        return new DeletionVectorLakeSplitScanner(
                lakeSource,
                new DeletionVectorLakeSplit(
                        new TableBucket(1L, 0),
                        new TestingLakeSplit(0, Collections.emptyList()),
                        deletionVector));
    }

    /** A lake source whose rows hold their positions. */
    private static final class PositionsLakeSource extends TestingLakeSource {

        private final long[] positions;
        private final Set<RecordReader> openReaders = new HashSet<>();

        private PositionsLakeSource(long... positions) {
            this.positions = positions;
        }

        @Override
        public RecordReader createRecordReader(ReaderContext<LakeSplit> context) {
            return new PositionsReader();
        }

        private final class PositionsReader implements RecordReader, SupportsRowPositions {

            @Override
            public CloseableIterator<LogRecord> read() {
                throw new UnsupportedOperationException();
            }

            @Override
            public CloseableIterator<RowWithPosResult> readWithPos() {
                openReaders.add(this);
                PrimitiveIterator.OfLong iterator = LongStream.of(positions).iterator();
                RowWithPosResult result = new RowWithPosResult();
                return new CloseableIterator<RowWithPosResult>() {
                    @Override
                    public boolean hasNext() {
                        return iterator.hasNext();
                    }

                    @Override
                    public RowWithPosResult next() {
                        long position = iterator.nextLong();
                        return result.set(GenericRow.of(position), position, null);
                    }

                    @Override
                    public void close() {
                        openReaders.remove(PositionsReader.this);
                    }
                };
            }
        }
    }
}
