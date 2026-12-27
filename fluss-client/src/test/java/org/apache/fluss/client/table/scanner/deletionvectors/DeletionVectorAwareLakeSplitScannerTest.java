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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.bitmap;
import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.lakeSplit;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorAwareLakeSplitScanner}. */
class DeletionVectorAwareLakeSplitScannerTest {

    @Test
    void testSkipDeletedPositions() throws Exception {
        // the lake deleted the row at position 2 of f itself
        LakeSource<LakeSplit> lakeSource =
                new PositionsLakeSource("f:0", "f:1", "f:3", "g:0", "g:1");
        Map<String, byte[]> deletionVectors = new HashMap<>();
        assertThat(read(lakeSource, deletionVectors))
                .containsExactly("f:0", "f:1", "f:3", "g:0", "g:1");
        deletionVectors.put("g", bitmap(1));
        assertThat(read(lakeSource, deletionVectors)).containsExactly("f:0", "f:1", "f:3", "g:0");
        deletionVectors.put("f", bitmap(0, 3));
        assertThat(read(lakeSource, deletionVectors)).containsExactly("f:1", "g:0");
        deletionVectors.put("f", bitmap(0, 1, 3));
        deletionVectors.put("g", bitmap(0, 1));
        assertThat(read(lakeSource, deletionVectors)).isEmpty();
    }

    @Test
    void testRejectRowOfOtherDataFile() {
        LakeSource<LakeSplit> lakeSource = new PositionsLakeSource("f:0", "other:0");
        assertThatThrownBy(() -> read(lakeSource, Collections.emptyMap()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("data file other");
    }

    @Test
    void testCloseReaderAfterItsIterator() throws Exception {
        PositionsLakeSource lakeSource = new PositionsLakeSource("f:0");
        DeletionVectorAwareLakeSplitScanner scanner = scanner(lakeSource, Collections.emptyMap());
        scanner.pollBatch(Duration.ZERO);
        assertThat(lakeSource.closed).isEmpty();
        scanner.close();
        assertThat(lakeSource.closed).containsExactly("iterator", "reader");
    }

    @Test
    void testRejectReaderWithoutPositions() throws Exception {
        AtomicBoolean closed = new AtomicBoolean();
        LakeSource<LakeSplit> lakeSource =
                new TestingLakeSource() {
                    @Override
                    public RecordReader createRecordReader(ReaderContext<LakeSplit> context) {
                        return new RecordReader() {
                            @Override
                            public CloseableIterator<LogRecord> read() {
                                return CloseableIterator.emptyIterator();
                            }

                            @Override
                            public void close() {
                                closed.set(true);
                            }
                        };
                    }
                };
        DeletionVectorAwareLakeSplitScanner scanner = scanner(lakeSource, Collections.emptyMap());
        assertThatThrownBy(() -> scanner.pollBatch(Duration.ZERO))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support row positions");
        scanner.close();
        assertThat(closed).isTrue();
    }

    private static List<String> read(
            LakeSource<LakeSplit> lakeSource, Map<String, byte[]> deletionVectors)
            throws Exception {
        List<String> result = new ArrayList<>();
        try (DeletionVectorAwareLakeSplitScanner scanner = scanner(lakeSource, deletionVectors)) {
            CloseableIterator<InternalRow> rows;
            while ((rows = scanner.pollBatch(Duration.ZERO)) != null) {
                // the reader reuses its row
                while (rows.hasNext()) {
                    result.add(rows.next().getString(0).toString());
                }
            }
        }
        return result;
    }

    private static DeletionVectorAwareLakeSplitScanner scanner(
            LakeSource<LakeSplit> lakeSource, Map<String, byte[]> deletionVectors) {
        return new DeletionVectorAwareLakeSplitScanner(
                lakeSource,
                new DeletionVectorAwareLakeSplit(
                        new TableBucket(1L, 0), lakeSplit(0, "f", "g"), deletionVectors));
    }

    /**
     * A lake source with the given rows, each named after its data file and its position there. It
     * records what is closed.
     */
    private static final class PositionsLakeSource extends TestingLakeSource {

        private final List<String> rows;
        private final List<String> closed = new ArrayList<>();

        private PositionsLakeSource(String... rows) {
            this.rows = Arrays.asList(rows);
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
                Iterator<String> iterator = rows.iterator();
                GenericRow row = new GenericRow(1);
                RowWithPosResult result = new RowWithPosResult();
                return new CloseableIterator<RowWithPosResult>() {
                    @Override
                    public boolean hasNext() {
                        return iterator.hasNext();
                    }

                    @Override
                    public RowWithPosResult next() {
                        String name = iterator.next();
                        row.setField(0, BinaryString.fromString(name));
                        String[] fileAndPosition = name.split(":");
                        return result.set(
                                row, Long.parseLong(fileAndPosition[1]), fileAndPosition[0]);
                    }

                    @Override
                    public void close() {
                        closed.add("iterator");
                    }
                };
            }

            @Override
            public void close() {
                closed.add("reader");
            }
        }
    }
}
