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

import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.KeyValueRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link SortMergeReader}. */
class SortMergeReaderTest {

    private static class FlussRowComparator implements Comparator<InternalRow> {

        private final int keyIndex;

        public FlussRowComparator(int keyIndex) {
            this.keyIndex = keyIndex;
        }

        @Override
        public int compare(InternalRow o1, InternalRow o2) {
            return o1.getInt(keyIndex) - o2.getInt(keyIndex);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadBatch(boolean isProjected) {
        int keyIndex = 0;
        int[] pkIndexes = new int[] {keyIndex};
        int[] projectedFields = isProjected ? new int[] {keyIndex, 1} : null;
        List<LogRecord> logRecords1 = createRecords(0, 10, false);
        List<LogRecord> logRecords2 = createRecords(10, 10, false);
        List<LogRecord> logRecords3 = createRecords(20, 10, false);
        List<KeyValueRow> logRecords4 =
                createRecords(5, 20, true).stream()
                        .map(logRecord -> new KeyValueRow(pkIndexes, logRecord.getRow(), false))
                        .collect(Collectors.toList());

        SortMergeReader sortMergeReader =
                new SortMergeReader(
                        projectedFields,
                        new int[] {keyIndex},
                        Arrays.asList(
                                CloseableIterator.wrap(logRecords2.iterator()),
                                CloseableIterator.wrap(logRecords3.iterator()),
                                CloseableIterator.wrap(logRecords1.iterator())),
                        new FlussRowComparator(keyIndex),
                        CloseableIterator.wrap(logRecords4.iterator()));

        List<InternalRow> actualRows = new ArrayList<>();
        InternalRow.FieldGetter[] fieldGetters =
                InternalRow.createFieldGetters(
                        isProjected
                                ? RowType.of(new IntType(), new StringType())
                                : RowType.of(new IntType(), new StringType(), new StringType()));
        try (CloseableIterator<InternalRow> iterator = sortMergeReader.readBatch()) {
            actualRows.addAll(materializeRows(iterator, fieldGetters));
        }
        assertThat(actualRows).hasSize(30);

        List<LogRecord> expectedLogRecords = createRecords(0, 5, false);
        expectedLogRecords.addAll(createRecords(5, 20, true));
        expectedLogRecords.addAll(createRecords(25, 5, false));
        ProjectedRow projectedRow = isProjected ? ProjectedRow.from(projectedFields) : null;
        CloseableIterator<InternalRow> expected =
                isProjected
                        ? projected(
                                CloseableIterator.wrap(expectedLogRecords.iterator()), projectedRow)
                        : CloseableIterator.wrap(
                                expectedLogRecords.stream().map(LogRecord::getRow).iterator());
        assertThat(actualRows).isEqualTo(materializeRows(expected, fieldGetters));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadBatchWithInterleavedSnapshots(boolean withChangeLog) {
        int[] pkIndexes = new int[] {0};
        List<LogRecord> snapshotRecords = createRecords(0, 6, false);
        LogRecord updatedRecord = createRecords(4, 1, true).get(0);
        List<KeyValueRow> changeLogRecords = new ArrayList<>();
        List<LogRecord> expectedRecords = new ArrayList<>(snapshotRecords);
        if (withChangeLog) {
            changeLogRecords.addAll(createDeleteRecords(pkIndexes, Arrays.asList(1)));
            changeLogRecords.add(new KeyValueRow(pkIndexes, updatedRecord.getRow(), false));
            expectedRecords.remove(1);
            expectedRecords.set(3, updatedRecord);
        }

        SortMergeReader reader =
                new SortMergeReader(
                        null,
                        pkIndexes,
                        Arrays.asList(
                                CloseableIterator.wrap(
                                        Arrays.asList(
                                                        snapshotRecords.get(0),
                                                        snapshotRecords.get(3))
                                                .iterator()),
                                CloseableIterator.emptyIterator(),
                                CloseableIterator.wrap(
                                        Arrays.asList(
                                                        snapshotRecords.get(1),
                                                        snapshotRecords.get(4))
                                                .iterator()),
                                CloseableIterator.wrap(
                                        Arrays.asList(
                                                        snapshotRecords.get(2),
                                                        snapshotRecords.get(5))
                                                .iterator())),
                        new FlussRowComparator(0),
                        CloseableIterator.wrap(changeLogRecords.iterator()));

        InternalRow.FieldGetter[] fieldGetters =
                InternalRow.createFieldGetters(
                        RowType.of(new IntType(), new StringType(), new StringType()));
        try (CloseableIterator<InternalRow> iterator = reader.readBatch()) {
            assertThat(materializeRows(iterator, fieldGetters))
                    .containsExactlyElementsOf(
                            expectedRecords.stream()
                                    .map(LogRecord::getRow)
                                    .collect(Collectors.toList()));
        }
        assertThat(reader.readBatch()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadBatchMergesInterleavedSnapshotsWithReusedRows(boolean consumeAll) {
        AtomicBoolean evenKeysClosed = new AtomicBoolean();
        AtomicBoolean oddKeysClosed = new AtomicBoolean();
        SortMergeReader reader =
                new SortMergeReader(
                        null,
                        new int[] {0},
                        Arrays.asList(
                                reusingSnapshotRows(evenKeysClosed, 0, 2),
                                reusingSnapshotRows(oddKeysClosed, 1, 3)),
                        new FlussRowComparator(0),
                        CloseableIterator.emptyIterator());

        try (CloseableIterator<InternalRow> iterator = reader.readBatch()) {
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next().getInt(0)).isZero();
            if (consumeAll) {
                for (int key = 1; key < 4; key++) {
                    assertThat(iterator.next().getInt(0)).isEqualTo(key);
                }
                assertThat(iterator.hasNext()).isFalse();
            }
        }
        assertThat(evenKeysClosed).isTrue();
        assertThat(oddKeysClosed).isTrue();
    }

    @Test
    void testReadBatchSkipsDeletedSnapshotRows() {
        int keyIndex = 0;
        int[] pkIndexes = new int[] {keyIndex};

        List<LogRecord> snapshotRecords = createRecords(0, 10, false);
        List<KeyValueRow> changeLogRecords = createDeleteRecords(pkIndexes, Arrays.asList(2, 5, 8));

        SortMergeReader sortMergeReader =
                new SortMergeReader(
                        null,
                        pkIndexes,
                        CloseableIterator.wrap(snapshotRecords.iterator()),
                        new FlussRowComparator(keyIndex),
                        CloseableIterator.wrap(changeLogRecords.iterator()));

        InternalRow.FieldGetter[] fieldGetters =
                InternalRow.createFieldGetters(
                        RowType.of(new IntType(), new StringType(), new StringType()));
        List<InternalRow> actualRows;
        try (CloseableIterator<InternalRow> iterator = sortMergeReader.readBatch()) {
            actualRows = materializeRows(iterator, fieldGetters);
        }

        assertThat(actualRows).hasSize(7);
        assertThat(actualRows.stream().map(row -> row.getInt(0)).collect(Collectors.toList()))
                .containsExactly(0, 1, 3, 4, 6, 7, 9);
    }

    @Test
    void testReadBatchEmitsChangeLogBeyondSnapshotMaxKey() {
        int keyIndex = 0;
        int[] pkIndexes = new int[] {keyIndex};

        // snapshot keys: 0, 1, 2
        List<LogRecord> snapshotRecords = createRecords(0, 3, false);
        // change log keys: 3, 4, 5, all inserts whose keys are greater than the max
        // snapshot key (2). This simulates a pk table with datalake tiering where the
        // newly-written rows (larger seq ids) are still in the Fluss log tail while the
        // older rows have been tiered into the lake snapshot.
        List<KeyValueRow> changeLogRecords =
                createRecords(3, 3, true).stream()
                        .map(logRecord -> new KeyValueRow(pkIndexes, logRecord.getRow(), false))
                        .collect(Collectors.toList());

        SortMergeReader sortMergeReader =
                new SortMergeReader(
                        null,
                        pkIndexes,
                        CloseableIterator.wrap(snapshotRecords.iterator()),
                        new FlussRowComparator(keyIndex),
                        CloseableIterator.wrap(changeLogRecords.iterator()));

        InternalRow.FieldGetter[] fieldGetters =
                InternalRow.createFieldGetters(
                        RowType.of(new IntType(), new StringType(), new StringType()));
        List<InternalRow> actualRows;
        try (CloseableIterator<InternalRow> iterator = sortMergeReader.readBatch()) {
            actualRows = materializeRows(iterator, fieldGetters);
        }

        // The change-log rows beyond the max snapshot key must not be dropped.
        assertThat(actualRows.stream().map(row -> row.getInt(0)).collect(Collectors.toList()))
                .containsExactly(0, 1, 2, 3, 4, 5);
    }

    private CloseableIterator<InternalRow> projected(
            CloseableIterator<LogRecord> originElementIterator, final ProjectedRow projectedRow) {
        return new CloseableIterator<InternalRow>() {
            private final CloseableIterator<LogRecord> inner = originElementIterator;

            @Override
            public void close() {
                inner.close();
            }

            @Override
            public boolean hasNext() {
                return inner.hasNext();
            }

            @Override
            public InternalRow next() {
                LogRecord element = inner.next();
                return projectedRow.replaceRow(element.getRow());
            }
        };
    }

    private List<InternalRow> materializeRows(
            CloseableIterator<InternalRow> iterator, InternalRow.FieldGetter[] fieldGetters) {
        List<InternalRow> actualRows = new ArrayList<>();
        while (iterator != null && iterator.hasNext()) {
            InternalRow row = iterator.next();
            GenericRow genericRow = new GenericRow(fieldGetters.length);
            for (int i = 0; i < fieldGetters.length; i++) {
                genericRow.setField(i, fieldGetters[i].getFieldOrNull(row));
            }
            actualRows.add(genericRow);
        }
        return actualRows;
    }

    private List<LogRecord> createRecords(int startId, int count, boolean isLog) {
        List<LogRecord> logRecords = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            GenericRow row =
                    row(
                            startId + i,
                            BinaryString.fromString(isLog ? "a" + "_updated" : "a"),
                            BinaryString.fromString(isLog ? "A" + "_updated" : "A"));
            logRecords.add(new ScanRecord(i, System.currentTimeMillis(), ChangeType.INSERT, row));
        }
        return logRecords;
    }

    private List<KeyValueRow> createDeleteRecords(int[] pkIndexes, List<Integer> keys) {
        List<KeyValueRow> deleteRecords = new ArrayList<>();
        for (Integer key : keys) {
            deleteRecords.add(
                    new KeyValueRow(
                            pkIndexes,
                            row(key, BinaryString.fromString("a"), BinaryString.fromString("A")),
                            true));
        }
        return deleteRecords;
    }

    private static CloseableIterator<LogRecord> reusingSnapshotRows(
            AtomicBoolean closed, int... keys) {
        return new CloseableIterator<LogRecord>() {
            private final GenericRow reusedRow = row(0);
            private int index;

            @Override
            public void close() {
                closed.set(true);
            }

            @Override
            public boolean hasNext() {
                return index < keys.length;
            }

            @Override
            public LogRecord next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                reusedRow.setField(0, keys[index++]);
                return new ScanRecord(reusedRow);
            }
        };
    }
}
