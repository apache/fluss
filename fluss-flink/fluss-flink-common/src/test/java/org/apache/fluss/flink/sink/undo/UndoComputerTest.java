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

package org.apache.fluss.flink.sink.undo;

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.flink.utils.TestUpsertWriter;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ByteArrayWrapper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link UndoComputer}.
 *
 * <p>Tests verify: (1) ChangeType to undo operation mapping, (2) primary key deduplication.
 */
class UndoComputerTest {

    private static final RowType ROW_TYPE =
            RowType.of(DataTypes.INT(), DataTypes.STRING(), DataTypes.INT());
    private static final List<String> PRIMARY_KEY_COLUMNS = Collections.singletonList("f0");

    private KeyEncoder keyEncoder;
    private TestUpsertWriter mockWriter;
    private UndoComputer undoComputer;
    @TempDir private Path temporaryRoot;
    private UndoRecoveryDeduplicationStore deduplicationStore;

    @BeforeEach
    void setUp() throws Exception {
        keyEncoder = KeyEncoder.of(ROW_TYPE, PRIMARY_KEY_COLUMNS, null);
        mockWriter = new TestUpsertWriter();
        undoComputer = new UndoComputer(keyEncoder, mockWriter);
        deduplicationStore = new UndoRecoveryDeduplicationStore(temporaryRoot);
    }

    @AfterEach
    void closeStore() throws Exception {
        if (deduplicationStore != null) {
            deduplicationStore.close();
        }
    }

    @Test
    void testSelectionPreservesFirstChangeWithoutCommittingBorrowedKeys() {
        Map<ByteArrayWrapper, Long> selected = new HashMap<>();
        ScanRecord before = new ScanRecord(0, 0, ChangeType.UPDATE_BEFORE, row(1, "old", 100));
        ScanRecord after = new ScanRecord(1, 0, ChangeType.UPDATE_AFTER, row(1, "new", 200));
        ScanRecord later = new ScanRecord(2, 0, ChangeType.DELETE, row(1, "later", 300));
        assertThat(undoComputer.selectRecord(after, deduplicationStore, selected)).isFalse();
        assertThat(selected).isEmpty();
        assertThat(undoComputer.selectRecord(before, deduplicationStore, selected)).isTrue();
        assertThat(undoComputer.selectRecord(later, deduplicationStore, selected)).isFalse();
        assertThat(undoComputer.selectRecord(before, deduplicationStore, selected)).isTrue();
        assertThat(mockWriter.getUpsertCount()).isZero();
        undoComputer.processRecord(before, deduplicationStore);
        assertThat(undoComputer.selectRecord(before, deduplicationStore, new HashMap<>()))
                .isFalse();
        assertThat(mockWriter.getAllUpsertedRows()).containsExactly(before.getRow());
    }

    // ==================== Undo Logic Mapping (Parameterized) ====================

    /**
     * Parameterized test for ChangeType to undo operation mapping.
     *
     * <p>Validates: Requirements 4.3 - Correct undo logic mapping.
     *
     * <p>Mapping rules:
     *
     * <ul>
     *   <li>INSERT → delete (undo insert by deleting)
     *   <li>UPDATE_BEFORE → upsert (restore old value)
     *   <li>UPDATE_AFTER → skip (no action needed)
     *   <li>DELETE → upsert (restore deleted row)
     * </ul>
     */
    @ParameterizedTest(name = "{0} → expectDelete={1}, expectUpsert={2}, expectNull={3}")
    @MethodSource("changeTypeUndoMappingProvider")
    void testChangeTypeToUndoMapping(
            ChangeType changeType,
            boolean expectDelete,
            boolean expectUpsert,
            boolean expectNullFuture) {
        GenericRow testRow = row(1, "test", 100);
        ScanRecord record = new ScanRecord(0L, 0L, changeType, testRow);

        CompletableFuture<?> future = undoComputer.processRecord(record, deduplicationStore);

        if (expectNullFuture) {
            assertThat(future).isNull();
            assertThat(deduplicationStore.contains(keyEncoder.encodeKey(testRow))).isFalse();
        } else {
            assertThat(future).isNotNull();
            assertThat(deduplicationStore.contains(keyEncoder.encodeKey(testRow))).isTrue();
        }
        assertThat(mockWriter.getDeleteCount()).isEqualTo(expectDelete ? 1 : 0);
        assertThat(mockWriter.getUpsertCount()).isEqualTo(expectUpsert ? 1 : 0);

        if (expectDelete) {
            assertThat(mockWriter.getLastDeletedRow()).isSameAs(testRow);
        }
        if (expectUpsert) {
            assertThat(mockWriter.getLastUpsertedRow()).isSameAs(testRow);
        }
    }

    static Stream<Arguments> changeTypeUndoMappingProvider() {
        return Stream.of(
                // ChangeType, expectDelete, expectUpsert, expectNullFuture
                Arguments.of(ChangeType.INSERT, true, false, false),
                Arguments.of(ChangeType.UPDATE_BEFORE, false, true, false),
                Arguments.of(ChangeType.UPDATE_AFTER, false, false, true),
                Arguments.of(ChangeType.DELETE, false, true, false));
    }

    // ==================== Primary Key Deduplication ====================

    /**
     * Test primary key deduplication: only first occurrence of each key is processed.
     *
     * <p>Validates: Requirements 2.2, 2.3 - Primary key deduplication and key tracking.
     */
    @Test
    void testPrimaryKeyDeduplication() {
        // First record for key=1 (INSERT → delete)
        GenericRow row1 = row(1, "first", 100);
        CompletableFuture<?> f1 =
                undoComputer.processRecord(
                        new ScanRecord(0L, 0L, ChangeType.INSERT, row1), deduplicationStore);

        // Second record for same key=1 (should be skipped)
        GenericRow row2 = row(1, "second", 200);
        CompletableFuture<?> f2 =
                undoComputer.processRecord(
                        new ScanRecord(1L, 0L, ChangeType.UPDATE_BEFORE, row2), deduplicationStore);

        // Third record for different key=2 (INSERT → delete)
        GenericRow row3 = row(2, "third", 300);
        CompletableFuture<?> f3 =
                undoComputer.processRecord(
                        new ScanRecord(2L, 0L, ChangeType.INSERT, row3), deduplicationStore);

        // Fourth record for key=2 (should be skipped)
        GenericRow row4 = row(2, "fourth", 400);
        CompletableFuture<?> f4 =
                undoComputer.processRecord(
                        new ScanRecord(3L, 0L, ChangeType.DELETE, row4), deduplicationStore);

        // Verify: only first occurrence of each key processed
        assertThat(f1).isNotNull();
        assertThat(f2).as("Duplicate key=1 should be skipped").isNull();
        assertThat(f3).isNotNull();
        assertThat(f4).as("Duplicate key=2 should be skipped").isNull();

        // Verify: 2 deletes (one per unique key, both were INSERTs)
        assertThat(mockWriter.getDeleteCount()).isEqualTo(2);
        assertThat(mockWriter.getUpsertCount()).isEqualTo(0);

        // Verify: correct rows were processed
        assertThat(mockWriter.getAllDeletedRows()).containsExactly(row1, row3);
    }

    /**
     * Test that UPDATE_AFTER records don't add keys to processed set.
     *
     * <p>This ensures subsequent records for the same key can still be processed.
     */
    @Test
    void testUpdateAfterDoesNotBlockSubsequentRecords() {
        // UPDATE_AFTER for key=1 (skipped, key NOT added to set)
        undoComputer.processRecord(
                new ScanRecord(0L, 0L, ChangeType.UPDATE_AFTER, row(1, "after", 100)),
                deduplicationStore);

        // INSERT for same key=1 (should be processed since UPDATE_AFTER didn't add key)
        CompletableFuture<?> f =
                undoComputer.processRecord(
                        new ScanRecord(1L, 0L, ChangeType.INSERT, row(1, "insert", 200)),
                        deduplicationStore);

        assertThat(f).isNotNull();
        assertThat(mockWriter.getDeleteCount()).isEqualTo(1);
    }

    // ==================== Undo vs Retract Boundary ====================

    /**
     * Test that undo operations never use retract — they use upsert/delete with OVERWRITE mode.
     *
     * <p>This is a critical boundary test: undo recovery restores exact checkpoint state via
     * OVERWRITE, while retract applies inverse aggregation via RETRACT. The two mechanisms are
     * independent and must not be confused.
     */
    @Test
    void testUndoNeverCallsRetract() {
        Set<ByteArrayWrapper> processedKeys = new HashSet<>();

        // Process all change types that trigger undo operations
        undoComputer.processRecord(
                new ScanRecord(0L, 0L, ChangeType.INSERT, row(1, "a", 10)), processedKeys);
        processedKeys.clear(); // allow reprocessing for test

        undoComputer.processRecord(
                new ScanRecord(1L, 0L, ChangeType.UPDATE_BEFORE, row(2, "b", 20)), processedKeys);
        processedKeys.clear();

        undoComputer.processRecord(
                new ScanRecord(2L, 0L, ChangeType.DELETE, row(3, "c", 30)), processedKeys);

        // Undo should only use upsert and delete, never retract
        assertThat(mockWriter.getDeleteCount()).isEqualTo(1); // INSERT -> delete
        assertThat(mockWriter.getUpsertCount())
                .isEqualTo(2); // UPDATE_BEFORE -> upsert, DELETE -> upsert
        assertThat(mockWriter.getRetractCount())
                .as("Undo operations must never call retract")
                .isEqualTo(0);
    }
}
