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

package org.apache.fluss.record;

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.row.TestInternalRowGenerator;
import org.apache.fluss.row.compacted.CompactedRow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DefaultKvRecordBatch}. */
class DefaultKvRecordBatchTest extends KvTestBase {

    @Test
    void writeAndReadBatch() throws Exception {
        int recordNumber = 100;
        KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED);

        List<byte[]> keys = new ArrayList<>();
        List<CompactedRow> rows = new ArrayList<>();
        for (int i = 0; i < recordNumber; i++) {
            byte[] key = new byte[] {(byte) i, (byte) i};
            CompactedRow row =
                    i % 2 == 1 ? null : TestInternalRowGenerator.genCompactedRowForAllType();
            builder.append(key, row);
            keys.add(key);
            rows.add(row);
        }

        KvRecordBatch kvRecords = DefaultKvRecordBatch.pointToBytesView(builder.build());
        kvRecords.ensureValid();

        // verify the header info
        assertThat(kvRecords.getRecordCount()).isEqualTo(recordNumber);
        assertThat(kvRecords.magic()).isEqualTo(magic);
        assertThat(kvRecords.isValid()).isTrue();
        assertThat(kvRecords.schemaId()).isEqualTo(schemaId);
        assertThat(kvRecords.hasMutationType()).isFalse();

        // verify record.
        int i = 0;
        for (KvRecord record :
                kvRecords.records(
                        KvRecordReadContext.createReadContext(
                                KvFormat.COMPACTED, new TestingSchemaGetter(1, DATA1_SCHEMA)))) {
            assertThat(keyToBytes(record)).isEqualTo(keys.get(i));
            assertThat(record.getRow()).isEqualTo(rows.get(i));
            assertThat(record.getMutationType())
                    .isEqualTo(rows.get(i) == null ? MutationType.DELETE : MutationType.UPSERT);
            i++;
        }
        assertThat(i).isEqualTo(recordNumber);

        builder.close();
    }

    @Test
    void testBatchWithMixedMutationTypes() throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED,
                        true)) {
            CompactedRow[] rows = {
                compactedRow(DATA1_SCHEMA.getRowType(), new Object[] {10, "upsert"}),
                null,
                compactedRow(DATA1_SCHEMA.getRowType(), new Object[] {20, "retract"})
            };
            MutationType[] operations = {
                MutationType.UPSERT, MutationType.DELETE, MutationType.RETRACT
            };
            for (int i = 0; i < operations.length; i++) {
                builder.append(operations[i], new byte[] {(byte) i}, rows[i]);
            }
            DefaultKvRecordBatch batch = DefaultKvRecordBatch.pointToBytesView(builder.build());
            batch.ensureValid();
            assertThat(batch.hasMutationType()).isTrue();
            assertThat(batch.getRecordCount()).isEqualTo(operations.length);
            KvRecordReadContext context =
                    KvRecordReadContext.createReadContext(
                            KvFormat.COMPACTED, new TestingSchemaGetter(1, DATA1_SCHEMA));
            int i = 0;
            for (KvRecord record : batch.records(context)) {
                byte[] key = {(byte) i};
                CompactedRow expectedRow = rows[i];
                assertThat(keyToBytes(record)).isEqualTo(key);
                assertThat(record.getRow()).isEqualTo(expectedRow);
                assertThat(record.getMutationType()).isEqualTo(operations[i]);
                assertThat(record.getMutationType().toByteValue()).isEqualTo((byte) i);
                assertThat(record.getSizeInBytes())
                        .isEqualTo(DefaultKvRecord.sizeOf(key, expectedRow, true));
                i++;
            }
            assertThat(i).isEqualTo(operations.length);
            assertThatThrownBy(() -> builder.append((MutationType) null, new byte[] {1}, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessageContaining("mutationType must not be null");
        }
        assertThatThrownBy(() -> MutationType.fromByteValue((byte) 3))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @CsvSource({"20, 1", "3, 2", "2, 128"})
    void testTypedRecordRejectsOutOfBoundsLengths(int bodyLength, int keyLength) {
        MemorySegment segment = MemorySegment.allocateHeapMemory(7);
        segment.putInt(0, bodyLength);
        segment.put(4, MutationType.DELETE.toByteValue());
        segment.put(5, (byte) keyLength);
        KvRecordReadContext context =
                KvRecordReadContext.createReadContext(
                        KvFormat.COMPACTED, new TestingSchemaGetter(1, DATA1_SCHEMA));
        assertThatThrownBy(
                        () ->
                                DefaultKvRecord.readFromWithMutationType(
                                        segment, 0, segment.size(), schemaId, context))
                .isInstanceOf(InvalidKvMutationException.class);
    }

    @Test
    void testLegacyAndTypedRecordNotEqualWhenRawBytesMatch() throws Exception {
        CompactedRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a1"});
        KvRecordReadContext context =
                KvRecordReadContext.createReadContext(
                        KvFormat.COMPACTED, new TestingSchemaGetter(1, DATA1_SCHEMA));

        // Legacy record with key [0x01, 0x41] has body bytes [keyLen=0x02, 0x01, 0x41, row],
        // which are identical to a typed RETRACT (0x02) record with key [0x41].
        DefaultKvRecordBatch legacyBatch;
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED)) {
            builder.append(new byte[] {0x01, 0x41}, row);
            legacyBatch = DefaultKvRecordBatch.pointToBytesView(builder.build());
        }

        DefaultKvRecordBatch typedBatch1;
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED,
                        true)) {
            builder.append(MutationType.RETRACT, new byte[] {0x41}, row);
            typedBatch1 = DefaultKvRecordBatch.pointToBytesView(builder.build());
        }

        DefaultKvRecordBatch typedBatch2;
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED,
                        true)) {
            builder.append(MutationType.RETRACT, new byte[] {0x41}, row);
            typedBatch2 = DefaultKvRecordBatch.pointToBytesView(builder.build());
        }

        KvRecord legacyRecord = legacyBatch.records(context).iterator().next();
        KvRecord typedRecord1 = typedBatch1.records(context).iterator().next();
        KvRecord typedRecord2 = typedBatch2.records(context).iterator().next();

        assertThat(legacyRecord.getSizeInBytes()).isEqualTo(typedRecord1.getSizeInBytes());
        assertThat(legacyRecord.getMutationType()).isEqualTo(MutationType.UPSERT);
        assertThat(typedRecord1.getMutationType()).isEqualTo(MutationType.RETRACT);
        assertThat(legacyRecord).isNotEqualTo(typedRecord1);
        assertThat(typedRecord1).isNotEqualTo(legacyRecord);
        assertThat(legacyRecord.hashCode()).isNotEqualTo(typedRecord1.hashCode());
        assertThat(typedRecord1).isEqualTo(typedRecord2);
        assertThat(typedRecord1).hasSameHashCodeAs(typedRecord2);
    }

    @Test
    void testTypedBatchRejectsInvalidBatchBoundsAndTrailingBytes() throws Exception {
        KvRecordReadContext context =
                KvRecordReadContext.createReadContext(
                        KvFormat.COMPACTED, new TestingSchemaGetter(1, DATA1_SCHEMA));

        // 1. Overflowed batch length (Integer.MAX_VALUE + KV_OVERHEAD wraps negative).
        MemorySegment overflowSegment =
                MemorySegment.allocateHeapMemory(DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE);
        overflowSegment.putInt(DefaultKvRecordBatch.LENGTH_OFFSET, Integer.MAX_VALUE);
        overflowSegment.put(
                DefaultKvRecordBatch.ATTRIBUTES_OFFSET,
                DefaultKvRecordBatch.HAS_MUTATION_TYPE_FLAG);
        overflowSegment.putInt(DefaultKvRecordBatch.RECORDS_COUNT_OFFSET, 1);
        DefaultKvRecordBatch overflowBatch = DefaultKvRecordBatch.pointToMemory(overflowSegment, 0);
        assertThatThrownBy(() -> overflowBatch.records(context).iterator())
                .isInstanceOf(InvalidKvMutationException.class);

        // 2. Truncated batch (declared size exceeds available segment bytes).
        DefaultKvRecordBatch validBatch;
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED,
                        true)) {
            builder.append(
                    MutationType.UPSERT,
                    new byte[] {1},
                    compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a1"}));
            validBatch = DefaultKvRecordBatch.pointToBytesView(builder.build());
        }
        byte[] validBytes = new byte[validBatch.sizeInBytes()];
        validBatch
                .getMemorySegment()
                .get(validBatch.getPosition(), validBytes, 0, validBytes.length);
        byte[] truncatedBytes = new byte[validBytes.length - 1];
        System.arraycopy(validBytes, 0, truncatedBytes, 0, truncatedBytes.length);
        DefaultKvRecordBatch truncatedBatch = DefaultKvRecordBatch.pointToBytes(truncatedBytes);
        assertThatThrownBy(() -> truncatedBatch.records(context).iterator())
                .isInstanceOf(InvalidKvMutationException.class);

        // 3. Non-empty batch with trailing bytes after the declared records.
        byte[] trailingBytes = new byte[validBytes.length + 2];
        System.arraycopy(validBytes, 0, trailingBytes, 0, validBytes.length);
        MemorySegment trailingSegment = MemorySegment.wrap(trailingBytes);
        trailingSegment.putInt(
                DefaultKvRecordBatch.LENGTH_OFFSET,
                trailingBytes.length - DefaultKvRecordBatch.KV_OVERHEAD);
        DefaultKvRecordBatch trailingBatch = DefaultKvRecordBatch.pointToMemory(trailingSegment, 0);
        assertThatThrownBy(
                        () -> {
                            for (KvRecord ignored : trailingBatch.records(context)) {
                                // consume all records to trigger trailing-bytes check
                            }
                        })
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining("trailing bytes");

        // 4. Empty batch (recordCount == 0) with trailing bytes.
        MemorySegment emptyWithTrailing =
                MemorySegment.allocateHeapMemory(DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE + 1);
        emptyWithTrailing.putInt(
                DefaultKvRecordBatch.LENGTH_OFFSET,
                emptyWithTrailing.size() - DefaultKvRecordBatch.KV_OVERHEAD);
        emptyWithTrailing.put(
                DefaultKvRecordBatch.ATTRIBUTES_OFFSET,
                DefaultKvRecordBatch.HAS_MUTATION_TYPE_FLAG);
        emptyWithTrailing.putInt(DefaultKvRecordBatch.RECORDS_COUNT_OFFSET, 0);
        DefaultKvRecordBatch emptyTrailingBatch =
                DefaultKvRecordBatch.pointToMemory(emptyWithTrailing, 0);
        assertThatThrownBy(() -> emptyTrailingBatch.records(context).iterator())
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessageContaining("trailing bytes");
    }

    @Test
    void testEqualsAndHashCode() throws Exception {
        DefaultKvRecordBatch batch1 = buildBatch();
        DefaultKvRecordBatch batch2 = buildBatch();

        assertThat(batch1).isEqualTo(batch2);
        assertThat(batch1).hasSameHashCodeAs(batch2);
    }

    @Test
    void testHashCodeDiffersForDifferentContents() throws Exception {
        DefaultKvRecordBatch batch1 = buildBatch();
        DefaultKvRecordBatch batch2 = buildBatch(new byte[] {(byte) 9, (byte) 9});

        assertThat(batch1).isNotEqualTo(batch2);
        assertThat(batch1.hashCode()).isNotEqualTo(batch2.hashCode());
    }

    private DefaultKvRecordBatch buildBatch() throws Exception {
        return buildBatch(new byte[] {(byte) 1, (byte) 1});
    }

    private DefaultKvRecordBatch buildBatch(byte[] key) throws Exception {
        KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        schemaId,
                        Integer.MAX_VALUE,
                        new UnmanagedPagedOutputView(100),
                        KvFormat.COMPACTED);
        builder.append(key, compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a1"}));
        DefaultKvRecordBatch batch = DefaultKvRecordBatch.pointToBytesView(builder.build());
        builder.close();
        return batch;
    }
}
