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

import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexType;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.DefaultKvRecordBatch;
import org.apache.fluss.record.KvRecord;
import org.apache.fluss.record.KvRecordReadContext;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.index.IndexSendBuffer.BufferFullException;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createLogRecords;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.createWindow;
import static org.apache.fluss.server.index.IndexReplicationTestUtils.localLogReader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies logical mutations independently of target storage layout. */
class IndexWindowBuilderTest {
    private static final TableBucket SOURCE = new TableBucket(1L, 0);
    private final TableInfo main = table(false);
    private final IndexTableInfo index = derive(main, 0);
    private final List<IndexReplicationEncoder> encoders = encoders();

    private final IndexSendBuffer buffer = new IndexSendBuffer(4096);

    @Test
    void testIndexVisibility() {
        assertThat(encoders.get(0).isSync()).isTrue();
        assertThat(encoders.get(1).isSync()).isFalse();
    }

    @Test
    void testNullableRoutingAndPartitionProjection() {
        TableInfo partitioned = table(true);
        IndexTableInfo target = derive(partitioned, 0);
        IndexReplicationEncoder encoder =
                new IndexReplicationEncoder(
                        partitioned.getSchema().getIndexes().get(0),
                        partitioned,
                        new TableBucket(1L, 77L, 0),
                        target);
        KeyEncoder keys =
                KeyEncoder.ofIndexKeyEncoder(target.getRowType(), target.getPhysicalPrimaryKeys());
        KeyEncoder routing =
                KeyEncoder.ofIndexKeyEncoder(target.getRowType(), target.getBucketKeys());
        assertThat(encoder.encodeDataEntry(GenericRow.of(1, null, 2))).isNull();
        for (int value = 0; value < 32; value++) {
            GenericRow physical = GenericRow.of(value, 77L, 1, 2);
            IndexReplicationEncoder.IndexEntry entry =
                    encoder.encodeDataEntry(GenericRow.of(1, value, 2));
            assertThat(entry.value.getLong(1)).isEqualTo(77);
            assertThat(entry.key).isEqualTo(keys.encodeKey(physical));
            assertThat(entry.targetBucket)
                    .isEqualTo(
                            new FlussBucketingFunction()
                                    .bucketing(
                                            routing.encodeKey(physical), target.getNumBuckets()));
        }
    }

    @Test
    void testMovesDeletesAndNullTransitions() throws Exception {
        int moved = movedValue(1);
        List<ChangeType> changes =
                new ArrayList<>(Arrays.asList(INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE));
        changes.addAll(updates());
        IndexWindowBuilder result =
                build(buffer, 1, 4096, changes, 1, 1, moved, moved, null, 1, 1, null).get(0);
        assertThat(result.failure).isNull();
        assertThat(result.batches).hasSize(2);
        assertThat(result.batches.stream().mapToLong(batch -> batch.retainedBytes).sum())
                .isEqualTo(buffer.reservedBytes());
        for (IndexBatch batch : result.batches) {
            boolean first = batch.targetBucket.getBucket() == bucket(1);
            assertRecords(
                    batch,
                    index,
                    new int[] {first ? 1 : moved, 1},
                    first ? new Boolean[] {false, true, false, true} : new Boolean[] {false, true});
        }
        long base = IndexRequestFactory.baseFramedBytes(2, 1, 30000);
        long largest =
                result.batches.stream()
                        .mapToLong(IndexRequestFactory::bucketWireBytes)
                        .max()
                        .getAsLong();
        assertThat(result.largestFrameBytes).isEqualTo(base + largest);
        result.close();
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testUnchangedAndNullSuppressed() throws Exception {
        IndexWindowBuilder result = build(buffer, 1, 4096, updates(), 1, 1, null, null).get(0);
        assertEmptyWindow(result);
        assertThatThrownBy(() -> buffer.publishWindow(result.batches, result.reservation))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(buffer.reservedBytes()).isZero();
    }

    private static void assertEmptyWindow(IndexWindowBuilder result) {
        assertThat(result.failure).isNull();
        assertThat(result.batches).isEmpty();
    }

    private static List<ChangeType> updates() {
        return Arrays.asList(UPDATE_BEFORE, UPDATE_AFTER, UPDATE_BEFORE, UPDATE_AFTER);
    }

    @Test
    void testEmptyInput() throws Exception {
        try (LogRecordReadContext context = context()) {
            IndexWindowBuilder result =
                    build(buffer, 1, 4096, IndexReplicationTestUtils.wal(0), 0, context).get(0);
            assertEmptyWindow(result);
            assertThat(buffer.reservedBytes()).isZero();
        }
    }

    @Test
    void testRollbackAfterPartialFanout() throws Exception {
        IndexSendBuffer small = new IndexSendBuffer(256);
        int moved = 2;
        while (bucket(moved) == bucket(1) || compositeBucket(moved) != compositeBucket(1)) {
            moved++;
        }
        List<IndexWindowBuilder> results =
                build(small, 2, 4096, Arrays.asList(INSERT, INSERT), 1, moved);
        assertThat(results.get(0).failure).isInstanceOf(BufferFullException.class);
        assertThat(((BufferFullException) results.get(0).failure).requiredFreeBytes)
                .isEqualTo(256L);
        try (IndexWindowBuilder healthy = results.get(1)) {
            assertThat(healthy.failure).isNull();
            assertThat(healthy.batches).isNotEmpty();
            assertThat(healthy.batches.stream().mapToLong(batch -> batch.retainedBytes).sum())
                    .isEqualTo(small.reservedBytes());
        }
        assertThat(small.reservedBytes()).isZero();
    }

    private int compositeBucket(int value) {
        return encoders.get(1).encodeDataEntry(GenericRow.of(1, value, 3)).targetBucket;
    }

    @Test
    void testCompositeIndexWithOverlappingPrimaryKey() throws Exception {
        List<IndexWindowBuilder> results = build(buffer, 2, 4096, updates(), null, 7, 7, null);
        assertThat(derive(main, 1).getPhysicalPrimaryKeys()).containsExactly("v", "id");
        assertMutations(results.get(1), derive(main, 1), new int[] {7, 1}, false, true);
        results.forEach(IndexWindowBuilder::close);
    }

    @Test
    void testPartialNullComposite() throws Exception {
        Object[] present = {1, 1, 2};
        List<Object[]> rows =
                Arrays.asList(
                        new Object[] {1, null, 2}, present, present, new Object[] {1, 1, null});
        MemoryLogRecords records = createLogRecords(0, main.getRowType(), updates(), rows);
        try (LogRecordReadContext context = context()) {
            List<IndexWindowBuilder> results = build(buffer, 3, 4096, records, 4, context);
            assertMutations(results.get(2), derive(main, 2), new int[] {1, 2, 1}, false, true);
            results.forEach(IndexWindowBuilder::close);
        }
    }

    private void assertMutations(
            IndexWindowBuilder result, IndexTableInfo table, int[] fields, Boolean... deletes)
            throws Exception {
        assertThat(result.batches).hasSize(1);
        assertRecords(result.batches.get(0), table, fields, deletes);
    }

    private void assertRecords(
            IndexBatch batch, IndexTableInfo table, int[] fields, Boolean... deletes)
            throws Exception {
        GenericRow row = GenericRow.of(Arrays.stream(fields).boxed().toArray());
        byte[] key =
                KeyEncoder.ofIndexKeyEncoder(table.getRowType(), table.getPhysicalPrimaryKeys())
                        .encodeKey(row);
        KvRecordReadContext context =
                KvRecordReadContext.createReadContext(
                        KvFormat.COMPACTED, new TestingSchemaGetter(table.getSchemaInfo()));
        List<Boolean> actual = new ArrayList<>();
        for (KvRecord record :
                DefaultKvRecordBatch.pointToBytesView(batch.records).records(context)) {
            assertThat(record.getKey()).isEqualTo(ByteBuffer.wrap(key));
            actual.add(record.getRow() == null);
            if (record.getRow() != null) {
                for (int field = 0; field < fields.length; field++) {
                    assertThat(record.getRow().getInt(field)).isEqualTo(fields[field]);
                }
            }
        }
        assertThat(actual).containsExactly(deletes);
    }

    @Test
    void testBeforeCapturedBeforeProjectionIsReused() throws Exception {
        int moved = movedValue(5);
        MemoryLogRecords records =
                createLogRecords(
                        0,
                        main.getRowType(),
                        Arrays.asList(UPDATE_BEFORE, UPDATE_AFTER),
                        Arrays.asList(new Object[] {1, 5, 3}, new Object[] {1, moved, 3}));
        TestingSchemaGetter schemas = new TestingSchemaGetter(1, main.getSchema());
        schemas.updateLatestSchemaInfo(new SchemaInfo(main.getSchema(), 2));
        try (LogRecordReadContext context =
                LogRecordReadContext.createIndexedReadContext(main.getRowType(), 2, schemas)) {
            try (CloseableIterator<LogRecord> iterator =
                    records.batchIterator().next().records(context)) {
                InternalRow before = iterator.next().getRow();
                assertThat(before.getInt(1)).isEqualTo(5);
                assertThat(iterator.next().getRow()).isSameAs(before);
                assertThat(before.getInt(1)).isEqualTo(moved);
            }
            IndexWindowBuilder result = build(buffer, 1, 4096, records, 2, context).get(0);
            assertThat(result.failure).isNull();
            assertThat(result.batches)
                    .extracting(batch -> batch.targetBucket.getBucket())
                    .containsExactlyInAnyOrder(bucket(5), bucket(moved));
            for (IndexBatch batch : result.batches) {
                boolean before = batch.targetBucket.getBucket() == bucket(5);
                assertRecords(batch, index, new int[] {before ? 5 : moved, 1}, before);
            }
            result.close();
        }
    }

    @Test
    void testEmptyBatchAndEarlyTransportLimit() throws Exception {
        assertEmptyWindow(build(buffer, 1, 4096, Collections.emptyList()).get(0));
        try (IndexSendBuffer.Reservation other = buffer.newReservation()) {
            other.allocatePage(4096 - 128);
            Integer[] values = Collections.nCopies(12, 1).toArray(new Integer[0]);
            IndexWindowBuilder result =
                    build(buffer, 1, 80, Collections.nCopies(12, INSERT), values).get(0);
            assertThat(result.failure).isInstanceOf(RecordTooLargeException.class);
            assertThat(buffer.reservedBytes()).isEqualTo(4096 - 128);
        }
        assertThat(buffer.reservedBytes()).isZero();
    }

    @Test
    void testOversizedWindowsReleasePages() throws Exception {
        for (IndexSendBuffer target : Arrays.asList(new IndexSendBuffer(128), buffer)) {
            int moved = movedValue(1);
            int limit = target == buffer ? 64 : 4096;
            List<ChangeType> move = Arrays.asList(UPDATE_BEFORE, UPDATE_AFTER);
            IndexWindowBuilder result = build(target, 1, limit, move, 1, moved).get(0);
            assertThat(result.batches).isEmpty();
            assertThat(result.failure).isInstanceOf(RecordTooLargeException.class);
            assertThat(target.reservedBytes()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = ChangeType.class,
            names = {"UPDATE_BEFORE", "UPDATE_AFTER", "APPEND_ONLY"})
    void testMalformedBatchAbortsAllTargets(ChangeType invalid) {
        assertThatThrownBy(() -> build(buffer, 2, 4096, Arrays.asList(INSERT, invalid), 1, 2))
                .isInstanceOf(CorruptMessageException.class);
        assertThat(buffer.reservedBytes()).isZero();
    }

    private LogRecordReadContext context() {
        return LogRecordReadContext.createIndexedReadContext(main.getRowType(), 1, null);
    }

    private int movedValue(int original) {
        int value = original + 1;
        while (bucket(value) == bucket(original)) {
            value++;
        }
        return value;
    }

    private int bucket(int value) {
        return encoders.get(0).encodeDataEntry(GenericRow.of(1, value, 3)).targetBucket;
    }

    private List<IndexWindowBuilder> build(
            IndexSendBuffer sendBuffer,
            int count,
            long limit,
            List<ChangeType> changes,
            Integer... values)
            throws Exception {
        List<Object[]> rows = new ArrayList<>();
        for (Integer value : values) {
            rows.add(new Object[] {1, value, 3});
        }
        MemoryLogRecords records = createLogRecords(0, main.getRowType(), changes, rows);
        try (LogRecordReadContext context = context()) {
            return build(sendBuffer, count, limit, records, Math.max(1, changes.size()), context);
        }
    }

    private List<IndexWindowBuilder> build(
            IndexSendBuffer sendBuffer,
            int count,
            long limit,
            MemoryLogRecords records,
            long end,
            LogRecordBatch.ReadContext context)
            throws Exception {
        try (IndexSourceReader reader = localLogReader(end, (offset, bytes) -> records.batches())) {
            IndexSourceReader.ReadResult input = reader.read(0, end, 4096).get();
            List<IndexWindowBuilder> targets = new ArrayList<>();
            for (int position = 0; position < count; position++) {
                IndexReplicationWindow window = createWindow(SOURCE, end, (owner, bytes) -> {});
                targets.add(
                        new IndexWindowBuilder(
                                encoders.get(position), window, sendBuffer, 128, limit));
            }
            IndexWindowBuilder.build(SOURCE, context, input, targets, 30000);
            return targets;
        }
    }

    private List<IndexReplicationEncoder> encoders() {
        Map<String, IndexTableInfo> tables = new HashMap<>();
        tables.put("by_pair", derive(main, 2));
        tables.put("by_v_id", derive(main, 1));
        tables.put("by_v", index);
        return IndexReplicationEncoder.createAll(main, SOURCE, tables);
    }

    private static IndexTableInfo derive(TableInfo table, int position) {
        Schema.Index declaration = table.getSchema().getIndexes().get(position);
        return IndexTableInfo.derive(
                table, declaration, 2L + position, 16, Collections.emptyMap(), null);
    }

    private static TableInfo table(boolean partitioned) {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("other", DataTypes.INT());
        TableDescriptor.Builder descriptor = TableDescriptor.builder().distributedBy(1);
        if (partitioned) {
            schema.primaryKey("id", "other");
            descriptor.partitionedBy("other");
        } else {
            schema.primaryKey("id");
        }
        schema.index("by_v", "v");
        if (!partitioned) {
            schema.index(
                    "by_v_id",
                    IndexType.SECONDARY,
                    Arrays.asList("v", "id"),
                    IndexVisibility.ASYNC,
                    null);
            schema.index("by_pair", "v", "other");
        }
        TableDescriptor table = descriptor.schema(schema.build()).build().withReplicationFactor(1);
        return TableInfo.of(TablePath.of("db", "main"), 1, 1, table, "remote", 0, 0);
    }
}
