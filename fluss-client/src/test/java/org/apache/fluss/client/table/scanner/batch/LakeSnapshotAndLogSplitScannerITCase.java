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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.Planner;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.SortedRecordReader;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/** ITCase for {@link LakeSnapshotAndLogSplitScanner}. */
class LakeSnapshotAndLogSplitScannerITCase extends ClientToServerITCaseBase {

    @Test
    void testFinishesWhenLogEndsWithRecord() throws Exception {
        TablePath tablePath = TablePath.of("test_db", "union_read_record_tail");
        long tableId = createPkTable(tablePath, null);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a"));
            writer.flush();

            assertThat(scanToLatest(table, tableId, 1L)).containsExactly("1,a");
        }
    }

    @Test
    void testFinishesWhenLogEndsWithDeletionOfMissingKey() throws Exception {
        TablePath tablePath = TablePath.of("test_db", "union_read_missing_key");
        long tableId = createPkTable(tablePath, null);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a"));
            writer.flush();
            // appends a batch without records, which still takes one offset
            writer.delete(row(2, null));
            writer.flush();

            assertThat(scanToLatest(table, tableId, 2L)).containsExactly("1,a");
        }
    }

    @Test
    void testFinishesWhenLogEndsWithFirstRowDuplicate() throws Exception {
        TablePath tablePath = TablePath.of("test_db", "union_read_first_row");
        long tableId = createPkTable(tablePath, MergeEngineType.FIRST_ROW);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a"));
            writer.flush();
            // FIRST_ROW drops the duplicate and appends a batch without records
            writer.upsert(row(1, "b"));
            writer.flush();

            assertThat(scanToLatest(table, tableId, 2L)).containsExactly("1,a");
        }
    }

    private long createPkTable(TablePath tablePath, @Nullable MergeEngineType mergeEngine)
            throws Exception {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("name", DataTypes.STRING())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1, "id");
        if (mergeEngine != null) {
            builder.property(ConfigOptions.TABLE_MERGE_ENGINE, mergeEngine);
        }
        return createTable(tablePath, builder.build(), true);
    }

    private List<String> scanToLatest(Table table, long tableId, long expectedLatestOffset)
            throws Exception {
        long stoppingOffset =
                admin.listOffsets(
                                table.getTableInfo().getTablePath(),
                                Collections.singletonList(0),
                                new OffsetSpec.LatestSpec())
                        .bucketResult(0)
                        .get();
        assertThat(stoppingOffset).isEqualTo(expectedLatestOffset);

        LakeSnapshotAndLogSplitScanner scanner =
                new LakeSnapshotAndLogSplitScanner(
                        table,
                        new EmptyLakeSource(),
                        null,
                        new TableBucket(tableId, 0),
                        0L,
                        stoppingOffset,
                        null);
        try {
            List<String> rows = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                CloseableIterator<InternalRow> batch = scanner.pollBatch(Duration.ofMillis(200));
                if (batch == null) {
                    return rows;
                }
                while (batch.hasNext()) {
                    InternalRow row = batch.next();
                    rows.add(row.getInt(0) + "," + row.getString(1));
                }
                batch.close();
            }
            throw new AssertionError("The scanner did not finish within 20 seconds.");
        } finally {
            scanner.close();
        }
    }

    /** A lake source without data. */
    private static class EmptyLakeSource implements LakeSource<LakeSplit> {
        private static final long serialVersionUID = 1L;

        @Override
        public void withProject(int[][] project) {}

        @Override
        public void withLimit(int limit) {}

        @Override
        public FilterPushDownResult withFilters(List<Predicate> predicates) {
            return FilterPushDownResult.of(Collections.emptyList(), predicates);
        }

        @Override
        public Planner<LakeSplit> createPlanner(PlannerContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordReader createRecordReader(ReaderContext<LakeSplit> context) {
            return new EmptySortedRecordReader();
        }

        @Override
        public SimpleVersionedSerializer<LakeSplit> getSplitSerializer() {
            throw new UnsupportedOperationException();
        }

        @Override
        public LakeSource<LakeSplit> copy() {
            return new EmptyLakeSource();
        }
    }

    private static class EmptySortedRecordReader implements SortedRecordReader {
        @Override
        public CloseableIterator<LogRecord> read() {
            return CloseableIterator.wrap(Collections.emptyIterator());
        }

        @Override
        public Comparator<InternalRow> order() {
            return Comparator.comparingInt(row -> row.getInt(0));
        }

        @Override
        public void close() {}
    }
}
