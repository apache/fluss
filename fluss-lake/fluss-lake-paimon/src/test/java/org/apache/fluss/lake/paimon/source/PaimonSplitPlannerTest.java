/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 *
 */

package org.apache.fluss.lake.paimon.source;

import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSource.PlannerContext;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog.TableNotExistException;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toFlussRowType;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test case for {@link PaimonSplitPlanner}. */
class PaimonSplitPlannerTest extends PaimonSourceTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadProtectionRetainsFilesForRestoredSplit(boolean streaming) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, DEFAULT_TABLE);
        createTable(tablePath, Schema.newBuilder().column("id", DataTypes.INT()).build());
        writeRecord(tablePath, Collections.singletonList(GenericRow.of(1)));
        FileStoreTable table = (FileStoreTable) getTable(tablePath);
        long snapshotId = table.snapshotManager().latestSnapshot().id();

        LakeSource<PaimonSplit> lakeSource = new PaimonLakeSource(table);
        List<PaimonSplit> splits =
                lakeSource.createPlanner(PlannerContext.of(snapshotId, streaming)).plan();
        assertThat(splits).hasSize(1);
        PaimonSplit split = splits.get(0);
        PaimonSplitSerializer serializer = new PaimonSplitSerializer();
        byte[] checkpointedSplit = serializer.serialize(split);
        Path oldFile =
                new Path(
                        split.dataSplit().bucketPath(),
                        split.dataSplit().dataFiles().get(0).fileName());
        assertThat(table.fileIO().exists(oldFile)).isTrue();

        // Replace the file so the new snapshot cannot keep it alive on its own.
        BatchWriteBuilder overwrite = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite writer = overwrite.newWrite();
                BatchTableCommit committer = overwrite.newCommit()) {
            writer.write(GenericRow.of(2));
            committer.commit(writer.prepareCommit());
        }
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();

        assertThat(table.snapshotManager().snapshotExists(snapshotId)).isFalse();
        assertThat(table.fileIO().exists(oldFile)).isEqualTo(streaming);
        if (streaming) {
            assertThat(table.tagManager().tagObjects())
                    .singleElement()
                    .satisfies(
                            entry -> {
                                assertThat(entry.getLeft().id()).isEqualTo(snapshotId);
                                assertThat(entry.getLeft().getTagTimeRetained())
                                        .isEqualTo(Duration.ofDays(1));
                            });
            PaimonSplit restoredSplit =
                    serializer.deserialize(serializer.getVersion(), checkpointedSplit);
            try (CloseableIterator<LogRecord> records =
                    lakeSource.createRecordReader(() -> restoredSplit).read()) {
                assertThat(records.next().getRow().getInt(0)).isEqualTo(1);
                assertThat(records.hasNext()).isFalse();
            }
        } else {
            assertThat(table.tagManager().taggedSnapshots()).isEmpty();
        }
    }

    @Test
    void testBatchSkipsAndStreamingRespectsConfiguredReadTagTtl() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, DEFAULT_TABLE);
        createTable(
                tablePath,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.SCAN_PLAN_AUTO_TAG_FOR_READ_TIME_RETAINED.key(), "6 h")
                        .build());
        writeRecord(tablePath, Collections.singletonList(GenericRow.of(1)));
        FileStoreTable table = (FileStoreTable) getTable(tablePath);
        long snapshotId = table.snapshotManager().latestSnapshot().id();
        LakeSource<PaimonSplit> lakeSource = new PaimonLakeSource(table);

        assertThat(lakeSource.createPlanner(PlannerContext.of(snapshotId, false)).plan())
                .hasSize(1);
        assertThat(table.tagManager().tagObjects()).isEmpty();

        assertThat(lakeSource.createPlanner(PlannerContext.of(snapshotId, true)).plan()).hasSize(1);
        assertThat(table.tagManager().tagObjects())
                .extracting(entry -> entry.getLeft().getTagTimeRetained())
                .containsExactly(Duration.ofHours(6));
    }

    @Test
    void testPlanContinuesWhenReadProtectionTagCannotBeCreated() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, DEFAULT_TABLE);
        createTable(tablePath, Schema.newBuilder().column("id", DataTypes.INT()).build());
        writeRecord(tablePath, Collections.singletonList(GenericRow.of(1)));
        FileStoreTable table = (FileStoreTable) getTable(tablePath);
        long snapshotId = table.snapshotManager().latestSnapshot().id();
        Path tagDirectory = table.tagManager().tagPath("test").getParent();
        table.fileIO().overwriteFileUtf8(tagDirectory, "block tag directory creation");

        LakeSource<PaimonSplit> lakeSource = new PaimonLakeSource(table);
        assertThat(lakeSource.createPlanner(PlannerContext.of(snapshotId, true)).plan()).hasSize(1);
    }

    @Test
    void testPlanForMissingTable() {
        LakeSource<PaimonSplit> lakeSource =
                lakeStorage.createLakeSource(
                        TablePath.of(DEFAULT_DB, DEFAULT_TABLE), DEFAULT_TABLE_CONFIG);

        assertThatThrownBy(() -> lakeSource.createPlanner(() -> 1L).plan())
                .isInstanceOf(RuntimeException.class)
                .hasCauseInstanceOf(TableNotExistException.class);
    }

    @Test
    void testPlan() throws Exception {
        // prepare paimon table
        int bucketNum = 2;
        TablePath tablePath = TablePath.of(DEFAULT_DB, DEFAULT_TABLE);
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("c1", DataTypes.INT())
                        .column("c2", DataTypes.STRING())
                        .column("c3", DataTypes.STRING());
        builder.partitionKeys("c3");
        builder.primaryKey("c1", "c3");
        builder.option(CoreOptions.BUCKET.key(), String.valueOf(bucketNum));
        builder.option(CoreOptions.BUCKET_KEY.key(), "c1");
        createTable(tablePath, builder.build());
        Table table = getTable(tablePath);

        GenericRow record1 =
                GenericRow.of(12, BinaryString.fromString("a"), BinaryString.fromString("A"));
        GenericRow record2 =
                GenericRow.of(13, BinaryString.fromString("a"), BinaryString.fromString("A"));
        writeRecord(tablePath, Arrays.asList(record1, record2));
        Snapshot snapshot = table.latestSnapshot().get();

        LakeSource<PaimonSplit> lakeSource =
                lakeStorage.createLakeSource(tablePath, DEFAULT_TABLE_CONFIG);
        List<PaimonSplit> paimonSplits = lakeSource.createPlanner(snapshot::id).plan();

        List<Split> actualSplits = ((FileStoreTable) table).newScan().plan().splits();

        assertThat(actualSplits).hasSize(paimonSplits.size());
        assertThat(actualSplits)
                .isEqualTo(
                        paimonSplits.stream()
                                .map(PaimonSplit::dataSplit)
                                .collect(Collectors.toList()));
    }

    @Test
    void testPlannerCreatesCorrectSplitsForLogTableWithoutBucketKey() throws Exception {
        // test log table without bucket key
        String tableName = "planner_log_table_without_bucket_key";
        TablePath tablePath = TablePath.of(DEFAULT_DB, tableName);

        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("message", DataTypes.STRING());
        createTable(tablePath, builder.build());
        Table table = getTable(tablePath);

        List<InternalRow> records =
                Arrays.asList(
                        GenericRow.of(1, BinaryString.fromString("msg1")),
                        GenericRow.of(2, BinaryString.fromString("msg2")));
        writeRecord(tablePath, records);

        Snapshot snapshot = table.latestSnapshot().get();

        LakeSource<PaimonSplit> lakeSource =
                lakeStorage.createLakeSource(tablePath, DEFAULT_TABLE_CONFIG);
        List<PaimonSplit> paimonSplits = lakeSource.createPlanner(snapshot::id).plan();

        assertThat(paimonSplits).isNotEmpty();
        for (PaimonSplit split : paimonSplits) {
            assertThat(split.isBucketUnAware()).isTrue();
            assertThat(split.bucket()).isEqualTo(-1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPlanWithFiltersAfterAddingColumn(boolean useProvidedTable) throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, DEFAULT_TABLE);
        createTable(tablePath, Schema.newBuilder().column("id", DataTypes.INT()).build());
        writeRecord(tablePath, Collections.singletonList(GenericRow.of(1)));
        Snapshot snapshot = getTable(tablePath).latestSnapshot().get();

        paimonCatalog.alterTable(
                toPaimon(tablePath),
                Collections.singletonList(SchemaChange.addColumn("added", DataTypes.INT())),
                false);

        LakeSource<PaimonSplit> lakeSource =
                useProvidedTable
                        ? new PaimonLakeSource((FileStoreTable) getTable(tablePath))
                        : lakeStorage.createLakeSource(tablePath, DEFAULT_TABLE_CONFIG);
        PredicateBuilder predicateBuilder =
                new PredicateBuilder(toFlussRowType(getTable(tablePath).rowType()));
        lakeSource.withFilters(
                Collections.singletonList(
                        predicateBuilder.isNull(predicateBuilder.indexOf("added"))));

        // The old row has null for the added column, so its file must not be pruned.
        List<PaimonSplit> splits = lakeSource.createPlanner(snapshot::id).plan();
        assertThat(splits).hasSize(1);
        assertThat(splits.get(0).dataSplit().snapshotId()).isEqualTo(snapshot.id());
        assertThat(splits.get(0).dataSplit().rowCount()).isEqualTo(1);
    }
}
