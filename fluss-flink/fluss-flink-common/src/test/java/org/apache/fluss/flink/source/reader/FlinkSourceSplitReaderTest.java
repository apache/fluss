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

package org.apache.fluss.flink.source.reader;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanProjection;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.client.write.HashBucketAssigner;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.lake.split.LakeSnapshotAndFlussLogSplit;
import org.apache.fluss.flink.source.metrics.FlinkSourceReaderMetrics;
import org.apache.fluss.flink.source.split.HybridSnapshotLogSplit;
import org.apache.fluss.flink.source.split.KvBatchSplit;
import org.apache.fluss.flink.source.split.LogSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.CompactedKeyEncoder;
import org.apache.fluss.rpc.protocol.ReadMode;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.InstantiationUtils;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.table.api.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.apache.fluss.client.table.scanner.log.LogScanner.EARLIEST_OFFSET;
import static org.apache.fluss.flink.FlinkConnectorOptions.SCAN_FILTER_UNCHANGED_ROW_ENABLED;
import static org.apache.fluss.flink.source.testutils.RecordAndPosAssert.assertThatRecordAndPos;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link FlinkSourceSplitReader}. */
class FlinkSourceSplitReaderTest extends FlinkTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testVariantFieldProjection(boolean shredding) throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "variant_projection");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.VARIANT())
                        .build();
        long tableId =
                createTable(
                        path, TableDescriptor.builder().schema(schema).distributedBy(1).build());
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, shredding);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 1);
        List<Variant> values =
                Arrays.asList(
                        Variant.fromJson("{\"x\":1,\"unused\":10}"),
                        Variant.fromJson("{\"x\":2,\"unused\":20}"),
                        Variant.fromJson("{\"x\":null}"),
                        Variant.fromJson("{}"),
                        null,
                        Variant.fromJson("[1]"),
                        Variant.fromJson("{\"x\":\"changed\"}"));
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < values.size(); i++) {
                writer.append(row(i, values.get(i)));
                // Closing a batch makes the inferred layout available to the next one.
                writer.flush();
            }
        }
        ScanProjection[] selections = {
            ScanProjection.variantField("payload", "x"), ScanProjection.column("id")
        };
        selections =
                InstantiationUtils.deserializeObject(
                        InstantiationUtils.serializeObject(selections),
                        getClass().getClassLoader());
        RowType outputType =
                DataTypes.ROW(
                        DataTypes.FIELD("x_alias", DataTypes.VARIANT()),
                        DataTypes.FIELD("id_alias", DataTypes.INT()));
        LogSplit split = new LogSplit(new TableBucket(tableId, 0), null, 0L, (long) values.size());
        List<String> actual = new ArrayList<>();
        try (FlinkSourceSplitReader reader =
                new FlinkSourceSplitReader(
                        conf,
                        path,
                        ReadMode.HIGH_WATERMARK,
                        outputType,
                        null,
                        selections,
                        null,
                        null,
                        createMockSourceReaderMetrics())) {
            reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(split)));
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        RecordsWithSplitIds<RecordAndPos> records = reader.fetch();
                        try {
                            while (records.nextSplit() != null) {
                                RecordAndPos record;
                                while ((record = records.nextRecordFromSplit()) != null) {
                                    InternalRow value = record.record().getRow();
                                    actual.add(
                                            value.getInt(1)
                                                    + ":"
                                                    + (value.isNullAt(0)
                                                            ? "SQL_NULL"
                                                            : value.getVariant(0).toJson()));
                                }
                            }
                            assertThat(records.finishedSplits()).contains(split.splitId());
                        } finally {
                            records.recycle();
                        }
                    });
        }
        assertThat(actual)
                .containsExactly(
                        "0:1",
                        "1:2",
                        "2:null",
                        "3:SQL_NULL",
                        "4:SQL_NULL",
                        "5:SQL_NULL",
                        "6:\"changed\"");
    }

    @Test
    void testVariantProjectionSchemaValidation() {
        ScanProjection[] selections = {
            ScanProjection.variantField("payload", "x"), ScanProjection.column("id")
        };
        RowType output =
                DataTypes.ROW(
                        DataTypes.FIELD("x_alias", DataTypes.VARIANT()),
                        DataTypes.FIELD("id_alias", DataTypes.INT()));
        assertThatThrownBy(
                        () ->
                                FlinkSourceSplitReader.validateVariantProjection(
                                        DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT())),
                                        output,
                                        selections))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("Missing projected column");
        assertThatThrownBy(
                        () ->
                                FlinkSourceSplitReader.validateVariantProjection(
                                        DataTypes.ROW(
                                                DataTypes.FIELD("payload", DataTypes.STRING()),
                                                DataTypes.FIELD("id", DataTypes.INT())),
                                        output,
                                        selections))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("no longer VARIANT");
        assertThatThrownBy(
                        () ->
                                FlinkSourceSplitReader.validateVariantProjection(
                                        DataTypes.ROW(
                                                DataTypes.FIELD("payload", DataTypes.VARIANT()),
                                                DataTypes.FIELD("id", DataTypes.BIGINT())),
                                        output,
                                        selections))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("type changed");
    }

    @Test
    void testFilterUnchangedUpdates() {
        List<ScanRecord> records =
                Arrays.asList(
                        new ScanRecord(0, 100, ChangeType.INSERT, row(1, "v1")),
                        new ScanRecord(1, 100, ChangeType.UPDATE_BEFORE, row(1, "v1")),
                        new ScanRecord(2, 100, ChangeType.UPDATE_AFTER, row(1, "v1")),
                        new ScanRecord(3, 100, ChangeType.UPDATE_BEFORE, row(1, "v1")),
                        new ScanRecord(4, 100, ChangeType.UPDATE_AFTER, row(1, null)),
                        new ScanRecord(5, 100, ChangeType.DELETE, row(1, null)),
                        new ScanRecord(6, 100, ChangeType.UPDATE_BEFORE, row(2, null)),
                        new ScanRecord(7, 100, ChangeType.UPDATE_AFTER, row(2, null)));
        List<RecordAndPos> actual = new ArrayList<>();
        try (CloseableIterator<RecordAndPos> iterator =
                FlinkSourceSplitReader.toRecordAndPos(
                        records,
                        Long.MAX_VALUE,
                        ProjectedRowEquality.create(
                                RowType.of(DataTypes.INT(), DataTypes.STRING())))) {
            iterator.forEachRemaining(actual::add);
        }
        assertThat(actual)
                .containsExactly(
                        new RecordAndPos(records.get(0)),
                        RecordAndPos.filteredUpdate(records.get(2)),
                        new RecordAndPos(records.get(3)),
                        new RecordAndPos(records.get(4)),
                        new RecordAndPos(records.get(5)),
                        RecordAndPos.filteredUpdate(records.get(7)));

        actual.clear();
        try (CloseableIterator<RecordAndPos> iterator =
                FlinkSourceSplitReader.toRecordAndPos(records, Long.MAX_VALUE, null)) {
            iterator.forEachRemaining(actual::add);
        }
        assertThat(actual).allMatch(record -> !record.skipEmission());
        assertThat(actual).extracting(RecordAndPos::record).containsExactlyElementsOf(records);
    }

    @Test
    void testDoNotFilterIncompleteUpdates() {
        ScanRecord before = new ScanRecord(0, 100, ChangeType.UPDATE_BEFORE, row(1));
        ScanRecord after = new ScanRecord(1, 100, ChangeType.UPDATE_AFTER, row(1));
        ScanRecord nonConsecutiveAfter = new ScanRecord(2, 100, ChangeType.UPDATE_AFTER, row(1));
        for (List<ScanRecord> records :
                Arrays.asList(
                        Collections.singletonList(before),
                        Collections.singletonList(after),
                        Arrays.asList(before, nonConsecutiveAfter))) {
            List<RecordAndPos> actual = new ArrayList<>();
            try (CloseableIterator<RecordAndPos> iterator =
                    FlinkSourceSplitReader.toRecordAndPos(
                            records,
                            Long.MAX_VALUE,
                            ProjectedRowEquality.create(RowType.of(DataTypes.INT())))) {
                iterator.forEachRemaining(actual::add);
            }
            assertThat(actual).allMatch(record -> !record.skipEmission());
            assertThat(actual).extracting(RecordAndPos::record).containsExactlyElementsOf(records);
        }

        TableBucket bucket = new TableBucket(1, 0);
        FlinkRecordsWithSplitIds splitRecords =
                new FlinkRecordsWithSplitIds(
                        "split",
                        bucket,
                        FlinkSourceSplitReader.toRecordAndPos(
                                Arrays.asList(before, after),
                                1,
                                ProjectedRowEquality.create(RowType.of(DataTypes.INT()))));
        splitRecords.setTableBucketStoppingOffset(bucket, 1);
        assertThat(splitRecords.nextSplit()).isEqualTo("split");
        assertThat(splitRecords.nextRecordFromSplit()).isEqualTo(new RecordAndPos(before));
        assertThat(splitRecords.nextRecordFromSplit()).isNull();
        splitRecords.recycle();
    }

    @Test
    void testFilterUnchangedNestedValues() {
        RowType projectedType =
                RowType.of(
                        DataTypes.BYTES(),
                        DataTypes.ARRAY(DataTypes.INT()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.BYTES()),
                        RowType.of(DataTypes.INT(), DataTypes.INT()));
        List<ScanRecord> records =
                Arrays.asList(
                        new ScanRecord(
                                0,
                                100,
                                ChangeType.UPDATE_BEFORE,
                                row(
                                        new byte[] {1, 2},
                                        new GenericArray(new int[] {3, 4}),
                                        GenericMap.of(
                                                BinaryString.fromString("key"), new byte[] {5}),
                                        row(6, null))),
                        new ScanRecord(
                                1,
                                100,
                                ChangeType.UPDATE_AFTER,
                                row(
                                        new byte[] {1, 2},
                                        new GenericArray(new int[] {3, 4}),
                                        GenericMap.of(
                                                BinaryString.fromString("key"), new byte[] {5}),
                                        row(6, null))));
        try (CloseableIterator<RecordAndPos> iterator =
                FlinkSourceSplitReader.toRecordAndPos(
                        records, Long.MAX_VALUE, ProjectedRowEquality.create(projectedType))) {
            assertThat(iterator.next()).isEqualTo(RecordAndPos.filteredUpdate(records.get(1)));
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, 0", "false, 2", "false, 3", "true, 0", "true, 2", "true, 3"})
    void testFilterUnchangedUpdatesFromConfiguration(boolean enabled, int projectedColumnCount)
            throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "configured_projected_updates");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("age", DataTypes.INT())
                        .primaryKey("id")
                        .build();
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder().schema(schema).distributedBy(1).build());
        writeRows(
                conn,
                tablePath,
                Arrays.asList(row(1, "v1", 10), row(1, "v1", 20), row(1, "v1", 20)),
                false);
        Configuration sourceConf = new Configuration(clientConf);
        sourceConf.setBoolean(SCAN_FILTER_UNCHANGED_ROW_ENABLED.key(), enabled);
        int[] projectedFields =
                projectedColumnCount == 0
                        ? null
                        : Arrays.copyOf(new int[] {0, 1, 2}, projectedColumnCount);
        RowType sourceOutputType =
                projectedFields == null
                        ? schema.getRowType()
                        : schema.getRowType().project(projectedFields);
        LogSplit split = new LogSplit(new TableBucket(tableId, 0), null, 0L, 5L);
        List<RecordAndPos> actual = new ArrayList<>();
        try (FlinkSourceSplitReader splitReader =
                new FlinkSourceSplitReader(
                        sourceConf,
                        tablePath,
                        ReadMode.HIGH_WATERMARK,
                        sourceOutputType,
                        projectedFields,
                        null,
                        null,
                        null,
                        createMockSourceReaderMetrics())) {
            splitReader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(split)));
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        RecordsWithSplitIds<RecordAndPos> records = splitReader.fetch();
                        try {
                            while (records.nextSplit() != null) {
                                RecordAndPos record;
                                while ((record = records.nextRecordFromSplit()) != null) {
                                    actual.add(record);
                                }
                            }
                            assertThat(records.finishedSplits()).contains(split.splitId());
                        } finally {
                            records.recycle();
                        }
                    });
        }
        if (enabled && projectedColumnCount == 2) {
            assertThat(actual)
                    .extracting(RecordAndPos::skipEmission)
                    .containsExactly(false, true, true);
            assertThat(actual)
                    .extracting(record -> record.record().logOffset())
                    .containsExactly(0L, 2L, 4L);
        } else if (enabled) {
            assertThat(actual)
                    .extracting(RecordAndPos::skipEmission)
                    .containsExactly(false, false, false, true);
            assertThat(actual)
                    .extracting(record -> record.record().logOffset())
                    .containsExactly(0L, 1L, 2L, 4L);
        } else {
            assertThat(actual).hasSize(5).allMatch(record -> !record.skipEmission());
            assertThat(actual)
                    .extracting(record -> record.record().logOffset())
                    .containsExactly(0L, 1L, 2L, 3L, 4L);
        }
    }

    @Test
    void testSanityCheck() throws Exception {
        TablePath tablePath1 = tableNames.tablePath(DEFAULT_DB, "test1");
        Schema schema1 =
                Schema.newBuilder()
                        .primaryKey("id")
                        .column("id", DataTypes.BIGINT())
                        .column("name", DataTypes.STRING())
                        .column("age", DataTypes.INT())
                        .build();
        TableDescriptor descriptor1 = TableDescriptor.builder().schema(schema1).build();
        createTable(tablePath1, descriptor1);

        assertThatThrownBy(
                        () ->
                                new FlinkSourceSplitReader(
                                        clientConf,
                                        tablePath1,
                                        ReadMode.HIGH_WATERMARK,
                                        DataTypes.ROW(
                                                DataTypes.FIELD(
                                                        "id", DataTypes.BIGINT().copy(false)),
                                                DataTypes.FIELD("name", DataTypes.STRING())),
                                        new int[] {1, 0},
                                        null,
                                        null,
                                        null,
                                        createMockSourceReaderMetrics()))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "The Flink query schema is not matched to Fluss table schema. \n"
                                + "Flink query schema: ROW<`id` BIGINT NOT NULL, `name` STRING>\n"
                                + "Fluss table schema: ROW<`name` STRING, `id` BIGINT NOT NULL> (projection [1, 0])");

        assertThatThrownBy(
                        () ->
                                new FlinkSourceSplitReader(
                                        clientConf,
                                        tablePath1,
                                        ReadMode.HIGH_WATERMARK,
                                        DataTypes.ROW(
                                                DataTypes.FIELD("name2", DataTypes.STRING()),
                                                DataTypes.FIELD("id", DataTypes.BIGINT())),
                                        null,
                                        null,
                                        null,
                                        null,
                                        createMockSourceReaderMetrics()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field name2 does not exist in the row type.");

        FlinkSourceSplitReader flinkSourceSplitReader =
                new FlinkSourceSplitReader(
                        clientConf,
                        tablePath1,
                        ReadMode.HIGH_WATERMARK,
                        DataTypes.ROW(
                                DataTypes.FIELD("name", DataTypes.STRING()),
                                DataTypes.FIELD("id", DataTypes.BIGINT().copy(false))),
                        null,
                        null,
                        null,
                        null,
                        createMockSourceReaderMetrics());
        assertThat(flinkSourceSplitReader.getProjectedFields()).isNull();
    }

    @Test
    void testHandleHybridSnapshotLogSplitChangesAndFetch() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-only-snapshot-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, DEFAULT_PK_TABLE_SCHEMA.getRowType())) {

            // no any records
            List<SourceSplitBase> hybridSnapshotLogSplits = new ArrayList<>();
            Map<String, List<RecordAndPos>> expectedRecords = new HashMap<>();
            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader,
                    hybridSnapshotLogSplits,
                    expectedRecords,
                    DEFAULT_PK_TABLE_SCHEMA.getRowType());

            // now, write some records into the table
            Map<TableBucket, List<InternalRow>> rows = putRows(tableId, tablePath, 10);

            // check the expected records
            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

            hybridSnapshotLogSplits = getHybridSnapshotLogSplits(tablePath);

            expectedRecords = constructRecords(rows);

            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader,
                    hybridSnapshotLogSplits,
                    expectedRecords,
                    DEFAULT_PK_TABLE_SCHEMA.getRowType());
        }
    }

    @Test
    void testTableIdChange() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-only-snapshot-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, DEFAULT_PK_TABLE_SCHEMA.getRowType())) {
            assertThatThrownBy(
                            () ->
                                    splitReader.handleSplitsChanges(
                                            new SplitsAddition<>(
                                                    Collections.singletonList(
                                                            new LogSplit(
                                                                    new TableBucket(tableId + 1, 0),
                                                                    null,
                                                                    0)))))
                    .hasMessageContaining(
                            "Table ID mismatch: expected "
                                    + tableId
                                    + ", but split contains "
                                    + (tableId + 1)
                                    + " for table '"
                                    + tablePath
                                    + "'. "
                                    + "This usually happens when a table with the same name was dropped and recreated between job runs, "
                                    + "causing metadata inconsistency. To resolve this, please restart the job **without** using "
                                    + "the previous savepoint or checkpoint.");
        }
    }

    private Map<String, List<RecordAndPos>> constructRecords(
            Map<TableBucket, List<InternalRow>> rows) {
        Map<String, List<RecordAndPos>> expectedRecords = new HashMap<>();
        for (Map.Entry<TableBucket, List<InternalRow>> bucketRowsEntry : rows.entrySet()) {
            TableBucket tb = bucketRowsEntry.getKey();
            String splitId = toHybridSnapshotLogSplitId(tb);
            List<RecordAndPos> records = new ArrayList<>(bucketRowsEntry.getValue().size());
            List<InternalRow> kvRows = bucketRowsEntry.getValue();
            int currentReadRecords = 1;
            for (InternalRow row : kvRows) {
                records.add(new RecordAndPos(new ScanRecord(row), currentReadRecords++));
            }
            expectedRecords.put(splitId, records);
        }
        return expectedRecords;
    }

    @Test
    void testHandleLogSplitChangesAndFetch() throws Exception {
        final Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();

        final TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1).build();
        TablePath tablePath1 = tableNames.tablePath(DEFAULT_DB, "test-only-log-table");
        long tableId = createTable(tablePath1, tableDescriptor);

        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath1, schema.getRowType())) {

            // no any records
            List<SourceSplitBase> logSplits = new ArrayList<>();
            Map<String, List<RecordAndPos>> expectedRecords = new HashMap<>();
            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader, logSplits, expectedRecords, schema.getRowType());

            // now, write some records into the table
            List<InternalRow> internalRows = appendRows(tablePath1, 5);
            List<RecordAndPos> expected = new ArrayList<>(internalRows.size());
            for (int i = 0; i < internalRows.size(); i++) {
                expected.add(
                        new RecordAndPos(
                                new ScanRecord(i, i, ChangeType.APPEND_ONLY, internalRows.get(i))));
            }

            TableBucket tableBucket = new TableBucket(tableId, 0);
            String splitId = toLogSplitId(tableBucket);
            expectedRecords.put(splitId, expected);

            logSplits.add(new LogSplit(tableBucket, null, 0L));

            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader, logSplits, expectedRecords, schema.getRowType());
        }
    }

    @Test
    void testPendingRecordsMetric() throws Exception {
        int recordsPerBucket = 5;
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-pending-records-metric");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(schema)
                                .distributedBy(DEFAULT_BUCKET_NUM)
                                .build());
        FLUSS_CLUSTER_EXTENSION.waitUntilTableReady(tableId);
        // Keep each row in a separate log batch so each fetch leaves observable lag behind.
        appendRowsInSeparateBatches(tablePath, recordsPerBucket * DEFAULT_BUCKET_NUM);

        Configuration sourceConf = new Configuration(clientConf);
        sourceConf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        sourceConf.setString(
                ConfigOptions.CLIENT_SCANNER_LOG_FETCH_MAX_BYTES_FOR_BUCKET.key(), "1b");
        MetricListener metricListener = new MetricListener();
        FlinkSourceReaderMetrics sourceReaderMetrics =
                new FlinkSourceReaderMetrics(
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));

        FlinkSourceSplitReader splitReader =
                new FlinkSourceSplitReader(
                        sourceConf,
                        tablePath,
                        ReadMode.HIGH_WATERMARK,
                        schema.getRowType(),
                        null,
                        null,
                        null,
                        null,
                        sourceReaderMetrics);
        boolean splitReaderClosed = false;
        try {
            // the metric is registered when the split reader creates the log scanner, and reports
            // 0 before anything is fetched
            Optional<Gauge<Long>> pendingRecords =
                    metricListener.getGauge(MetricNames.PENDING_RECORDS);
            assertThat(pendingRecords).isPresent();
            assertThat((long) pendingRecords.get().getValue()).isEqualTo(0L);

            LogSplit firstStreamingSplit = new LogSplit(new TableBucket(tableId, 0), null, 0L);
            LogSplit secondStreamingSplit = new LogSplit(new TableBucket(tableId, 1), null, 0L);
            LogSplit boundedSplit = new LogSplit(new TableBucket(tableId, 2), null, 0L, 1L);
            List<SourceSplitBase> logSplits =
                    Arrays.asList(firstStreamingSplit, secondStreamingSplit, boundedSplit);
            splitReader.handleSplitsChanges(new SplitsAddition<>(logSplits));
            // Assigned buckets have no known high watermark until their first fetch completes.
            assertThat((long) pendingRecords.get().getValue()).isEqualTo(0L);

            Map<String, Integer> fetchedRowsBySplit = new HashMap<>();
            Set<String> finishedSplits = new HashSet<>();
            long startTimeNanos = System.nanoTime();
            while (fetchedRowsBySplit.getOrDefault(firstStreamingSplit.splitId(), 0)
                            < recordsPerBucket
                    || fetchedRowsBySplit.getOrDefault(secondStreamingSplit.splitId(), 0)
                            < recordsPerBucket
                    || !finishedSplits.contains(boundedSplit.splitId())) {
                assertThat(System.nanoTime() - startTimeNanos)
                        .as(
                                "Timed out consuming splits: fetched rows %s, finished splits %s",
                                fetchedRowsBySplit, finishedSplits)
                        .isLessThan(Duration.ofMinutes(1).toNanos());
                RecordsWithSplitIds<RecordAndPos> records = splitReader.fetch();
                int rowsInFetch = 0;
                String splitId = records.nextSplit();
                while (splitId != null) {
                    while (records.nextRecordFromSplit() != null) {
                        rowsInFetch++;
                        fetchedRowsBySplit.put(
                                splitId, fetchedRowsBySplit.getOrDefault(splitId, 0) + 1);
                    }
                    splitId = records.nextSplit();
                }
                finishedSplits.addAll(records.finishedSplits());
                records.recycle();

                if (rowsInFetch > 0) {
                    int firstStreamingFetched =
                            fetchedRowsBySplit.getOrDefault(firstStreamingSplit.splitId(), 0);
                    int secondStreamingFetched =
                            fetchedRowsBySplit.getOrDefault(secondStreamingSplit.splitId(), 0);

                    // The aggregate gauge sums the lag of every subscribed scanner. A bucket only
                    // contributes a non-zero lag once its high watermark has been observed, which
                    // happens on the fetch that returns its first record. The two streaming
                    // buckets are polled fairly and drained one record at a time (max poll records
                    // is 1), so they are not guaranteed to be partially consumed at the same
                    // time; only assert the aggregate once both have reported a record and thus
                    // both high watermarks are known.
                    if (firstStreamingFetched > 0 && secondStreamingFetched > 0) {
                        assertThat(firstStreamingFetched).isLessThanOrEqualTo(recordsPerBucket);
                        assertThat(secondStreamingFetched).isLessThanOrEqualTo(recordsPerBucket);
                        assertThat((long) pendingRecords.get().getValue())
                                .isEqualTo(
                                        2L * recordsPerBucket
                                                - firstStreamingFetched
                                                - secondStreamingFetched);
                    }
                }
            }

            assertThat(fetchedRowsBySplit.get(boundedSplit.splitId())).isEqualTo(1);
            assertThat(recordsPerBucket - fetchedRowsBySplit.get(boundedSplit.splitId()))
                    .isPositive();
            // The bounded bucket was unassigned with records still unread, so only the two fully
            // consumed streaming buckets contribute to the final value.
            assertThat((long) pendingRecords.get().getValue()).isEqualTo(0L);

            // Closing a scanner with unread records must remove its gauge from the aggregate.
            appendRowsInSeparateBatches(tablePath, recordsPerBucket * DEFAULT_BUCKET_NUM);
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        RecordsWithSplitIds<RecordAndPos> records = splitReader.fetch();
                        records.recycle();
                        assertThat((long) pendingRecords.get().getValue()).isPositive();
                    });

            splitReaderClosed = true;
            splitReader.close();
            assertThat((long) pendingRecords.get().getValue()).isZero();
        } finally {
            if (!splitReaderClosed) {
                splitReader.close();
            }
        }
    }

    @Test
    void testHandleMixSnapshotLogSplitChangesAndFetch() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-mix-snapshot-log-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);

        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, DEFAULT_PK_TABLE_SCHEMA.getRowType())) {

            // now, write some records into the table
            Map<TableBucket, List<InternalRow>> rows = putRows(tableId, tablePath, 10);

            // check the expected records
            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshot(tablePath);

            List<SourceSplitBase> totalSplits =
                    new ArrayList<>(getHybridSnapshotLogSplits(tablePath));
            // construct expected records for snapshot;
            Map<String, List<RecordAndPos>> expectedRecords = constructRecords(rows);

            // now, put data again;
            Map<TableBucket, Integer> bucketOffsets = new HashMap<>();
            for (int bucket = 0; bucket < DEFAULT_BUCKET_NUM; bucket++) {
                LogSplit logSplit =
                        new LogSplit(
                                new TableBucket(tableId, bucket),
                                null,
                                rows.get(new TableBucket(tableId, bucket)).size());
                // add log splits
                totalSplits.add(logSplit);
                bucketOffsets.put(
                        new TableBucket(tableId, bucket),
                        rows.get(new TableBucket(tableId, bucket)).size());
            }

            putRows(tableId, tablePath, 10);

            // add record to expected records for log,
            // should contain -U,+U
            for (Map.Entry<TableBucket, List<InternalRow>> bucketRowsEntry : rows.entrySet()) {
                TableBucket tb = bucketRowsEntry.getKey();
                String splitId = toLogSplitId(tb);
                List<RecordAndPos> records = new ArrayList<>(2 * bucketRowsEntry.getValue().size());
                List<InternalRow> kvRows = bucketRowsEntry.getValue();
                int offset = bucketOffsets.get(tb);
                for (InternalRow row : kvRows) {
                    records.add(
                            new RecordAndPos(
                                    new ScanRecord(offset++, -1, ChangeType.UPDATE_BEFORE, row)));

                    records.add(
                            new RecordAndPos(
                                    new ScanRecord(offset++, -1, ChangeType.UPDATE_AFTER, row)));
                }
                expectedRecords.put(splitId, records);
            }

            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader,
                    totalSplits,
                    expectedRecords,
                    DEFAULT_PK_TABLE_SCHEMA.getRowType());
        }
    }

    @Test
    void testHandleKvBatchSplitChangesAndFetch() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-kv-batch-split-table");
        long tableId = createTable(tablePath, DEFAULT_PK_TABLE_DESCRIPTOR);
        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, DEFAULT_PK_TABLE_SCHEMA.getRowType())) {
            Map<TableBucket, List<InternalRow>> rows = putRows(tableId, tablePath, 10);

            List<SourceSplitBase> splits = new ArrayList<>();
            for (TableBucket bucket : rows.keySet()) {
                splits.add(new KvBatchSplit(bucket, null));
            }

            Map<String, List<RecordAndPos>> expectedRecords = new HashMap<>();
            for (Map.Entry<TableBucket, List<InternalRow>> e : rows.entrySet()) {
                String splitId = new KvBatchSplit(e.getKey(), null).splitId();
                List<RecordAndPos> records = new ArrayList<>(e.getValue().size());
                int pos = 1;
                for (InternalRow row : e.getValue()) {
                    records.add(new RecordAndPos(new ScanRecord(row), pos++));
                }
                expectedRecords.put(splitId, records);
            }

            assignSplitsAndFetchUntilRetrieveRecords(
                    splitReader, splits, expectedRecords, DEFAULT_PK_TABLE_SCHEMA.getRowType());
        }
    }

    @Test
    void testNoSubscribedBucket() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-no-subscribe-bucket-table");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();
        final TableDescriptor tableDescriptor =
                TableDescriptor.builder().schema(schema).distributedBy(1).build();
        createTable(tablePath, tableDescriptor);

        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, schema.getRowType())) {
            // fetch shouldn't throw exception
            RecordsWithSplitIds<RecordAndPos> records = splitReader.fetch();
            assertThat(records.nextSplit()).isNull();
        }
    }

    @Test
    void testSubscribeEmptySplits() throws Exception {
        TablePath tablePath = tableNames.tablePath(DEFAULT_DB, "test-subscribe-empty-splits");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder().schema(schema).distributedBy(3).build());

        // create empty splits, including a split starting from EARLIEST_OFFSET
        LogSplit split1 = new LogSplit(new TableBucket(tableId, 0), null, 0, 0);
        LogSplit split2 = new LogSplit(new TableBucket(tableId, 1), null, 0, 0);
        LogSplit split3 = new LogSplit(new TableBucket(tableId, 2), null, EARLIEST_OFFSET, 0);
        List<SourceSplitBase> subscribeSplits = Arrays.asList(split1, split2, split3);

        try (FlinkSourceSplitReader splitReader =
                createSplitReader(tablePath, schema.getRowType())) {
            splitReader.handleSplitsChanges(new SplitsAddition<>(subscribeSplits));

            // fetch records
            RecordsWithSplitIds<RecordAndPos> records = splitReader.fetch();
            // all empty splits should finish without subscribing to the log
            assertThat(records.finishedSplits())
                    .containsExactlyInAnyOrder(
                            split1.splitId(), split2.splitId(), split3.splitId());
        }
    }

    @Test
    void testPauseAndResumeLogSplit() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test-pause-resume-log-split");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder().schema(schema).distributedBy(1).build());
        appendRows(tablePath, 10);

        // one record per poll, so the scanner still holds fetched records when the split pauses
        Configuration sourceConf = new Configuration(clientConf);
        sourceConf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        LogSplit split = new LogSplit(new TableBucket(tableId, 0), null, 0L);

        try (FlinkSourceSplitReader splitReader =
                new FlinkSourceSplitReader(
                        sourceConf,
                        tablePath,
                        schema.getRowType(),
                        null,
                        null,
                        null,
                        createMockSourceReaderMetrics())) {
            assignSplits(splitReader, Collections.singletonList(split));
            List<Long> offsets = fetchOffsets(splitReader, split.splitId(), 3);

            splitReader.pauseOrResumeSplits(
                    Collections.singletonList(split), Collections.emptyList());
            splitReader.wakeUp();
            RecordsWithSplitIds<RecordAndPos> whilePaused = splitReader.fetch();
            assertThat(whilePaused.nextSplit()).isNull();
            whilePaused.recycle();

            splitReader.pauseOrResumeSplits(
                    Collections.emptyList(), Collections.singletonList(split));
            offsets.addAll(fetchOffsets(splitReader, split.splitId(), 10 - offsets.size()));

            assertThat(offsets).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
        }
    }

    @Test
    void testPauseOneOfTwoLogSplitsWhileTheOtherKeepsPolling() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .build();
        TablePath tablePath = TablePath.of(DEFAULT_DB, "test-pause-one-of-two-log-splits");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder().schema(schema).distributedBy(2, "id").build());
        appendRows(tablePath, 40);
        Map<Integer, Long> endOffsets =
                admin.listOffsets(tablePath, Arrays.asList(0, 1), new OffsetSpec.LatestSpec())
                        .all()
                        .get();
        assertThat(endOffsets.values()).allSatisfy(end -> assertThat(end).isGreaterThan(3L));

        // one record per poll, so the scanner still holds fetched records when a split pauses
        Configuration sourceConf = new Configuration(clientConf);
        sourceConf.setInt(ConfigOptions.CLIENT_SCANNER_LOG_MAX_POLL_RECORDS, 1);
        LogSplit pausedSplit = new LogSplit(new TableBucket(tableId, 0), null, 0L);
        LogSplit runningSplit = new LogSplit(new TableBucket(tableId, 1), null, 0L);

        try (FlinkSourceSplitReader splitReader =
                new FlinkSourceSplitReader(
                        sourceConf,
                        tablePath,
                        schema.getRowType(),
                        null,
                        null,
                        null,
                        createMockSourceReaderMetrics())) {
            assignSplits(splitReader, Arrays.asList(pausedSplit, runningSplit));
            Map<String, List<Long>> offsets = new HashMap<>();
            fetchOffsetsUntil(splitReader, offsets, pausedSplit.splitId(), 2);

            // the running split keeps polling, so the scanner drops what it buffered for the
            // paused bucket and has to fetch it again after the resume
            splitReader.pauseOrResumeSplits(
                    Collections.singletonList(pausedSplit), Collections.emptyList());
            int readBeforePause = offsets.get(pausedSplit.splitId()).size();
            fetchOffsetsUntil(
                    splitReader, offsets, runningSplit.splitId(), endOffsets.get(1).intValue());
            assertThat(offsets.get(pausedSplit.splitId())).hasSize(readBeforePause);

            splitReader.pauseOrResumeSplits(
                    Collections.emptyList(), Collections.singletonList(pausedSplit));
            fetchOffsetsUntil(
                    splitReader, offsets, pausedSplit.splitId(), endOffsets.get(0).intValue());

            assertThat(offsets.get(pausedSplit.splitId()))
                    .containsExactlyElementsOf(offsetRange(endOffsets.get(0)));
            assertThat(offsets.get(runningSplit.splitId()))
                    .containsExactlyElementsOf(offsetRange(endOffsets.get(1)));
        }
    }

    // ------------------

    private List<Long> fetchOffsets(FlinkSourceSplitReader reader, String splitId, int count)
            throws IOException {
        List<Long> offsets = new ArrayList<>();
        for (int fetches = 0; offsets.size() < count; fetches++) {
            assertThat(fetches).as("fetches to read %s records", count).isLessThan(100);
            RecordsWithSplitIds<RecordAndPos> records = reader.fetch();
            for (String id = records.nextSplit(); id != null; id = records.nextSplit()) {
                assertThat(id).isEqualTo(splitId);
                RecordAndPos record;
                while ((record = records.nextRecordFromSplit()) != null) {
                    offsets.add(record.record().logOffset());
                }
            }
            records.recycle();
        }
        return offsets;
    }

    private static List<Long> offsetRange(long end) {
        List<Long> offsets = new ArrayList<>();
        for (long offset = 0; offset < end; offset++) {
            offsets.add(offset);
        }
        return offsets;
    }

    private void fetchOffsetsUntil(
            FlinkSourceSplitReader reader,
            Map<String, List<Long>> offsetsBySplit,
            String splitId,
            int count)
            throws IOException {
        for (int fetches = 0;
                offsetsBySplit.getOrDefault(splitId, Collections.emptyList()).size() < count;
                fetches++) {
            assertThat(fetches)
                    .as("fetches to read %s records of %s", count, splitId)
                    .isLessThan(500);
            RecordsWithSplitIds<RecordAndPos> records = reader.fetch();
            for (String id = records.nextSplit(); id != null; id = records.nextSplit()) {
                RecordAndPos record;
                while ((record = records.nextRecordFromSplit()) != null) {
                    offsetsBySplit
                            .computeIfAbsent(id, k -> new ArrayList<>())
                            .add(record.record().logOffset());
                }
            }
            records.recycle();
        }
    }

    private void assignSplitsAndFetchUntilRetrieveRecords(
            FlinkSourceSplitReader reader,
            List<SourceSplitBase> splits,
            Map<String, List<RecordAndPos>> expectedRecords,
            RowType rowType)
            throws IOException {

        // assign the splits to the reader
        assignSplits(reader, splits);

        Map<String, List<RecordAndPos>> splitConsumedRecords = new HashMap<>();
        Set<String> expectedSnapshotPhaseFinishedSplits = new HashSet<>();
        for (SourceSplitBase split : splits) {
            boolean isUnfinishedStreamingHybridSplit =
                    split.isHybridSnapshotLogSplit()
                            && !split.asHybridSnapshotLogSplit().isBatch()
                            && !split.asHybridSnapshotLogSplit().isSnapshotFinished();
            boolean isUnfinishedStreamingLakeSplit =
                    split instanceof LakeSnapshotAndFlussLogSplit
                            && ((LakeSnapshotAndFlussLogSplit) split).isStreaming()
                            && !((LakeSnapshotAndFlussLogSplit) split).isLakeSplitFinished();
            if (isUnfinishedStreamingHybridSplit || isUnfinishedStreamingLakeSplit) {
                expectedSnapshotPhaseFinishedSplits.add(split.splitId());
            }
        }
        Set<String> snapshotPhaseFinishedSplits = new HashSet<>();
        Set<String> finishedSplits = new HashSet<>();

        while (finishedSplits.size() < splits.size()) {
            RecordsWithSplitIds<RecordAndPos> recordsBySplitIds = reader.fetch();
            String splitId = recordsBySplitIds.nextSplit();
            while (splitId != null) {
                // Collect the records in this split.
                List<RecordAndPos> splitFetch = new ArrayList<>();
                RecordAndPos record;
                while ((record = recordsBySplitIds.nextRecordFromSplit()) != null) {
                    if (record.isSnapshotPhaseFinished()) {
                        assertThat(record.record()).isNull();
                        assertThat(expectedSnapshotPhaseFinishedSplits).contains(splitId);
                        assertThat(snapshotPhaseFinishedSplits.add(splitId))
                                .as("only one snapshot phase finished marker per split")
                                .isTrue();
                    } else {
                        splitFetch.add(
                                new RecordAndPos(record.record(), record.readRecordsCount()));
                    }
                }

                splitConsumedRecords
                        .computeIfAbsent(splitId, k -> new ArrayList<>())
                        .addAll(splitFetch);

                // if records retrieved from this split is greater or equal to expected records,
                // it means we should stop read
                if (splitConsumedRecords.getOrDefault(splitId, Collections.emptyList()).size()
                                >= expectedRecords.get(splitId).size()
                        && (!expectedSnapshotPhaseFinishedSplits.contains(splitId)
                                || snapshotPhaseFinishedSplits.contains(splitId))) {
                    finishedSplits.add(splitId);
                }
                splitId = recordsBySplitIds.nextSplit();
            }
            recordsBySplitIds.recycle();
        }

        assertThat(snapshotPhaseFinishedSplits)
                .containsExactlyInAnyOrderElementsOf(expectedSnapshotPhaseFinishedSplits);

        // now, verify the records consumed from each split.
        verifyConsumedRecords(splitConsumedRecords, expectedRecords, rowType);
    }

    private void verifyConsumedRecords(
            Map<String, List<RecordAndPos>> actualRecords,
            Map<String, List<RecordAndPos>> expectedRecords,
            RowType rowType) {
        assertThat(actualRecords.size()).isEqualTo(expectedRecords.size());
        for (Map.Entry<String, List<RecordAndPos>> splitRecordsEntry : actualRecords.entrySet()) {
            List<RecordAndPos> actualSplitRecords = splitRecordsEntry.getValue();
            List<RecordAndPos> expectedRecordsForSplit =
                    expectedRecords.get(splitRecordsEntry.getKey());

            assertThat(actualSplitRecords.size()).isEqualTo(expectedRecordsForSplit.size());

            for (int i = 0; i < actualSplitRecords.size(); i++) {
                RecordAndPos actualRecord = actualSplitRecords.get(i);
                RecordAndPos expectedRecord = expectedRecordsForSplit.get(i);
                assertThatRecordAndPos(actualRecord).withSchema(rowType).isEqualTo(expectedRecord);
            }
        }
    }

    private void assignSplits(FlinkSourceSplitReader splitReader, List<SourceSplitBase> splits) {
        SplitsChange<SourceSplitBase> splitsChange = new SplitsAddition<>(splits);
        splitReader.handleSplitsChanges(splitsChange);
    }

    private FlinkSourceSplitReader createSplitReader(TablePath tablePath, RowType rowType) {
        return new FlinkSourceSplitReader(
                clientConf,
                tablePath,
                ReadMode.HIGH_WATERMARK,
                rowType,
                null,
                null,
                null,
                null,
                createMockSourceReaderMetrics());
    }

    private FlinkSourceReaderMetrics createMockSourceReaderMetrics() {
        MetricListener metricListener = new MetricListener();
        return new FlinkSourceReaderMetrics(
                InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
    }

    private Map<TableBucket, List<InternalRow>> putRows(long tableId, TablePath tablePath, int rows)
            throws Exception {
        Map<TableBucket, List<InternalRow>> rowsByBuckets = new HashMap<>();
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter upsertWriter = table.newUpsert().createWriter();
            for (int i = 0; i < rows; i++) {
                InternalRow row = row(i, "v" + i);
                upsertWriter.upsert(row);
                TableBucket tableBucket = new TableBucket(tableId, getBucketId(row));
                rowsByBuckets.computeIfAbsent(tableBucket, k -> new ArrayList<>()).add(row);
            }
            upsertWriter.flush();
        }
        return rowsByBuckets;
    }

    private List<InternalRow> appendRows(TablePath tablePath, int rows) throws Exception {
        List<InternalRow> internalRows = new ArrayList<>(rows);
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < rows; i++) {
                InternalRow row = row(i, "v" + i);
                appendWriter.append(row);
                internalRows.add(row);
            }
            appendWriter.flush();
        }

        return internalRows;
    }

    private void appendRowsInSeparateBatches(TablePath tablePath, int rows) throws Exception {
        try (Table table = conn.getTable(tablePath)) {
            MetadataUpdater metadataUpdater = ((FlussConnection) conn).getMetadataUpdater();
            // Round-robin skips unknown leaders, so a partial layout would skew the row counts.
            retry(
                    Duration.ofMinutes(1),
                    () -> {
                        metadataUpdater.updateTableOrPartitionMetadata(tablePath, null);
                        assertThat(
                                        metadataUpdater
                                                .getCluster()
                                                .getAvailableBucketsForPhysicalTablePath(
                                                        PhysicalTablePath.of(tablePath)))
                                .hasSize(DEFAULT_BUCKET_NUM);
                    });
            AppendWriter appendWriter = table.newAppend().createWriter();
            for (int i = 0; i < rows; i++) {
                appendWriter.append(row(i, "v" + i));
                appendWriter.flush();
            }
        }
    }

    private static String toLogSplitId(TableBucket tableBucket) {
        return new LogSplit(tableBucket, null, 0L).splitId();
    }

    private static String toHybridSnapshotLogSplitId(TableBucket tableBucket) {
        // snapshotId and logOffset doesn't affect splitId, use mocked 0 value.
        return new HybridSnapshotLogSplit(
                        tableBucket, null, 0, 0, false, 0, LogSplit.NO_STOPPING_OFFSET, false)
                .splitId();
    }

    private static int getBucketId(InternalRow row) {
        CompactedKeyEncoder keyEncoder =
                new CompactedKeyEncoder(
                        DEFAULT_PK_TABLE_SCHEMA.getRowType(),
                        DEFAULT_PK_TABLE_SCHEMA.getPrimaryKeyIndexes());
        byte[] key = keyEncoder.encodeKey(row);
        HashBucketAssigner hashBucketAssigner = new HashBucketAssigner();
        return hashBucketAssigner.assignBucket(key, DEFAULT_BUCKET_NUM);
    }

    private List<SourceSplitBase> getHybridSnapshotLogSplits(TablePath tablePath) throws Exception {
        KvSnapshots snapshots = admin.getLatestKvSnapshots(tablePath).get();
        List<SourceSplitBase> hybridSnapshotLogSplits = new ArrayList<>();
        for (Integer bucketId : snapshots.getBucketIds()) {
            TableBucket tableBucket = new TableBucket(snapshots.getTableId(), bucketId);
            OptionalLong snapshotId = snapshots.getSnapshotId(bucketId);
            OptionalLong logOffset = snapshots.getLogOffset(bucketId);
            if (snapshotId.isPresent() && logOffset.isPresent()) {
                hybridSnapshotLogSplits.add(
                        new HybridSnapshotLogSplit(
                                tableBucket,
                                null,
                                snapshotId.getAsLong(),
                                0,
                                false,
                                logOffset.getAsLong(),
                                LogSplit.NO_STOPPING_OFFSET,
                                false));
            }
        }
        return hybridSnapshotLogSplits;
    }
}
