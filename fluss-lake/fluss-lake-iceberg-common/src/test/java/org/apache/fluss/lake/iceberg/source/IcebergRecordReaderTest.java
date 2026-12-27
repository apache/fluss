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
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.BigIntType;
import org.apache.fluss.types.BinaryType;
import org.apache.fluss.types.BooleanType;
import org.apache.fluss.types.CharType;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.DoubleType;
import org.apache.fluss.types.FloatType;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.LocalZonedTimestampType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.SmallIntType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.types.TimestampType;
import org.apache.fluss.types.TinyIntType;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.flink.types.Row;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Test class for {@link IcebergRecordReader}. */
class IcebergRecordReaderTest extends IcebergSourceTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadLogTable(boolean isPartitioned) throws Exception {
        // prepare iceberg table
        TablePath tablePath =
                TablePath.of(
                        DEFAULT_DB, isPartitioned ? DEFAULT_TABLE + "_partitioned" : DEFAULT_TABLE);
        createFullTypeLogTable(tablePath, isPartitioned, DEFAULT_BUCKET_NUM);

        InternalRow.FieldGetter[] fieldGetters =
                InternalRow.createFieldGetters(
                        RowType.of(
                                new BigIntType(),
                                new StringType(),
                                new IntType(),
                                new DoubleType(),
                                new BooleanType(),
                                new TinyIntType(),
                                new SmallIntType(),
                                new FloatType(),
                                new DecimalType(10, 2),
                                new TimestampType(),
                                new LocalZonedTimestampType(),
                                new BinaryType(),
                                new CharType(),
                                new StringType()));

        // write data
        Table table = getTable(tablePath);
        List<InternalRow> writtenRows = new ArrayList<>();
        writtenRows.addAll(writeFullTypeRows(table, 9, isPartitioned ? "p1" : null));
        writtenRows.addAll(writeFullTypeRows(table, 20, isPartitioned ? "p2" : null));

        // refresh table
        table.refresh();
        Snapshot snapshot = table.currentSnapshot();

        List<Row> actual = new ArrayList<>();

        LakeSource<IcebergSplit> lakeSource =
                lakeStorage.createLakeSource(tablePath, DEFAULT_TABLE_CONFIG);
        for (IcebergSplit icebergSplit : lakeSource.createPlanner(snapshot::snapshotId).plan()) {
            RecordReader recordReader = lakeSource.createRecordReader(() -> icebergSplit);
            CloseableIterator<LogRecord> iterator = recordReader.read();
            actual.addAll(
                    convertToFlinkRow(
                            fieldGetters,
                            TransformingCloseableIterator.transform(iterator, LogRecord::getRow)));
            iterator.close();
        }
        List<Row> expect =
                convertToFlinkRow(fieldGetters, CloseableIterator.wrap(writtenRows.iterator()));
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expect);

        // test project
        InternalRow.FieldGetter[] projectFieldGetters =
                InternalRow.createFieldGetters(
                        RowType.of(new TinyIntType(), new StringType(), new DoubleType()));
        int[][] project = new int[][] {new int[] {5}, new int[] {1}, new int[] {3}};
        lakeSource.withProject(project);
        project[0][0] = 0;
        LakeSource<IcebergSplit> copiedLakeSource = lakeSource.copy();
        lakeSource.withProject(new int[][] {new int[] {0}});
        assertThat(copiedLakeSource).isNotSameAs(lakeSource);

        List<Row> projectActual = new ArrayList<>();
        for (IcebergSplit icebergSplit :
                copiedLakeSource.createPlanner(snapshot::snapshotId).plan()) {
            RecordReader recordReader = copiedLakeSource.createRecordReader(() -> icebergSplit);
            CloseableIterator<LogRecord> iterator = recordReader.read();
            projectActual.addAll(
                    convertToFlinkRow(
                            projectFieldGetters,
                            TransformingCloseableIterator.transform(iterator, LogRecord::getRow)));
            iterator.close();
        }

        TableScan tableScan =
                table.newScan()
                        .project(
                                new Schema(
                                        optional(6, "tiny_int", Types.IntegerType.get()),
                                        optional(2, "name", Types.StringType.get()),
                                        optional(4, "salary", Types.DoubleType.get())));
        IcebergGenericReader reader = new IcebergGenericReader(tableScan, true);
        List<Row> projectExpect = new ArrayList<>();
        try (CloseableIterable<FileScanTask> fileScanTasks = tableScan.planFiles()) {
            for (FileScanTask task : fileScanTasks) {
                try (org.apache.iceberg.io.CloseableIterator<Record> iterator =
                        reader.open(task).iterator()) {
                    IcebergRecordAsFlussRow recordAsFlussRow = new IcebergRecordAsFlussRow();
                    projectExpect.addAll(
                            convertToFlinkRow(
                                    projectFieldGetters,
                                    TransformingCloseableIterator.transform(
                                            CloseableIterator.wrap(iterator),
                                            recordAsFlussRow::replaceIcebergRecord)));
                }
            }
        }
        assertThat(projectActual).containsExactlyInAnyOrderElementsOf(projectExpect);
    }

    @Test
    void testReadWithPos() throws Exception {
        TablePath tablePath = TablePath.of(DEFAULT_DB, "read_with_pos");
        Schema schema =
                new Schema(
                        required(1, "id", Types.IntegerType.get()),
                        optional(2, "amount", Types.IntegerType.get()));
        createTable(tablePath, schema, PartitionSpec.builderFor(schema).bucket("id", 1).build());
        Table table = getTable(tablePath);
        List<Record> records = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            records.add(createIcebergRecord(schema, 10 + i, 100 + i));
        }
        writeRecord(table, records, null, 0);

        LakeSource<IcebergSplit> lakeSource =
                lakeStorage.createLakeSource(tablePath, DEFAULT_TABLE_CONFIG);
        IcebergSplit split = planSplit(table, lakeSource);
        assertThat(readWithPos(lakeSource, split))
                .containsExactly(
                        Row.of(0L, 10, 100),
                        Row.of(1L, 11, 101),
                        Row.of(2L, 12, 102),
                        Row.of(3L, 13, 103));

        // the deletes in the lake leave gaps in the positions
        table.updateProperties().set(TableProperties.FORMAT_VERSION, "2").commit();
        deletePosition(table, split.fileScanTasks().get(0).file(), 1);
        IcebergSplit splitWithDelete = planSplit(table, lakeSource);
        assertThat(readWithPos(lakeSource, splitWithDelete))
                .containsExactly(Row.of(0L, 10, 100), Row.of(2L, 12, 102), Row.of(3L, 13, 103));
        lakeSource.withProject(new int[][] {{1}});
        assertThat(readWithPos(lakeSource, splitWithDelete))
                .containsExactly(Row.of(0L, 100), Row.of(2L, 102), Row.of(3L, 103));
        lakeSource.withProject(new int[][] {{1}, {0}});
        assertThat(readWithPos(lakeSource, splitWithDelete))
                .containsExactly(Row.of(0L, 100, 10), Row.of(2L, 102, 12), Row.of(3L, 103, 13));
    }

    @Test
    void testReadWithPosAfterColumnAdded() throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "read_with_pos_after_column_added");
        Schema schema =
                new Schema(
                        required(1, "id", Types.IntegerType.get()),
                        optional(2, "amount", Types.IntegerType.get()));
        createTable(path, schema, PartitionSpec.builderFor(schema).bucket("id", 1).build());
        Table table = getTable(path);
        Record record = createIcebergRecord(schema, 10, 100);
        writeRecord(table, Collections.singletonList(record), null, 0);

        LakeSource<IcebergSplit> source = lakeStorage.createLakeSource(path, DEFAULT_TABLE_CONFIG);
        source.withProject(new int[][] {{0}, {1}});
        IcebergSplit split = planSplit(table, source);
        IcebergSplitSerializer serializer = new IcebergSplitSerializer();
        byte[] saved = serializer.serialize(split);
        table.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();

        assertThat(readWithPos(source, split)).containsExactly(Row.of(0L, 10, 100));
        source.withProject(new int[][] {{1}});
        IcebergSplit restored = serializer.deserialize(serializer.getVersion(), saved);
        assertThat(readWithPos(source, restored)).containsExactly(Row.of(0L, 100));
    }

    @Test
    void testReadAddedColumnFromOlderSnapshotAfterRewrite() throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "read_added_column_after_rewrite");
        Schema schema = new Schema(required(1, "id", Types.IntegerType.get()));
        createTable(path, schema, PartitionSpec.builderFor(schema).bucket("id", 1).build());
        Table table = getTable(path);
        writeRecord(table, Collections.singletonList(createIcebergRecord(schema, 10)), null, 0);
        Snapshot registered = table.currentSnapshot();
        DataFile original = registered.addedDataFiles(table.io()).iterator().next();

        table.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();
        try (TaskWriter<Record> writer = TaskWriterFactory.createTaskWriter(table, null, 0)) {
            writer.write(createIcebergRecord(table.schema(), 10, null));
            table.newRewrite().deleteFile(original).addFile(writer.dataFiles()[0]).commit();
        }

        // Union reads still use the snapshot registered in Fluss before the external rewrite.
        LakeSource<IcebergSplit> source = lakeStorage.createLakeSource(path, DEFAULT_TABLE_CONFIG);
        source.withProject(new int[][] {{0}, {1}});
        List<IcebergSplit> splits = source.createPlanner(registered::snapshotId).plan();
        assertThat(splits).hasSize(1);
        try (RecordReader reader = source.createRecordReader(() -> splits.get(0));
                CloseableIterator<LogRecord> rows = reader.read()) {
            InternalRow row = rows.next().getRow();
            assertThat(row.getInt(0)).isEqualTo(10);
            assertThat(row.isNullAt(1)).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private static IcebergSplit planSplit(Table table, LakeSource<IcebergSplit> lakeSource)
            throws Exception {
        long snapshotId = table.currentSnapshot().snapshotId();
        List<IcebergSplit> splits = lakeSource.createPlanner(() -> snapshotId).plan();
        assertThat(splits).hasSize(1);
        return splits.get(0);
    }

    /** Reads rows of a position followed by the projected INT columns. */
    private static List<Row> readWithPos(LakeSource<IcebergSplit> lakeSource, IcebergSplit split)
            throws Exception {
        List<Row> rows = new ArrayList<>();
        try (RecordReader reader = lakeSource.createRecordReader(() -> split);
                CloseableIterator<RowWithPosResult> iterator =
                        ((SupportsRowPositions) reader).readWithPos()) {
            while (iterator.hasNext()) {
                RowWithPosResult result = iterator.next();
                assertThat(split.fileNames()).containsExactly(result.getFileName());
                assertThat(split.fileScanTasks().get(0).file().location())
                        .endsWith("/" + result.getFileName());
                Row row = new Row(1 + result.getRow().getFieldCount());
                row.setField(0, result.getPos());
                for (int i = 1; i < row.getArity(); i++) {
                    row.setField(i, result.getRow().getInt(i - 1));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    private static void deletePosition(Table table, DataFile dataFile, long position)
            throws Exception {
        PositionDeleteWriter<Record> writer =
                Parquet.writeDeletes(
                                table.io().newOutputFile(table.location() + "/data/pos.parquet"))
                        .createWriterFunc(GenericParquetWriter::create)
                        .withSpec(table.spec())
                        .withPartition(dataFile.partition())
                        .buildPositionWriter();
        try (PositionDeleteWriter<Record> output = writer) {
            output.write(PositionDelete.<Record>create().set(dataFile.location(), position));
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
        table.refresh();
    }

    private void createFullTypeLogTable(TablePath tablePath, boolean isPartitioned, int bucketNum)
            throws Exception {
        // Create a schema with various data types
        Schema schema =
                new Schema(
                        required(1, "id", Types.LongType.get()),
                        optional(2, "name", Types.StringType.get()),
                        optional(3, "age", Types.IntegerType.get()),
                        optional(4, "salary", Types.DoubleType.get()),
                        optional(5, "is_active", Types.BooleanType.get()),
                        optional(6, "tiny_int", Types.IntegerType.get()),
                        optional(7, "small_int", Types.IntegerType.get()),
                        optional(8, "float_val", Types.FloatType.get()),
                        optional(9, "decimal_val", Types.DecimalType.of(10, 2)),
                        optional(10, "timestamp_ntz", Types.TimestampType.withoutZone()),
                        optional(11, "timestamp_ltz", Types.TimestampType.withZone()),
                        optional(12, "binary_data", Types.BinaryType.get()),
                        optional(13, "char_data", Types.StringType.get()),
                        optional(14, "dt", Types.StringType.get()),

                        // System columns
                        required(15, "__bucket", Types.IntegerType.get()),
                        required(16, "__offset", Types.LongType.get()),
                        required(17, "__timestamp", Types.TimestampType.withZone()));
        PartitionSpec partitionSpec =
                isPartitioned
                        ? PartitionSpec.builderFor(schema)
                                .identity("dt")
                                .bucket("id", bucketNum)
                                .build()
                        : PartitionSpec.builderFor(schema).bucket("id", bucketNum).build();
        createTable(tablePath, schema, partitionSpec);
    }

    private List<InternalRow> writeFullTypeRows(
            Table table, int rowCount, @Nullable String partition) throws Exception {
        List<Record> records = new ArrayList<>();
        List<InternalRow> flussRows = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            GenericRecord record = GenericRecord.create(table.schema());

            record.setField("id", (long) i);
            record.setField("name", "name_" + i);
            record.setField("age", 20 + (i % 30));
            record.setField("salary", 50000.0 + (i * 1000));
            record.setField("is_active", i % 2 == 0);
            record.setField("tiny_int", i % 128);
            record.setField("small_int", i % 32768);
            record.setField("float_val", 100.5f + i);
            record.setField("decimal_val", new BigDecimal(i + 100.25));
            record.setField(
                    "timestamp_ntz",
                    LocalDateTime.of(2025, 10, 18, 10, 10, 10, 1000 * i)
                            .truncatedTo(ChronoUnit.MICROS));
            record.setField(
                    "timestamp_ltz",
                    OffsetDateTime.of(2025, 10, 18, 10, 10, 10, 1000 * i, ZoneOffset.UTC)
                            .truncatedTo(ChronoUnit.MICROS));
            record.setField("binary_data", ByteBuffer.wrap("Hello World!".getBytes()));
            record.setField("char_data", "char_" + i);
            record.setField("dt", partition);

            record.setField("__bucket", 0);
            record.setField("__offset", (long) i);
            record.setField("__timestamp", OffsetDateTime.now(ZoneOffset.UTC));

            records.add(record);

            IcebergRecordAsFlussRow row = new IcebergRecordAsFlussRow();
            row.replaceIcebergRecord(record);
            flussRows.add(row);
        }
        writeRecord(table, records, partition, 0);
        return flussRows;
    }
}
