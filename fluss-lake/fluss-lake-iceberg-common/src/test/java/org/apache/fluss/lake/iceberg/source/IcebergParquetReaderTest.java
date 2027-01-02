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

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.flink.utils.FlussRowToFlinkRowConverter;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.columnar.ColumnarArray;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.CloseableIterator;

import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link IcebergParquetReader}. */
class IcebergParquetReaderTest extends IcebergSourceTestBase {

    private final Random random = new Random(7);

    @ParameterizedTest
    @EnumSource(WriterVersion.class)
    void testReadSameRowsAsIceberg(WriterVersion version) throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "same_rows_as_iceberg_" + version);
        Types.StructType struct =
                Types.StructType.of(
                        optional(30, "a", Types.LongType.get()),
                        optional(31, "b", Types.ListType.ofOptional(32, Types.StringType.get())));
        Schema schema =
                new Schema(
                        required(1, "id", Types.LongType.get()),
                        optional(2, "flag", Types.BooleanType.get()),
                        optional(3, "small", Types.IntegerType.get()),
                        optional(4, "real", Types.FloatType.get()),
                        optional(5, "precise", Types.DoubleType.get()),
                        optional(6, "day", Types.DateType.get()),
                        optional(7, "clock", Types.TimeType.get()),
                        optional(8, "ntz", Types.TimestampType.withoutZone()),
                        optional(9, "ltz", Types.TimestampType.withZone()),
                        optional(10, "dec9", Types.DecimalType.of(9, 2)),
                        optional(11, "dec18", Types.DecimalType.of(18, 2)),
                        optional(12, "dec38", Types.DecimalType.of(38, 10)),
                        optional(13, "word", Types.StringType.get()),
                        optional(14, "bytes", Types.BinaryType.get()),
                        optional(15, "list", Types.ListType.ofOptional(20, struct)),
                        optional(
                                16,
                                "map",
                                Types.MapType.ofOptional(
                                        21, 22, Types.StringType.get(), Types.LongType.get())),
                        optional(
                                17,
                                "nested",
                                Types.StructType.of(
                                        optional(40, "x", Types.IntegerType.get()),
                                        optional(41, "y", Types.StringType.get()))),
                        required(
                                18,
                                "point",
                                Types.StructType.of(required(50, "x", Types.IntegerType.get()))));
        createTable(path, schema, PartitionSpec.unpartitioned());
        Table table = getTable(path);
        table.updateProperties()
                .set(TableProperties.FORMAT_VERSION, "3")
                .set(TableProperties.PARQUET_PAGE_ROW_LIMIT, "900")
                .set(TableProperties.PARQUET_DICT_SIZE_BYTES, "2048")
                .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "100000")
                .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "100")
                .commit();
        DataFile file = writeRandomRows(table, 5000, version);
        assertThat(file.splitOffsets()).hasSizeGreaterThan(2);
        table.updateSchema()
                .addColumn("added", Types.StringType.get(), "", Literal.of("default"))
                .addColumn("nested", "z", Types.LongType.get())
                .updateColumn("small", Types.LongType.get())
                .updateColumn("real", Types.DoubleType.get())
                .renameColumn("word", "text")
                .commit();
        writeRandomRows(table, 1000, version);

        int[][] all = new int[table.schema().columns().size()][];
        for (int i = 0; i < all.length; i++) {
            all[i] = new int[] {all.length - 1 - i};
        }
        for (int[][] project : new int[][][] {all, {{16}}, {{14}, {0}}, {}}) {
            assertSameRows(table, project, Expressions.alwaysTrue());
        }
        assertSameRows(table, new int[][] {{12}, {0}}, Expressions.greaterThan("id", 2500L));
        assertSameRows(table, new int[][] {{14}}, Expressions.notNull("list"));
        assertSameRows(table, new int[][] {{15}}, Expressions.notNull("map"));

        // old files have none of the fields of the struct
        table.updateSchema().deleteColumn("nested.x").deleteColumn("nested.y").commit();
        assertSameRows(table, new int[][] {{16}}, Expressions.alwaysTrue());
    }

    @Test
    void testReadFilesOfOtherWriters() throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "files_of_other_writers");
        Schema schema =
                new Schema(
                        required(1, "id", Types.LongType.get()),
                        optional(2, "part", Types.IntegerType.get()),
                        optional(3, "millis", Types.TimestampType.withoutZone()),
                        optional(4, "int96", Types.TimestampType.withZone()));
        createTable(path, schema, PartitionSpec.builderFor(schema).identity("part").build());
        Table table = getTable(path);

        // a file of a Hive table does not have the partition column
        MessageType fileSchema =
                MessageTypeParser.parseMessageType(
                        "message hive { required int64 id = 1;"
                                + " optional int64 millis (TIMESTAMP(MILLIS,false)) = 3;"
                                + " optional int96 int96 = 4; }");
        String file = table.location() + "/hive.parquet";
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new Path(file)).withType(fileSchema).build()) {
            for (long id = 0; id < 10; id++) {
                writer.write(
                        new SimpleGroup(fileSchema)
                                .append("id", id)
                                .append("millis", 1000 * id)
                                .append("int96", new NanoTime(2460000, id)));
            }
        }
        table.newAppend()
                .appendFile(
                        DataFiles.builder(table.spec())
                                .withInputFile(table.io().newInputFile(file))
                                .withRecordCount(10)
                                .withPartitionPath("part=7")
                                .build())
                .commit();
        for (int[][] project : new int[][][] {{{0}, {1}}, {{2}}, {{3}}}) {
            assertSameRows(table, project, Expressions.alwaysTrue());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testVectorizationProperty(boolean enabled) throws Exception {
        TablePath path = TablePath.of(DEFAULT_DB, "vectorization_" + enabled);
        Schema schema =
                new Schema(
                        required(1, "id", Types.LongType.get()),
                        required(2, "list", Types.ListType.ofOptional(3, Types.LongType.get())));
        createTable(path, schema, PartitionSpec.unpartitioned());
        Table table = getTable(path);
        table.updateProperties()
                .set(TableProperties.PARQUET_VECTORIZATION_ENABLED, String.valueOf(enabled))
                .commit();
        writeRandomRows(table, 1, WriterVersion.PARQUET_1_0);

        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles();
                CloseableIterator<LogRecord> rows =
                        new IcebergRecordReader(tasks.iterator().next(), table, null).read()) {
            assertThat(rows.next().getRow().getArray(1))
                    .isInstanceOf(enabled ? ColumnarArray.class : IcebergArrayAsFlussArray.class);
        }
    }

    private void assertSameRows(Table table, int[][] project, Expression filter) throws Exception {
        List<Types.NestedField> columns = new ArrayList<>();
        for (int[] column : project) {
            columns.add(table.schema().columns().get(column[0]));
        }
        RowType rowType = (RowType) toFluss(Types.StructType.of(columns));
        FlussRowToFlinkRowConverter converter = new FlussRowToFlinkRowConverter(rowType);
        columns.add(MetadataColumns.ROW_POSITION);
        TableScan scan = table.newScan().project(new Schema(columns)).filter(filter);
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                List<Object> expected = new ArrayList<>();
                IcebergRecordAsFlussRow row = new IcebergRecordAsFlussRow();
                try (CloseableIterable<Record> records =
                        new IcebergGenericReader(scan, true).open(task)) {
                    for (Record record : records) {
                        expected.add(record.get(project.length));
                        expected.add(converter.toFlinkRowData(row.replaceIcebergRecord(record)));
                    }
                }
                List<Object> actual = new ArrayList<>();
                try (CloseableIterator<RowWithPosResult> rows =
                        new IcebergRecordReader(task, table, project).readWithPos()) {
                    while (rows.hasNext()) {
                        RowWithPosResult next = rows.next();
                        actual.add(next.getPos());
                        actual.add(converter.toFlinkRowData(next.getRow()));
                    }
                }
                assertThat(expected).isNotEmpty();
                assertThat(actual).isEqualTo(expected);
            }
        }
    }

    private DataFile writeRandomRows(Table table, int rows, WriterVersion version)
            throws Exception {
        OutputFile output =
                table.io().newOutputFile(table.location() + "/data/" + rows + ".parquet");
        FileAppender<Record> writer =
                Parquet.write(output)
                        .forTable(table)
                        .writerVersion(version)
                        .createWriterFunc(GenericParquetWriter::create)
                        .build();
        try (FileAppender<Record> records = writer) {
            for (long id = 0; id < rows; id++) {
                Record record = (Record) randomValue(table.schema().asStruct());
                record.setField("id", id);
                records.add(record);
            }
        }
        DataFile file =
                DataFiles.builder(table.spec())
                        .withInputFile(output.toInputFile())
                        .withMetrics(writer.metrics())
                        .withSplitOffsets(writer.splitOffsets())
                        .build();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private Object randomValueOrNull(Type type) {
        return random.nextInt(5) == 0 ? null : randomValue(type);
    }

    private Object randomValue(Type type) {
        // half of the values repeat, so that the pages of a column start with a dictionary
        int number = random.nextInt(random.nextBoolean() ? 9 : 1000000) - 4;
        switch (type.typeId()) {
            case BOOLEAN:
                return number > 0;
            case INTEGER:
                return number;
            case LONG:
                return number * 10000000000L;
            case FLOAT:
                return number / 3f;
            case DOUBLE:
                return number / 3d;
            case DATE:
                return LocalDate.ofEpochDay(number);
            case TIME:
                return LocalTime.ofSecondOfDay(Math.abs(number) % 86400);
            case TIMESTAMP:
                LocalDateTime time = LocalDateTime.ofEpochSecond(number, 123000, ZoneOffset.UTC);
                return ((Types.TimestampType) type).shouldAdjustToUTC()
                        ? time.atOffset(ZoneOffset.UTC)
                        : time;
            case DECIMAL:
                int precision = ((Types.DecimalType) type).precision();
                int scale = ((Types.DecimalType) type).scale();
                return new BigDecimal(
                        BigInteger.valueOf(number).multiply(BigInteger.TEN.pow(precision / 2 - 1)),
                        scale);
            case STRING:
                return "ключ" + number;
            case BINARY:
                return ByteBuffer.wrap(BigInteger.valueOf(number).toByteArray());
            case LIST:
                List<Object> list = new ArrayList<>();
                for (int i = random.nextInt(4); i > 0; i--) {
                    list.add(randomValueOrNull(type.asListType().elementType()));
                }
                return list;
            case MAP:
                Map<Object, Object> map = new HashMap<>();
                for (int i = random.nextInt(4); i > 0; i--) {
                    map.put(
                            randomValue(type.asMapType().keyType()),
                            randomValueOrNull(type.asMapType().valueType()));
                }
                return map;
            default:
                Record record = GenericRecord.create(type.asStructType());
                for (int i = 0; i < record.size(); i++) {
                    Types.NestedField field = type.asStructType().fields().get(i);
                    record.set(
                            i,
                            field.isRequired()
                                    ? randomValue(field.type())
                                    : randomValueOrNull(field.type()));
                }
                return record;
        }
    }

    private static DataType toFluss(Type type) {
        switch (type.typeId()) {
            case BOOLEAN:
                return DataTypes.BOOLEAN();
            case INTEGER:
                return DataTypes.INT();
            case LONG:
                return DataTypes.BIGINT();
            case FLOAT:
                return DataTypes.FLOAT();
            case DOUBLE:
                return DataTypes.DOUBLE();
            case DATE:
                return DataTypes.DATE();
            case TIME:
                return DataTypes.TIME();
            case TIMESTAMP:
                return ((Types.TimestampType) type).shouldAdjustToUTC()
                        ? DataTypes.TIMESTAMP_LTZ(6)
                        : DataTypes.TIMESTAMP(6);
            case DECIMAL:
                Types.DecimalType decimal = (Types.DecimalType) type;
                return DataTypes.DECIMAL(decimal.precision(), decimal.scale());
            case STRING:
                return DataTypes.STRING();
            case BINARY:
                return DataTypes.BYTES();
            case LIST:
                return DataTypes.ARRAY(toFluss(type.asListType().elementType()));
            case MAP:
                return DataTypes.MAP(
                        toFluss(type.asMapType().keyType()), toFluss(type.asMapType().valueType()));
            default:
                return RowType.of(
                        type.asStructType().fields().stream()
                                .map(field -> toFluss(field.type()))
                                .toArray(DataType[]::new));
        }
    }
}
