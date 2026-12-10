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

package org.apache.fluss.flink.sink;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.compression.ArrowCompressionFactory;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.adapter.VariantAdapter;
import org.apache.fluss.flink.utils.FlinkTestBase;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ArrowIpcMessage;
import org.apache.fluss.record.DefaultLogRecordBatch;
import org.apache.fluss.record.FileLogInputStream.FileChannelLogRecordBatch;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.FlussVectorLoader;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchFormat;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.FieldVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.utils.ArrowUtils;
import org.apache.fluss.utils.FileUtils;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Native Variant SQL reads/writes through supported storage formats. */
@MultiVersionTest
public abstract class FlinkVariantITCase extends FlinkTestBase {
    private TableEnvironment sql;

    @BeforeEach
    void setupSql() {
        sql = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().build());
        sql.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        sql.executeSql(
                "CREATE CATALOG fluss WITH ('type'='fluss', 'bootstrap.servers'='"
                        + bootstrapServers
                        + "')");
        sql.useCatalog("fluss");
        sql.useDatabase(DEFAULT_DB);
    }

    @ParameterizedTest
    @CsvSource({"ARROW,false", "ARROW,true", "COMPACTED,false"})
    void testSqlWritesAndReads(String format, boolean shredding) throws Exception {
        String name = tableNames.tableName("variant_sql");
        sql.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id INT, payload VARIANT, items ARRAY<VARIANT>, nested ROW<v VARIANT>, attributes MAP<STRING, VARIANT>) WITH ("
                        + "'bucket.num'='1', 'table.log.format'='"
                        + format
                        + "', "
                        + "'table.log.arrow.compression.type'='NONE', 'client.writer.batch-size'='4kb', "
                        + "'client.writer.dynamic-batch-size.enabled'='false', "
                        + "'client.writer.variant.shredding.min-sample-size'='4', "
                        + "'client.writer.variant.shredding.enabled'='"
                        + shredding
                        + "')");
        List<String> json = new ArrayList<>();
        Collections.addAll(
                json,
                null,
                "null",
                "[1,null,{\"x\":2}]",
                "\"text\"",
                "true",
                "42",
                "0.0000000001",
                unicodeObject());
        String stable =
                "{\"padding\":\""
                        + String.join("", Collections.nCopies(1024, "x"))
                        + "\",\"kind\":\"stable\",\"count\":7}";
        json.addAll(Collections.nCopies(64, stable));
        StringBuilder values = new StringBuilder();
        for (int i = 0; i < json.size(); i++) {
            if (i > 0) {
                values.append(',');
            }
            values.append('(')
                    .append(i)
                    .append(',')
                    .append(json.get(i) == null ? "CAST(NULL AS STRING)" : "'" + json.get(i) + "'")
                    .append(')');
        }
        sql.executeSql(
                        "INSERT INTO "
                                + name
                                + " SELECT id, v, ARRAY[v], ROW(v), MAP['k', v] FROM (SELECT id, PARSE_JSON(json) AS v FROM (VALUES "
                                + values
                                + ") AS input(id, json)) AS t")
                .await();
        Map<Integer, Row> rows = readRows("SELECT * FROM " + name);
        assertThat(rows).hasSize(json.size());
        for (int i = 0; i < json.size(); i++) {
            Row row = rows.get(i);
            assertValue(row.getField(1), json.get(i));
            Object[] items = (Object[]) row.getField(2);
            assertThat(items).hasSize(1);
            assertValue(items[0], json.get(i));
            assertValue(((Row) row.getField(3)).getField(0), json.get(i));
            assertValue(((Map<?, ?>) row.getField(4)).get("k"), json.get(i));
        }
        if ("ARROW".equals(format)) {
            assertArrowLayouts(TablePath.of(DEFAULT_DB, name), json.size(), shredding);
        }
    }

    @Test
    void testJavaWritesAcrossLayoutsAndFlinkReads() throws Exception {
        String name = tableNames.tableName("variant_java");
        sql.executeSql(
                "CREATE TABLE " + name + " (id INT, payload VARIANT) WITH ('bucket.num'='1')");
        TablePath path = TablePath.of(DEFAULT_DB, name);
        Configuration conf = new Configuration(clientConf);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        conf.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 4);
        String json = unicodeObject();
        try (Connection writerConnection = ConnectionFactory.createConnection(conf);
                Table table = writerConnection.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int i = 0; i < 4; i++) {
                writer.append(GenericRow.of(i, Variant.fromJson(json)));
            }
            writer.flush();
            writer.append(GenericRow.of(4, Variant.fromJson(json)));
            writer.append(GenericRow.of(5, Variant.ofNull()));
            writer.append(GenericRow.of(6, null));
            writer.flush();
        }
        assertArrowLayouts(path, 7, true);
        Map<Integer, Row> rows = readRows("SELECT * FROM " + name);
        assertThat(rows).hasSize(7);
        for (int i = 0; i < 5; i++) {
            assertValue(rows.get(i).getField(1), json);
        }
        assertValue(rows.get(5).getField(1), "null");
        assertValue(rows.get(6).getField(1), null);
    }

    @Test
    void testPrimaryKeyTable() throws Exception {
        String name = tableNames.tableName("variant_pk");
        sql.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id INT NOT NULL, payload VARIANT, PRIMARY KEY(id) NOT ENFORCED) WITH ("
                        + "'bucket.num'='1', 'table.kv.format'='COMPACTED', 'table.log.format'='COMPACTED')");
        sql.executeSql(
                        "INSERT INTO "
                                + name
                                + " SELECT id, PARSE_JSON(json) FROM (VALUES (1, '{\"x\":1}'), (2, 'null')) AS t(id, json)")
                .await();
        sql.executeSql(
                        "INSERT INTO "
                                + name
                                + " SELECT id, PARSE_JSON(json) FROM (VALUES (1, '[2,null]'), (3, CAST(NULL AS STRING))) AS t(id, json)")
                .await();
        Map<Integer, Row> rows = readRows("SELECT * FROM " + name);
        assertThat(rows).hasSize(3);
        assertValue(rows.get(1).getField(1), "[2,null]");
        assertValue(rows.get(2).getField(1), "null");
        assertValue(rows.get(3).getField(1), null);
    }

    private Map<Integer, Row> readRows(String query) throws Exception {
        Map<Integer, Row> rows = new HashMap<>();
        try (CloseableIterator<Row> iterator = sql.executeSql(query).collect()) {
            while (iterator.hasNext()) {
                Row row = iterator.next();
                assertThat(rows.put((Integer) row.getField(0), row)).isNull();
            }
        }
        return rows;
    }

    private static void assertValue(Object actual, String json) {
        if (json == null) {
            assertThat(actual).isNull();
        } else {
            assertThat(actual).isNotNull();
            assertThat(Variant.fromJson(VariantAdapter.toFluss(actual).toJson()))
                    .isEqualTo(Variant.fromJson(json));
        }
    }

    private void assertArrowLayouts(TablePath path, int expectedRows, boolean expectShredded)
            throws Exception {
        boolean shredded = false;
        boolean unshredded = false;
        int count = 0;
        TableBucket bucket = new TableBucket(admin.getTableInfo(path).get().getTableId(), 0);
        LogTablet log = FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket).getLogTablet();
        long offset = 0;
        while (count < expectedRows) {
            FileLogRecords records =
                    (FileLogRecords)
                            log.read(offset, Integer.MAX_VALUE, FetchIsolation.HIGH_WATERMARK, true)
                                    .getRecords();
            int previousCount = count;
            for (LogRecordBatch recordBatch : records.batches()) {
                FileChannelLogRecordBatch batch = (FileChannelLogRecordBatch) recordBatch;
                int headerSize = LogRecordBatchFormat.recordBatchHeaderSize(batch.magic());
                ByteBuffer bytes = ByteBuffer.allocate(headerSize);
                FileUtils.readFullyOrFail(
                        records.channel(), bytes, batch.position(), "log batch header");
                DefaultLogRecordBatch header = new DefaultLogRecordBatch();
                header.pointTo(MemorySegment.wrap(bytes.array()), 0);
                int arrowOffset = headerSize + header.getStatisticsLength();
                ArrowIpcMessage ipc =
                        ArrowIpcMessage.read(
                                records.channel(),
                                batch.position() + arrowOffset,
                                batch.sizeInBytes() - arrowOffset);
                if (ipc.getSchema() == null) {
                    unshredded = true;
                } else {
                    int recordOffset = arrowOffset + ipc.getLength();
                    ByteBuffer data = ByteBuffer.allocate(batch.sizeInBytes() - recordOffset);
                    FileUtils.readFullyOrFail(
                            records.channel(),
                            data,
                            batch.position() + recordOffset,
                            "Arrow batch");
                    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                            VectorSchemaRoot root =
                                    VectorSchemaRoot.create(ipc.getSchema(), allocator);
                            ArrowRecordBatch arrowBatch =
                                    ArrowUtils.deserializeArrowRecordBatch(
                                            MemorySegment.wrap(data.array()),
                                            0,
                                            data.capacity(),
                                            allocator)) {
                        new FlussVectorLoader(root, ArrowCompressionFactory.INSTANCE)
                                .load(arrowBatch);
                        StructVector payload = (StructVector) root.getVector("payload");
                        StructVector typed = payload.getChild("typed_value", StructVector.class);
                        for (int row = 0; row < root.getRowCount(); row++) {
                            if (!payload.isNull(row) && !typed.isNull(row)) {
                                for (FieldVector field : typed.getChildrenFromFields()) {
                                    shredded |=
                                            !((StructVector) field)
                                                    .getChild("typed_value")
                                                    .isNull(row);
                                }
                            }
                        }
                    }
                }
                count += batch.getRecordCount();
                offset = batch.nextLogOffset();
            }
            assertThat(count).as("Expected committed log records").isGreaterThan(previousCount);
        }
        assertThat(count).isEqualTo(expectedRows);
        assertThat(unshredded).isTrue();
        assertThat(shredded).isEqualTo(expectShredded);
    }

    private static String unicodeObject() {
        StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < 32; i++) {
            json.append('"').append("f").append(i).append("\":").append(i).append(',');
        }
        return json.append("\"\uE000\":42,\"😀\":null}").toString();
    }
}
